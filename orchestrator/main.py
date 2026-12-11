import calendar
from datetime import date, datetime
import os
import threading
import traceback
from flask import Flask, jsonify, request
from google.cloud import bigquery, storage
import requests

app = Flask(__name__)

PROJECT_ID = os.environ.get("BQ_PROJECT_ID", "beca-15")
LOCATION = os.environ.get("BQ_LOCATION", "us-central1")
BUCKET_NAME = os.environ.get("GCS_BUCKET_NAME", "lab_eng_dados")
RAW_PREFIX = os.environ.get("GCS_RAW_PREFIX", "raw/yellow_taxi/").rstrip("/") + "/"
NYC_TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"

BRONZE_DATASET = os.environ.get("BQ_BRONZE_DATASET", "rebeca_bronze")
SILVER_DATASET = os.environ.get("BQ_SILVER_DATASET", "rebeca_silver")
GOLD_DATASET = os.environ.get("BQ_GOLD_DATASET", "rebeca_gold")

PIPELINE_LOCK = threading.Lock()


def _parse_int_or_none(value: object) -> int | None:
  if value is None or str(value).strip() == "":
    return None
  return int(str(value).strip())


def _parse_bool(value: object, default: bool) -> bool:
  if value is None:
    return default
  if isinstance(value, bool):
    return value
  return str(value).strip().lower() in ("1", "true", "yes", "sim")


def _resolve_date_range(
    start_str: str | None,
    end_str: str | None,
    ano_inicio: int | None,
    mes_inicio: int | None,
    ano_fim: int | None,
    mes_fim: int | None,
    run_all: bool = False,
) -> tuple[str | None, str | None]:
  """Retorna (start_date, end_date) em YYYY-MM-DD, ou (None, None) para usar meses existentes."""
  if start_str or end_str:
    s_raw = str(start_str or end_str)[:10]
    e_raw = str(end_str or start_str)[:10]
    dt_start = datetime.strptime(s_raw, "%Y-%m-%d").date()
    dt_end = datetime.strptime(e_raw, "%Y-%m-%d").date()
    if dt_end < dt_start:
      dt_start, dt_end = dt_end, dt_start
    return dt_start.isoformat(), dt_end.isoformat()

  if None not in (ano_inicio, mes_inicio):
    a_ini = int(ano_inicio)
    m_ini = int(mes_inicio)
    a_fim = int(ano_fim) if ano_fim is not None else a_ini
    m_fim = int(mes_fim) if mes_fim is not None else m_ini

    if not (1 <= m_ini <= 12 and 1 <= m_fim <= 12):
      raise ValueError("Os meses devem estar entre 1 e 12.")

    dt_start = date(a_ini, m_ini, 1)
    last_day = calendar.monthrange(a_fim, m_fim)[1]
    dt_end = date(a_fim, m_fim, last_day)

    if dt_end < dt_start:
      dt_start, dt_end = dt_end, dt_start
    return dt_start.isoformat(), dt_end.isoformat()

  if run_all:
    return None, None

  hoje = date.today().replace(day=1).isoformat()
  return hoje, hoje


def execute_medallion_pipeline(
    sync_bronze: bool = True,
    start_date: str | None = None,
    end_date: str | None = None,
    ano_inicio: int | None = None,
    mes_inicio: int | None = None,
    ano_fim: int | None = None,
    mes_fim: int | None = None,
    run_all: bool = False,
) -> dict:
  """Executa Bronze (opcional) -> sp_build_silver_range -> sp_build_gold_range."""
  effective_start, effective_end = _resolve_date_range(
      start_str=start_date,
      end_str=end_date,
      ano_inicio=ano_inicio,
      mes_inicio=mes_inicio,
      ano_fim=ano_fim,
      mes_fim=mes_fim,
      run_all=run_all,
  )

  bq_client = bigquery.Client(project=PROJECT_ID, location=LOCATION)
  executed_calls: list[str] = []

  if sync_bronze:
    bronze_sql = f"CALL `{PROJECT_ID}.{BRONZE_DATASET}.sp_sync_bronze`();"
    print(f"Executando SQL ({LOCATION}): {bronze_sql}", flush=True)
    bq_client.query(
        bronze_sql,
        job_config=bigquery.QueryJobConfig(use_legacy_sql=False),
        location=LOCATION,
    ).result()
    executed_calls.append(bronze_sql)

  if effective_start is None and effective_end is None:
    silver_sql = f"CALL `{PROJECT_ID}.{SILVER_DATASET}.sp_build_silver_range`(NULL, NULL);"
    gold_sql = f"CALL `{PROJECT_ID}.{GOLD_DATASET}.sp_build_gold_range`(NULL, NULL);"
    range_params: list[bigquery.ScalarQueryParameter] = []
    window_label = "MESES_EXISTENTES_NO_DATASET"
  else:
    silver_sql = (
        f"CALL `{PROJECT_ID}.{SILVER_DATASET}.sp_build_silver_range`"
        "(DATE(@start_date), DATE(@end_date));"
    )
    gold_sql = (
        f"CALL `{PROJECT_ID}.{GOLD_DATASET}.sp_build_gold_range`"
        "(DATE(@start_date), DATE(@end_date));"
    )
    range_params = [
        bigquery.ScalarQueryParameter("start_date", "DATE", effective_start),
        bigquery.ScalarQueryParameter("end_date", "DATE", effective_end),
    ]
    window_label = f"{effective_start} -> {effective_end}"

  print(f"Executando SQL ({LOCATION}) [{window_label}]: {silver_sql}", flush=True)
  bq_client.query(
      silver_sql,
      job_config=bigquery.QueryJobConfig(
          use_legacy_sql=False,
          query_parameters=range_params,
      ),
      location=LOCATION,
  ).result()
  executed_calls.append(silver_sql)

  print(f"Executando SQL ({LOCATION}) [{window_label}]: {gold_sql}", flush=True)
  bq_client.query(
      gold_sql,
      job_config=bigquery.QueryJobConfig(
          use_legacy_sql=False,
          query_parameters=range_params,
      ),
      location=LOCATION,
  ).result()
  executed_calls.append(gold_sql)

  return {
      "start_date": effective_start,
      "end_date": effective_end,
      "executed_calls": executed_calls,
  }


@app.route("/health", methods=["GET"])
def health():
  return jsonify({"status": "ok", "project": PROJECT_ID, "location": LOCATION}), 200


@app.route("/", methods=["GET", "POST"])
def run_pipeline():
  """Dispara Bronze -> Silver (range/meses existentes) -> Gold (range/meses existentes)."""
  try:
    payload = request.get_json(silent=True) or {}

    sync_bronze_raw = request.args.get("sync_bronze")
    if sync_bronze_raw is None:
      sync_bronze_raw = payload.get("sync_bronze", True)
    sync_bronze = _parse_bool(sync_bronze_raw, default=True)

    run_all_raw = request.args.get("run_all")
    if run_all_raw is None:
      run_all_raw = payload.get("run_all", False)
    run_all = _parse_bool(run_all_raw, default=False)

    start_str = request.args.get("start") or payload.get("start")
    end_str = request.args.get("end") or payload.get("end")

    ano_inicio = _parse_int_or_none(request.args.get("ano_inicio") or payload.get("ano_inicio"))
    mes_inicio = _parse_int_or_none(request.args.get("mes_inicio") or payload.get("mes_inicio"))
    ano_fim = _parse_int_or_none(request.args.get("ano_fim") or payload.get("ano_fim"))
    mes_fim = _parse_int_or_none(request.args.get("mes_fim") or payload.get("mes_fim"))

    with PIPELINE_LOCK:
      result = execute_medallion_pipeline(
          sync_bronze=sync_bronze,
          start_date=start_str,
          end_date=end_str,
          ano_inicio=ano_inicio,
          mes_inicio=mes_inicio,
          ano_fim=ano_fim,
          mes_fim=mes_fim,
          run_all=run_all,
      )

    return (
        jsonify({
            "status": "completed",
            "project": PROJECT_ID,
            "location": LOCATION,
            "bucket": BUCKET_NAME,
            "sync_bronze": sync_bronze,
            "run_all": run_all,
            "date_window": {
                "start_date": result["start_date"],
                "end_date": result["end_date"],
            },
            "bronze_tables": [
                f"{PROJECT_ID}.{BRONZE_DATASET}.taxi_zone_lookup",
                f"{PROJECT_ID}.{BRONZE_DATASET}.yellow_trips_2009_legacy",
                f"{PROJECT_ID}.{BRONZE_DATASET}.yellow_trips_2015_improvement",
                f"{PROJECT_ID}.{BRONZE_DATASET}.yellow_trips_2016_taxi_zones",
                f"{PROJECT_ID}.{BRONZE_DATASET}.yellow_trips_2025_cbd_congestion",
            ],
            "silver_tables": [
                f"{PROJECT_ID}.{SILVER_DATASET}.silver_column_map",
                f"{PROJECT_ID}.{SILVER_DATASET}.yellow_trips_refined",
            ],
            "gold_tables": [
                f"{PROJECT_ID}.{GOLD_DATASET}.yellow_trips_gold_obt",
                f"{PROJECT_ID}.{GOLD_DATASET}.gold_q2_um_dia",
                f"{PROJECT_ID}.{GOLD_DATASET}.gold_q3_por_meio_pagamento",
                f"{PROJECT_ID}.{GOLD_DATASET}.gold_q4_corridas_quebram_regra",
                f"{PROJECT_ID}.{GOLD_DATASET}.gold_q6_top5_destinos",
            ],
            "executed_calls": result["executed_calls"],
            "message": "Pipeline executado com sucesso.",
        }),
        200,
    )

  except ValueError as e:
    return jsonify({"status": "bad_request", "error": f"Parâmetro inválido: {e}"}), 400

  except Exception as e:
    err_trace = traceback.format_exc()
    print(f"ERRO NO PIPELINE:\n{err_trace}", flush=True)
    return (
        jsonify({
            "status": "failed",
            "error": str(e),
        }),
        500,
    )


@app.route("/ingest-range", methods=["GET", "POST"])
def ingest_range():
  """
  Baixa sob demanda Parquets da NYC TLC para o intervalo [start, end],
  grava em raw/ no GCS e dispara Bronze -> Silver (range) -> Gold (range).
  Uso: /ingest-range?start=2025-01-01&end=2025-03-31
  """
  try:
    payload = request.get_json(silent=True) or {}
    start_str = request.args.get("start") or payload.get("start")
    end_str = request.args.get("end") or payload.get("end")
    force_pipeline_raw = request.args.get("run_pipeline")
    if force_pipeline_raw is None:
      force_pipeline_raw = payload.get("run_pipeline", True)
    force_pipeline = _parse_bool(force_pipeline_raw, default=True)

    if not start_str or not end_str:
      return (
          jsonify({"error": "Informe 'start' e 'end' no formato YYYY-MM-DD"}),
          400,
      )

    dt_start = datetime.strptime(str(start_str)[:10], "%Y-%m-%d")
    dt_end = datetime.strptime(str(end_str)[:10], "%Y-%m-%d")

    if dt_end < dt_start:
      dt_start, dt_end = dt_end, dt_start

    pares_ano_mes: set[tuple[int, str]] = set()
    ano_atual, mes_atual = dt_start.year, dt_start.month
    while (ano_atual, mes_atual) <= (dt_end.year, dt_end.month):
      pares_ano_mes.add((ano_atual, f"{mes_atual:02d}"))
      mes_atual += 1
      if mes_atual > 12:
        mes_atual = 1
        ano_atual += 1

    storage_client = storage.Client(project=PROJECT_ID)
    bucket = storage_client.bucket(BUCKET_NAME)

    downloaded_files: list[str] = []
    already_present: list[str] = []
    unavailable_files: list[str] = []
    needs_pipeline = False

    for ano, mes in sorted(pares_ano_mes):
      file_name = f"yellow_tripdata_{ano}-{mes}.parquet"
      raw_path = f"{RAW_PREFIX}ano={ano}/mes={mes}/{file_name}"
      raw_blob = bucket.blob(raw_path)

      if raw_blob.exists():
        raw_blob.reload()
        if (raw_blob.size or 0) > 0:
          already_present.append(f"{ano}-{mes}")
          continue

      url = f"{NYC_TLC_BASE_URL}/{file_name}"
      print(f"Baixando sob demanda: {url} -> {raw_path}", flush=True)
      with requests.get(url, stream=True, timeout=(15, 180)) as resp:
        if resp.status_code == 200:
          raw_blob.upload_from_file(
              resp.raw,
              content_type="application/octet-stream",
              rewind=False,
          )
          raw_blob.reload()
          if (raw_blob.size or 0) > 0:
            downloaded_files.append(raw_path)
            needs_pipeline = True
          else:
            raw_blob.delete()
            unavailable_files.append(f"{ano}-{mes} (arquivo vazio)")
        else:
          unavailable_files.append(f"{ano}-{mes} (HTTP {resp.status_code})")

    pipeline_triggered = bool(needs_pipeline or force_pipeline)
    if pipeline_triggered:
      should_sync_bronze = bool(downloaded_files or force_pipeline)
      with PIPELINE_LOCK:
        execute_medallion_pipeline(
            sync_bronze=should_sync_bronze,
            start_date=dt_start.strftime("%Y-%m-%d"),
            end_date=dt_end.strftime("%Y-%m-%d"),
        )

    return (
        jsonify({
            "status": "completed",
            "project": PROJECT_ID,
            "bucket": BUCKET_NAME,
            "range": {
                "start": dt_start.strftime("%Y-%m-%d"),
                "end": dt_end.strftime("%Y-%m-%d"),
            },
            "downloaded_files": downloaded_files,
            "already_present": already_present,
            "unavailable_files": unavailable_files,
            "pipeline_triggered": pipeline_triggered,
        }),
        200,
    )

  except ValueError as e:
    return jsonify({"status": "bad_request", "error": f"Data ou parâmetro inválido: {e}"}), 400

  except Exception as e:
    err_trace = traceback.format_exc()
    print(f"ERRO NO INGEST-RANGE:\n{err_trace}", flush=True)
    return (
        jsonify({
            "status": "failed",
            "error": str(e),
        }),
        500,
    )


if __name__ == "__main__":
  app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8080)))