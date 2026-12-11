-- ============================================================================
-- GOLD ATUALIZADA: Processa APENAS os meses existentes na Silver
-- Projeto: beca-15
-- Origens: rebeca_silver.yellow_trips_refined e rebeca_bronze.taxi_zone_lookup
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS `beca-15.rebeca_gold`;

-- 1. Tabela principal OBT na Gold (particionada por dia)
CREATE TABLE IF NOT EXISTS `beca-15.rebeca_gold.yellow_trips_gold_obt` (
  trip_id STRING,
  vendor_id INT64,
  vendor_name STRING,
  pickup_datetime TIMESTAMP,
  dropoff_datetime TIMESTAMP,
  pickup_date DATE,
  pickup_year INT64,
  pickup_month INT64,
  pickup_dayofweek INT64,
  pickup_dayofweek_desc STRING,
  pickup_hour INT64,
  trip_duration_sec INT64,
  trip_duration_min NUMERIC,
  passenger_count INT64,
  trip_distance_miles NUMERIC,
  rate_code_id INT64,
  rate_code_desc STRING,
  store_and_fwd_flag BOOL,
  store_and_fwd_desc STRING,
  pickup_location_id INT64,
  pickup_borough STRING,
  pickup_zone STRING,
  dropoff_location_id INT64,
  dropoff_borough STRING,
  dropoff_zone STRING,
  pickup_longitude FLOAT64,
  pickup_latitude FLOAT64,
  dropoff_longitude FLOAT64,
  dropoff_latitude FLOAT64,
  payment_type INT64,
  payment_type_desc STRING,
  fare_amount NUMERIC,
  extra_amount NUMERIC,
  mta_tax NUMERIC,
  tip_amount NUMERIC,
  tolls_amount NUMERIC,
  improvement_surcharge NUMERIC,
  congestion_surcharge NUMERIC,
  airport_fee NUMERIC,
  cbd_congestion_fee NUMERIC,
  total_amount NUMERIC,
  dq_invalid_duration BOOL,
  dq_zero_distance BOOL,
  dq_negative_fare BOOL,
  dq_unknown_zone BOOL,
  is_invalid_trip BOOL,
  is_valid_trip BOOL,
  source_year_month STRING,
  schema_era STRING
)
PARTITION BY pickup_date
CLUSTER BY payment_type, pickup_location_id, dropoff_location_id;

-- 2. Procedure incremental e idempotente da Gold: percorre APENAS os meses da Silver
CREATE OR REPLACE PROCEDURE `beca-15.rebeca_gold.sp_build_gold_range`(
  p_start_date DATE,
  p_end_date DATE
)
BEGIN
  DECLARE v_ano INT64;
  DECLARE v_mes INT64;
  DECLARE v_source_ym STRING;
  DECLARE v_month_start DATE;
  DECLARE v_month_end DATE;

  -- Descobre apenas os meses (YYYY-MM) que já existem na Silver
  CREATE TEMP TABLE temp_silver_months AS
  SELECT DISTINCT
    source_year_month,
    SAFE_CAST(SPLIT(source_year_month, '-')[SAFE_OFFSET(0)] AS INT64) AS ano,
    SAFE_CAST(SPLIT(source_year_month, '-')[SAFE_OFFSET(1)] AS INT64) AS mes
  FROM `beca-15.rebeca_silver.yellow_trips_refined`
  WHERE source_year_month IS NOT NULL
    AND (p_start_date IS NULL OR DATE(
      SAFE_CAST(SPLIT(source_year_month, '-')[SAFE_OFFSET(0)] AS INT64),
      SAFE_CAST(SPLIT(source_year_month, '-')[SAFE_OFFSET(1)] AS INT64),
      1
    ) >= DATE_TRUNC(p_start_date, MONTH))
    AND (p_end_date IS NULL OR DATE(
      SAFE_CAST(SPLIT(source_year_month, '-')[SAFE_OFFSET(0)] AS INT64),
      SAFE_CAST(SPLIT(source_year_month, '-')[SAFE_OFFSET(1)] AS INT64),
      1
    ) <= DATE_TRUNC(p_end_date, MONTH));

  FOR item IN (
    SELECT source_year_month, ano, mes
    FROM temp_silver_months
    WHERE ano IS NOT NULL AND mes BETWEEN 1 AND 12
    ORDER BY ano ASC, mes ASC
  ) DO
    SET v_source_ym = item.source_year_month;
    SET v_ano = item.ano;
    SET v_mes = item.mes;
    SET v_month_start = DATE(v_ano, v_mes, 1);
    SET v_month_end = LAST_DAY(v_month_start, MONTH);

    -- Idempotência: remove apenas o mês processado antes de inserir novamente
    DELETE FROM `beca-15.rebeca_gold.yellow_trips_gold_obt`
    WHERE source_year_month = v_source_ym
      AND pickup_date BETWEEN DATE_SUB(v_month_start, INTERVAL 1 DAY) AND DATE_ADD(v_month_end, INTERVAL 1 DAY);

    INSERT INTO `beca-15.rebeca_gold.yellow_trips_gold_obt` (
      trip_id,
      vendor_id,
      vendor_name,
      pickup_datetime,
      dropoff_datetime,
      pickup_date,
      pickup_year,
      pickup_month,
      pickup_dayofweek,
      pickup_dayofweek_desc,
      pickup_hour,
      trip_duration_sec,
      trip_duration_min,
      passenger_count,
      trip_distance_miles,
      rate_code_id,
      rate_code_desc,
      store_and_fwd_flag,
      store_and_fwd_desc,
      pickup_location_id,
      pickup_borough,
      pickup_zone,
      dropoff_location_id,
      dropoff_borough,
      dropoff_zone,
      pickup_longitude,
      pickup_latitude,
      dropoff_longitude,
      dropoff_latitude,
      payment_type,
      payment_type_desc,
      fare_amount,
      extra_amount,
      mta_tax,
      tip_amount,
      tolls_amount,
      improvement_surcharge,
      congestion_surcharge,
      airport_fee,
      cbd_congestion_fee,
      total_amount,
      dq_invalid_duration,
      dq_zero_distance,
      dq_negative_fare,
      dq_unknown_zone,
      is_invalid_trip,
      is_valid_trip,
      source_year_month,
      schema_era
    )
    WITH silver_filtered AS (
      SELECT *
      FROM `beca-15.rebeca_silver.yellow_trips_refined`
      WHERE source_year_month = v_source_ym
        AND pickup_date BETWEEN DATE_SUB(v_month_start, INTERVAL 1 DAY) AND DATE_ADD(v_month_end, INTERVAL 1 DAY)
    ),
    translated AS (
      SELECT
        r.trip_id,

        -- 1. Operadora do taxímetro (ID numérico + descrição completa)
        CASE r.vendor_raw
          WHEN '1' THEN 1 WHEN 'CMT' THEN 1
          WHEN '2' THEN 2 WHEN 'VTS' THEN 2
          WHEN '6' THEN 6
          WHEN '7' THEN 7
          ELSE 99
        END AS vendor_id,
        CASE r.vendor_raw
          WHEN '1' THEN 'Creative Mobile Technologies (Provedora 1)'
          WHEN 'CMT' THEN 'Creative Mobile Technologies (Provedora 1)'
          WHEN '2' THEN 'Curb Mobility / VeriFone (Provedora 2)'
          WHEN 'VTS' THEN 'Curb Mobility / VeriFone (Provedora 2)'
          WHEN '6' THEN 'Myle Technologies (Provedora 6)'
          WHEN '7' THEN 'Helix (Provedora 7)'
          ELSE 'Operadora Desconhecida'
        END AS vendor_name,

        r.pickup_datetime,
        r.dropoff_datetime,
        r.pickup_date,
        EXTRACT(YEAR FROM DATETIME(r.pickup_datetime, 'America/New_York')) AS pickup_year,
        EXTRACT(MONTH FROM DATETIME(r.pickup_datetime, 'America/New_York')) AS pickup_month,
        EXTRACT(DAYOFWEEK FROM DATETIME(r.pickup_datetime, 'America/New_York')) AS pickup_dayofweek,
        CASE EXTRACT(DAYOFWEEK FROM DATETIME(r.pickup_datetime, 'America/New_York'))
          WHEN 1 THEN 'Domingo'
          WHEN 2 THEN 'Segunda-feira'
          WHEN 3 THEN 'Terça-feira'
          WHEN 4 THEN 'Quarta-feira'
          WHEN 5 THEN 'Quinta-feira'
          WHEN 6 THEN 'Sexta-feira'
          WHEN 7 THEN 'Sábado'
        END AS pickup_dayofweek_desc,
        EXTRACT(HOUR FROM DATETIME(r.pickup_datetime, 'America/New_York')) AS pickup_hour,
        r.trip_duration_sec,
        ROUND(SAFE_DIVIDE(CAST(r.trip_duration_sec AS NUMERIC), 60), 2) AS trip_duration_min,
        r.passenger_count,
        r.trip_distance_miles,

        -- 2. Código da tarifa (ID numérico + descrição completa da regra tarifária)
        CASE
          WHEN r.rate_code_raw BETWEEN 1 AND 6 THEN r.rate_code_raw
          ELSE 99
        END AS rate_code_id,
        CASE r.rate_code_raw
          WHEN 1 THEN 'Tarifa Padrão Urbana (Cidade de Nova York)'
          WHEN 2 THEN 'Tarifa Fixa - Aeroporto Internacional John F. Kennedy'
          WHEN 3 THEN 'Tarifa Especial - Aeroporto Internacional de Newark'
          WHEN 4 THEN 'Tarifa Intermunicipal - Condados de Nassau ou Westchester'
          WHEN 5 THEN 'Tarifa Negociada Diretamente com o Passageiro'
          WHEN 6 THEN 'Tarifa de Corrida Compartilhada em Grupo'
          ELSE 'Tipo de Tarifa Desconhecido'
        END AS rate_code_desc,

        -- 3. Indicador de transmissão offline (booleano + descrição completa)
        r.store_and_fwd_flag,
        CASE r.store_and_fwd_flag
          WHEN TRUE THEN 'Armazenada na Memória do Veículo (Sem Sinal no Momento)'
          WHEN FALSE THEN 'Transmitida em Tempo Real ao Servidor'
          ELSE 'Status de Transmissão Não Informado'
        END AS store_and_fwd_desc,

        -- 4. Zonas de embarque e desembarque
        r.pickup_location_id,
        COALESCE(pu.Borough, 'Distrito Desconhecido') AS pickup_borough,
        COALESCE(pu.Zone, 'Zona Desconhecida') AS pickup_zone,
        r.dropoff_location_id,
        COALESCE(do_z.Borough, 'Distrito Desconhecido') AS dropoff_borough,
        COALESCE(do_z.Zone, 'Zona Desconhecida') AS dropoff_zone,
        r.pickup_longitude,
        r.pickup_latitude,
        r.dropoff_longitude,
        r.dropoff_latitude,

        -- 5. Meio de pagamento (ID numérico + descrição completa em português)
        CASE r.payment_type_raw
          WHEN '0' THEN 0
          WHEN '1' THEN 1 WHEN 'CRD' THEN 1 WHEN 'CREDIT' THEN 1
          WHEN '2' THEN 2 WHEN 'CSH' THEN 2 WHEN 'CASH' THEN 2
          WHEN '3' THEN 3 WHEN 'NOC' THEN 3 WHEN 'NO CHARGE' THEN 3
          WHEN '4' THEN 4 WHEN 'DIS' THEN 4 WHEN 'DISPUTE' THEN 4
          WHEN '5' THEN 5 WHEN 'UNK' THEN 5 WHEN 'UNKNOWN' THEN 5
          WHEN '6' THEN 6 WHEN 'VOIDED TRIP' THEN 6
          ELSE 99
        END AS payment_type,
        CASE r.payment_type_raw
          WHEN '0' THEN 'Tarifa Flexível (Solicitação via Aplicativo)'
          WHEN '1' THEN 'Cartão de Crédito'
          WHEN 'CRD' THEN 'Cartão de Crédito'
          WHEN 'CREDIT' THEN 'Cartão de Crédito'
          WHEN '2' THEN 'Dinheiro em Espécie'
          WHEN 'CSH' THEN 'Dinheiro em Espécie'
          WHEN 'CASH' THEN 'Dinheiro em Espécie'
          WHEN '3' THEN 'Sem Cobrança (Corrida Isenta ou Cortesia)'
          WHEN 'NOC' THEN 'Sem Cobrança (Corrida Isenta ou Cortesia)'
          WHEN 'NO CHARGE' THEN 'Sem Cobrança (Corrida Isenta ou Cortesia)'
          WHEN '4' THEN 'Pagamento em Disputa ou Contestação'
          WHEN 'DIS' THEN 'Pagamento em Disputa ou Contestação'
          WHEN 'DISPUTE' THEN 'Pagamento em Disputa ou Contestação'
          WHEN '5' THEN 'Meio de Pagamento Desconhecido'
          WHEN 'UNK' THEN 'Meio de Pagamento Desconhecido'
          WHEN 'UNKNOWN' THEN 'Meio de Pagamento Desconhecido'
          WHEN '6' THEN 'Viagem Anulada ou Cancelada'
          WHEN 'VOIDED TRIP' THEN 'Viagem Anulada ou Cancelada'
          ELSE 'Outro Meio de Pagamento Não Mapeado'
        END AS payment_type_desc,

        r.fare_amount,
        r.extra_amount,
        r.mta_tax,
        r.tip_amount,
        r.tolls_amount,
        r.improvement_surcharge,
        r.congestion_surcharge,
        r.airport_fee,
        r.cbd_congestion_fee,
        r.total_amount,
        r.dq_invalid_duration,
        r.dq_zero_distance,
        r.dq_negative_fare,
        r.dq_unknown_zone,
        (
          r.dq_invalid_duration
          OR r.dq_zero_distance
          OR r.dq_negative_fare
        ) AS is_invalid_trip,
        (
          NOT r.dq_invalid_duration
          AND NOT r.dq_zero_distance
          AND NOT r.dq_negative_fare
        ) AS is_valid_trip,
        r.source_year_month,
        r.schema_era
      FROM silver_filtered AS r
      LEFT JOIN `beca-15.rebeca_bronze.taxi_zone_lookup` AS pu
        ON r.pickup_location_id = SAFE_CAST(pu.LocationID AS INT64)
      LEFT JOIN `beca-15.rebeca_bronze.taxi_zone_lookup` AS do_z
        ON r.dropoff_location_id = SAFE_CAST(do_z.LocationID AS INT64)
    )
    SELECT * FROM translated;
  END FOR;

  -- Tabelas analíticas materializadas (Q2, Q3, Q4, Q6)
  CREATE OR REPLACE TABLE `beca-15.rebeca_gold.gold_q2_um_dia` AS
  SELECT
    COUNT(*) AS numero_corridas,
    SUM(total_amount) AS soma_total_amount,
    AVG(trip_distance_miles) AS media_trip_distance
  FROM `beca-15.rebeca_gold.yellow_trips_gold_obt`
  WHERE pickup_date = DATE '2022-01-15';

  CREATE OR REPLACE TABLE `beca-15.rebeca_gold.gold_q3_por_meio_pagamento` AS
  SELECT
    payment_type,
    ANY_VALUE(payment_type_desc) AS payment_type_desc,
    COUNT(*) AS numero_corridas,
    SUM(total_amount) AS soma_total_amount,
    AVG(total_amount) AS ticket_medio
  FROM `beca-15.rebeca_gold.yellow_trips_gold_obt`
  WHERE payment_type IS NOT NULL
  GROUP BY payment_type
  ORDER BY numero_corridas DESC;

  CREATE OR REPLACE TABLE `beca-15.rebeca_gold.gold_q4_corridas_quebram_regra` AS
  SELECT
    COUNTIF(is_invalid_trip) AS corridas_invalidas,
    COUNTIF(dq_zero_distance) AS falha_distancia,
    COUNTIF(dq_negative_fare) AS falha_valor,
    COUNTIF(dq_invalid_duration) AS falha_duracao,
    COUNTIF(dq_unknown_zone) AS falha_zona
  FROM `beca-15.rebeca_gold.yellow_trips_gold_obt`;

  CREATE OR REPLACE TABLE `beca-15.rebeca_gold.gold_q6_top5_destinos` AS
  SELECT
    dropoff_zone AS nome_zona,
    dropoff_borough AS borough,
    COUNT(*) AS quantidade
  FROM `beca-15.rebeca_gold.yellow_trips_gold_obt`
  WHERE dropoff_location_id IS NOT NULL
    AND dropoff_location_id NOT IN (264, 265)
  GROUP BY dropoff_zone, dropoff_borough
  ORDER BY quantidade DESC
  LIMIT 5;
END;

-- 3. Atalho sem argumentos para processar tudo o que estiver na Silver
CREATE OR REPLACE PROCEDURE `beca-15.rebeca_gold.sp_build_gold_all`()
BEGIN
  CALL `beca-15.rebeca_gold.sp_build_gold_range`(NULL, NULL);
END;

-- CALL `beca-15.rebeca_gold.sp_build_gold_all`();
