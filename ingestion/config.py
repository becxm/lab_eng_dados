import os
from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class PipelineConfig:
    bucket_name: str
    start_date: datetime
    end_date: datetime | None
    base_data_url: str = "https://d37ci6vzurychx.cloudfront.net/trip-data"
    zone_lookup_url: str = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
    raw_prefix: str = "raw"
    chunk_size_bytes: int = 8 * 1024 * 1024  # 8 MB

    @classmethod
    def from_env(cls) -> "PipelineConfig":
        bucket_name = os.environ.get("GCS_BUCKET_NAME", "").strip()
        if not bucket_name:
            raise EnvironmentError("A variável de ambiente 'GCS_BUCKET_NAME' é obrigatória.")

        start_date_str = os.environ.get("START_DATE", "2026-01").strip()
        try:
            start_date = datetime.strptime(start_date_str, "%Y-%m")
        except ValueError as exc:
            raise ValueError(f"START_DATE inválida ('{start_date_str}'). Use o formato 'AAAA-MM'.") from exc

        end_date_str = os.environ.get("END_DATE", "").strip()
        end_date = None
        if end_date_str:
            try:
                end_date = datetime.strptime(end_date_str, "%Y-%m")
            except ValueError as exc:
                raise ValueError(f"END_DATE inválida ('{end_date_str}'). Use o formato 'AAAA-MM'.") from exc

        return cls(
            bucket_name=bucket_name,
            start_date=start_date,
            end_date=end_date,
        )