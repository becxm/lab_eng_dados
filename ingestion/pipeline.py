import logging
import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from dateutil.relativedelta import relativedelta
try:
    from config import PipelineConfig
    from gcs_client import GCSStorageHandler
    from http_client import ResilientHTTPClient, ResourceNotPublishedError
except ImportError:
    from ingestion.config import PipelineConfig
    from ingestion.gcs_client import GCSStorageHandler
    from ingestion.http_client import ResilientHTTPClient, ResourceNotPublishedError

logger = logging.getLogger(__name__)

@dataclass
class ExecutionMetrics:
    downloaded: int = 0
    skipped: int = 0
    failed: int = 0
    failed_partitions: list[str] = field(default_factory=list)

class NYCTLCIngestionPipeline:
    def __init__(self, config: PipelineConfig):
        self.config = config
        self.http = ResilientHTTPClient(chunk_size=config.chunk_size_bytes)
        self.gcs = GCSStorageHandler(bucket_name=config.bucket_name)
        self.metrics = ExecutionMetrics()

    def _ingest_zone_lookup(self) -> None:
        """Garante a ingestão da tabela dimensional de zonas de táxi."""
        blob_path = f"{self.config.raw_prefix}/taxi_zone_lookup/taxi_zone_lookup.csv"

        if self.gcs.is_valid_object_present(blob_path, min_size_bytes=1024):
            logger.info("Tabela auxiliar taxi_zone_lookup.csv já está íntegra no GCS. Pulando.")
            return

        logger.info("Baixando tabela auxiliar taxi_zone_lookup.csv...")
        content = self.http.fetch_bytes(self.config.zone_lookup_url)
        uri = self.gcs.upload_from_bytes(
            data=content,
            blob_path=blob_path,
            content_type="text/csv",
            source_url=self.config.zone_lookup_url,
        )
        logger.info(f"Tabela auxiliar salva em {uri}")

    def _ingest_partition(self, year: str, month: str) -> bool:
        """
        Processa um único mês (ano/mês).
        Retorna False apenas quando atingir o limite de dados publicados na fonte.
        """
        partition_label = f"{year}-{month}"
        file_name = f"yellow_tripdata_{partition_label}.parquet"
        source_url = f"{self.config.base_data_url}/{file_name}"
        blob_path = f"{self.config.raw_prefix}/yellow_taxi/ano={year}/mes={month}/{file_name}"

        if self.gcs.is_valid_object_present(blob_path, min_size_bytes=1024 * 1024):
            logger.info(f"[{partition_label}] Partição já existe no GCS. Pulando.")
            self.metrics.skipped += 1
            return True

        try:
            with tempfile.TemporaryDirectory() as tmp_dir:
                local_file = Path(tmp_dir) / file_name
                logger.info(f"[{partition_label}] Iniciando download de {source_url}...")

                bytes_count = self.http.download_stream_to_file(source_url, local_file)
                size_mb = bytes_count / (1024 * 1024)

                logger.info(f"[{partition_label}] Download concluído ({size_mb:.2f} MB). Enviando para o GCS...")
                gcs_uri = self.gcs.upload_from_file(local_file, blob_path, source_url)

                logger.info(f"[{partition_label}] Concluído com sucesso -> {gcs_uri}")
                self.metrics.downloaded += 1
                return True

        except ResourceNotPublishedError:
            logger.warning(f"[{partition_label}] Arquivo ainda não publicado pela NYC TLC. Encerrando varredura.")
            return False

        except Exception as exc:
            logger.error(f"[{partition_label}] Falha inesperada ao processar partição: {exc}", exc_info=True)
            self.metrics.failed += 1
            self.metrics.failed_partitions.append(partition_label)
            return True 

    def run(self) -> ExecutionMetrics:
        logger.info(
            f"Iniciando pipeline | Bucket: {self.config.bucket_name} | "
            f"Início: {self.config.start_date.strftime('%Y-%m')}"
        )

        self._ingest_zone_lookup()

        limit_date = self.config.end_date or datetime.now(timezone.utc).replace(tzinfo=None)
        current_date = self.config.start_date

        while current_date <= limit_date:
            year = str(current_date.year)
            month = f"{current_date.month:02d}"

            should_continue = self._ingest_partition(year, month)
            if not should_continue:
                break

            current_date += relativedelta(months=1)

        return self.metrics