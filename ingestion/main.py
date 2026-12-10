import json
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

CURRENT_DIR = Path(__file__).resolve().parent
PARENT_DIR = CURRENT_DIR.parent

for path in (str(CURRENT_DIR), str(PARENT_DIR)):
    if path not in sys.path:
        sys.path.insert(0, path)

try:
    from config import PipelineConfig
    from pipeline import NYCTLCIngestionPipeline
except ImportError:
    from ingestion.config import PipelineConfig
    from ingestion.pipeline import NYCTLCIngestionPipeline


class CloudRunJsonFormatter(logging.Formatter):
    """Formata logs em JSON compatível com o Google Cloud Logging."""

    def format(self, record: logging.LogRecord) -> str:
        log_entry = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "severity": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            log_entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(log_entry, ensure_ascii=False)


def configure_logging() -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(CloudRunJsonFormatter())
    root_logger = logging.getLogger()
    root_logger.handlers.clear()
    root_logger.addHandler(handler)
    root_logger.setLevel(logging.INFO)


def main() -> None:
    configure_logging()
    logger = logging.getLogger("entrypoint")
    start_time = time.monotonic()

    try:
        config = PipelineConfig.from_env()
        pipeline = NYCTLCIngestionPipeline(config)
        metrics = pipeline.run()

        elapsed = time.monotonic() - start_time
        logger.info(
            f"Execução finalizada em {elapsed:.2f}s | "
            f"Baixados: {metrics.downloaded} | Pulados: {metrics.skipped} | Falhas: {metrics.failed}"
        )

        if metrics.failed > 0:
            logger.error(f"Partições com falha: {metrics.failed_partitions}")
            sys.exit(1)

    except Exception as exc:
        logger.critical(f"Erro fatal na inicialização ou execução do pipeline: {exc}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()