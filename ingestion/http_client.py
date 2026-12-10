import logging
from pathlib import Path
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)


class ResourceNotPublishedError(Exception):
    """Lançada quando o arquivo ainda não foi disponibilizado pela NYC TLC (403/404)."""


class ResilientHTTPClient:
    def __init__(self, chunk_size: int = 8 * 1024 * 1024):
        self.chunk_size = chunk_size
        self.session = self._build_session()

    @staticmethod
    def _build_session() -> requests.Session:
        session = requests.Session()
        session.headers.update({"User-Agent": "NYC-TLC-Ingestion-Pipeline/1.0"})

        retry_strategy = Retry(
            total=3,
            backoff_factor=2, 
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET", "HEAD"],
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        return session

    def download_stream_to_file(self, url: str, destination_path: Path) -> int:
        """
        Baixa um arquivo grande via streaming para o disco local.
        Retorna o total de bytes baixados.
        """
        with self.session.get(url, stream=True, timeout=(15, 180)) as response:
            if response.status_code in (403, 404):
                raise ResourceNotPublishedError(f"HTTP {response.status_code} para {url}")

            response.raise_for_status()

            bytes_downloaded = 0
            with open(destination_path, "wb") as file_handle:
                for chunk in response.iter_content(chunk_size=self.chunk_size):
                    if chunk:
                        file_handle.write(chunk)
                        bytes_downloaded += len(chunk)

            return bytes_downloaded

    def fetch_bytes(self, url: str) -> bytes:
        """Baixa arquivos pequenos diretamente em memória."""
        response = self.session.get(url, timeout=(10, 30))
        response.raise_for_status()
        return response.content