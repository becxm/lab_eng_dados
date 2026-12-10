from datetime import datetime, timezone
from pathlib import Path
from google.cloud import storage


class GCSStorageHandler:
    def __init__(self, bucket_name: str, upload_chunk_size: int = 8 * 1024 * 1024):
        self.bucket_name = bucket_name
        self.upload_chunk_size = upload_chunk_size
        self.client = storage.Client()
        self.bucket = self.client.bucket(bucket_name)

    def is_valid_object_present(self, blob_path: str, min_size_bytes: int) -> bool:
        blob = self.bucket.blob(blob_path)
        if not blob.exists():
            return False
        blob.reload()
        return bool(blob.size and blob.size >= min_size_bytes)

    def upload_from_file(self, local_path: Path, blob_path: str, source_url: str) -> str:
        blob = self.bucket.blob(blob_path, chunk_size=self.upload_chunk_size)
        blob.metadata = {
            "source_url": source_url,
            "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
            "pipeline": "nyc-tlc-yellow-taxi",
        }
        blob.upload_from_filename(
            str(local_path),
            content_type="application/octet-stream",
            timeout=300,
        )
        return f"gs://{self.bucket_name}/{blob_path}"

    def upload_from_bytes(self, data: bytes, blob_path: str, content_type: str, source_url: str) -> str:
        blob = self.bucket.blob(blob_path)
        blob.metadata = {
            "source_url": source_url,
            "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
            "pipeline": "nyc-tlc-lookup",
        }
        blob.upload_from_string(data, content_type=content_type, timeout=60)
        return f"gs://{self.bucket_name}/{blob_path}"