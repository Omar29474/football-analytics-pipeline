"""Shared helpers for the Bronze-layer extractors."""
import os
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

BRONZE = Path(os.getenv("OUT_DIR", "./data/bronze"))
_s3_client = None

# Files are shared between containers that run as different users (root vs Airflow).
# Make new files/folders readable and writable for everyone so no container gets "permission denied".
os.umask(0)


def make_session() -> requests.Session:
    """HTTP session that retries on temporary errors (429 / 5xx)."""
    session = requests.Session()
    retry = Retry(total=4, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504])
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def upload_to_s3(local_path: Path, key: str) -> None:
    """Upload a file to AWS S3 if AWS_S3_BUCKET is configured."""
    global _s3_client
    bucket = os.getenv("AWS_S3_BUCKET", "").strip()
    if not bucket:
        return
    import boto3

    if _s3_client is None:
        _s3_client = boto3.client("s3", region_name=os.getenv("AWS_REGION") or None)
    _s3_client.upload_file(str(local_path), bucket, key)


def upload_to_azure(local_path: Path, blob_name: str) -> None:
    """Upload a file to Azure Blob Storage if a connection string is configured."""
    conn = os.getenv("AZURE_STORAGE_CONNECTION_STRING", "").strip()
    if not conn:
        return
    from azure.storage.blob import BlobServiceClient

    service = BlobServiceClient.from_connection_string(conn)
    container = service.get_container_client(os.getenv("AZURE_CONTAINER", "bronze"))
    if not container.exists():
        container.create_container()
    with open(local_path, "rb") as f:
        container.upload_blob(name=blob_name, data=f, overwrite=True)


def upload_to_cloud(local_path: Path, key: str) -> None:
    """Upload to every configured cloud (AWS S3 and/or Azure Blob). No-op if none."""
    upload_to_s3(local_path, key)
    upload_to_azure(local_path, key)
