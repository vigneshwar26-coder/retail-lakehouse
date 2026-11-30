"""Shared MinIO connection. Settings come from the .env file."""
import os

from dotenv import load_dotenv
from minio import Minio

load_dotenv()


def get_client() -> Minio:
    return Minio(
        os.getenv("MINIO_ENDPOINT", "localhost:9000"),
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,  # local only; real S3 would use HTTPS
    )
