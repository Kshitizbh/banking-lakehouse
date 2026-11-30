import csv
import json
import os
from pathlib import Path
import hashlib
from datetime import date, datetime, timezone
from typing import Any

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

def read_manifest(manifest_path: Path) -> dict[str, dict]:
    """
    Reads the sender's manifest into a lookup.

    Returns {relative_path: {"size": int, "sha256": str}}
    Windows backslashes in paths are converted to forward slashes.
    """
    manifest: dict[str, dict] = {}
    with manifest_path.open(newline="") as f:
        for row in csv.DictReader(f):
            path = row["relative_path"].replace("\\", "/")
            manifest[path] = {
                "size": int(row["file_size_bytes"]),
                "sha256": row["sha256"],
            }
    return manifest

def sha256_of_file(file_path: Path, chunk_size: int = 1024 * 1024) -> str:
    """
    Returns the SHA-256 fingerprint of a file as hex text, reading it in chunks.

    Args:
        file_path: Path to the file.
        chunk_size: Size of chunks to read at a time (default: 1MB).

    Returns:
        The SHA256 hash as a hexadecimal string.
    """
    digest = hashlib.sha256()
    with file_path.open("rb") as f:
        while chunk := f.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()

def build_landing_key(source: str, ingestion_date: date, file_name: str) -> str:
    """
    Build the landing object key, partitioned by Hive-style by source and ingestion date.

    Example: source=transactions/ingestion_Date=2026-11-25/transactions_2026-01-01.csv
    """
    ingestion_date_str = ingestion_date.strftime("%Y-%m-%d")
    return f"source={source}/ingestion_date={ingestion_date_str}/{file_name}"


def make_s3_client() -> Any:
    """
    Create an S3 client for SeaweedFS from environmwent variables."""
    return boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name = "us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )

def marker_key(sha256: str) -> str:
    """ Create an S3 client for SeaweedFS from environment variables."""
    return boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name = "us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )

def marker_key(sha256: str) -> str:
    """
    Key of the marker object that records a file as ingested"""
    return f"markers/{sha256}.json"

def is_already_ingested(s3: Any, bucket: str, sha256: str) -> bool:
    """
    Check if a file with the given SHA256 has already been ingested by looking for a marker object in S3.

    Args:
        s3: The S3 client.
        bucket: The name of the S3 bucket.
        sha256: The SHA256 hash of the file.

    Returns:
        True if the marker object exists, False otherwise.
    """
    try:
        s3.head_object(Bucket=bucket, Key=marker_key(sha256))
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "404":
            return False
        raise

def upload_with_marker(s3: Any, bucket: str, file_path: Path, key: str, sha256: str) -> None:
    """
    Upload a file to S3 and create a marker object to indicate it has been ingested.

    Args:
        s3: The S3 client.
        bucket: The name of the S3 bucket.
        file_path: The path to the file to upload.
        key: The S3 key for the uploaded file.
        sha256: The SHA256 hash of the file.
    """
    # Upload the file
    s3.upload_file(str(file_path), bucket, key)

    # Create a marker object
    marker_data = {
        "key": key,
        "sha256": sha256,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }
    s3.put_object(
        Bucket=bucket,
        Key=marker_key(sha256),
        Body=json.dumps(marker_data).encode("utf-8"),
        ContentType="application/json",
    )