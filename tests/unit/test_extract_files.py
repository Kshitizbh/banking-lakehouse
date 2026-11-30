from pathlib import Path
from datetime import date
from typing import Any


import boto3
import pytest
from moto import mock_aws

from ingestion.extract_files import (
    build_landing_key,
    is_already_ingested,
    read_manifest,
    sha256_of_file,
    upload_with_marker,
)

def test_read_manifest_converts_paths_and_sizes(tmp_path: Path) -> None:
    # 1. ARRANGE: create a tiny fake manifest in a temporary folder
    manifest_file = tmp_path / "manifest.csv"
    manifest_file.write_text(
        "relative_path,file_size_bytes,sha256,created_at\n"
        "batch\\balances\\b_2026-01-01.csv,123,abc123,2026-07-23T08:26:13+00:00\n"
    )

    # 2. ACT: run the function
    result = read_manifest(manifest_file)

    # 3. ASSERT: check the result is what we expect
    key = "batch/balances/b_2026-01-01.csv"
    assert key in result
    assert result[key]["size"] == 123       
    assert result[key]["sha256"] == "abc123"        

def test_sha256_of_file_matches_known_value(tmp_path: Path) -> None:
    sample = tmp_path / "sample.txt"
    sample.write_bytes(b"hello")
    # This is the well-known sha256 of the word "hello"
    expected = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
    assert sha256_of_file(sample) == expected


def test_sha256_is_same_with_tiny_chunks(tmp_path: Path) -> None:
    sample = tmp_path / "sample.txt"
    sample.write_bytes(b"hello")
    # Reading 2 bytes at a time must give the same fingerprint as reading it all at once
    assert sha256_of_file(sample, chunk_size=2) == sha256_of_file(sample)

def test_build_landing_key_uses_hive_style_partitions() -> None:
    key = build_landing_key("transactions", date(2026, 11, 25), "transactions_2026-01-01.csv")
    assert key == "source=transactions/ingestion_date=2026-11-25/transactions_2026-01-01.csv"

@pytest.fixture
def s3(monkeypatch: pytest.MonkeyPatch) -> Any:
    """A fake, empty S3 with a 'landing' bucket, for tests only."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="landing")
        yield client


def test_upload_writes_file_unchanges_and_marker(s3: Any, tmp_path: Path) -> None:
    # 1. ARRANGE: create a tiny fake file to upload
    f = tmp_path / "sample.txt"
    f.write_bytes("a,b\n1,2\n".encode("utf-8"))
    key = "source=x/ingestion_date=2026-11-25/t.txt"

    assert is_already_ingested(s3, "landing", "abc") is False
    upload_with_marker(s3, "landing", f, key, "abc")
    assert is_already_ingested(s3, "landing", "abc") is True

    landed = s3.get_object(Bucket="landing", Key=key)["Body"].read()
    assert landed == f.read_bytes()   # landing = byte-for-byte the original
