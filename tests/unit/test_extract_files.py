from pathlib import Path
from datetime import date
from typing import Any


import boto3
import pytest
from moto import mock_aws
import hashlib


from ingestion.extract_files import (
    build_landing_key,
    is_already_ingested,
    read_manifest,
    sha256_of_file,
    upload_with_marker,
    ingest_files,
    marker_key,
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

def make_fake_drop(tmp_path: Path, content: bytes, manifest_sha: str) -> Path:
    """Create a fake drop folder with a manifest and one file, for testing. data/batch/transactions/t.csv plus a manifest that lists it."""
    data_dir = tmp_path / "data"
    folder = data_dir / "batch" / "transactions"
    folder.mkdir(parents=True)
    (folder / "t.csv").write_bytes(content)
    (data_dir / "manifests").mkdir()
    (data_dir / "manifests" / "source_manifest.csv").write_text(
        f"relative_path,file_size_bytes,sha256,created_at\n"
        f"batch/transactions/t.csv,{len(content)},{manifest_sha},2026-01-01T00:00:00+00:00\n"
    )
    return data_dir


def test_second_run_skips_already_landed_files(s3: Any, tmp_path: Path) -> None:
    content = b"id,amount\n1,10\n"
    data_dir = make_fake_drop(tmp_path, content, hashlib.sha256(content).hexdigest())
    # 1. ARRANGE: ingest the drop once
    first = ingest_files(s3, "landing", data_dir, date(2026, 11, 30), "run1")
    second = ingest_files(s3, "landing", data_dir, date(2026, 12, 1), "run2")
    assert first == {"uploaded" : 1, "skipped" : 0, "rejected" : 0}
    assert second == {"uploaded" : 0, "skipped" : 1, "rejected" : 0}

def test_file_with_wrong_hash_is_rejected_and_not_landed(s3: Any, tmp_path: Path) -> None:
    content = b"id,amount\n1,10\n"
    data_dir = make_fake_drop(tmp_path, content, "0" * 64)   # manifest claims a different hash
    counts = ingest_files(s3, "landing", data_dir, date(2026, 11, 30), "run1")
    assert counts["rejected"] == 1                         
    assert "Contents" not in s3.list_objects_v2(Bucket="landing")   # bucket is still empty

def test_marker_key_is_hidden_from_query_engines() -> None:
    assert marker_key("abc") == "_ingested/abc.json"