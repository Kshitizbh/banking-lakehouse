from datetime import date, datetime, timezone

from ingestion.extract_core_banking import rows_to_csv_bytes

from typing import Any
import pytest
from ingestion.extract_files import build_landing_key
import ingestion.extract_core_banking as ecb


def test_rows_to_csv_bytes_writes_header_nulls_iso_dates_and_quotes() -> None:
    columns = ["branch_id", "branch_name", "opened_date", "updated_at", "note"]
    rows = [
        ("BR0001", "Koshi, North", date(2011, 2, 2),
         datetime(2026, 12, 16, 17, 57, 21, tzinfo=timezone.utc), None),
    ]

    lines = rows_to_csv_bytes(columns, rows).decode("utf-8").splitlines()

    assert lines == [
        "branch_id,branch_name,opened_date,updated_at,note",
        'BR0001,"Koshi, North",2011-02-02,2026-12-16T17:57:21+00:00,'
,       
    ]

def test_land_full_table_writes_csv_to_ref_partition(s3: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    # Pretend the database returned one row, so no Postgres is needed for this test
    monkeypatch.setattr(ecb, "extract_table", lambda conn, table: (["code", "name"], [("DEP", "Deposit")]))

    key, count = ecb.land_full_table(None, s3, "landing", "transaction_types", date(2026, 12, 17))

    assert key == "source=ref_transaction_types/ingestion_date=2026-12-17/transaction_types.csv"
    assert count == 1
    body = s3.get_object(Bucket="landing", Key=key)["Body"].read().decode("utf-8")
    assert body == "code,name\nDEP,Deposit\n"

def test_read_watermark_is_none_when_never_extracted(s3: Any) -> None:
    assert ecb.read_watermark(s3, "landing", "customers") is None              


def test_watermark_round_trip_keeps_microseconds_and_timezone(s3: Any) -> None:
    wm = datetime(2026, 12, 17, 10, 0, 0, 123456, tzinfo=timezone.utc)
    ecb.save_watermark(s3, "landing", "customers", wm)
    assert ecb.read_watermark(s3, "landing", "customers") == wm               


def test_saving_again_replaces_the_old_watermark(s3: Any) -> None:
    ecb.save_watermark(s3, "landing", "customers", datetime(2026, 12, 17, 10, 0, tzinfo=timezone.utc))
    ecb.save_watermark(s3, "landing", "customers", datetime(2026, 12, 17, 11, 0, tzinfo=timezone.utc))
    assert ecb.read_watermark(s3, "landing", "customers") == datetime(2026, 12, 17, 11, 0, tzinfo=timezone.utc)