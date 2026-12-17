from datetime import date, datetime, timedelta, timezone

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

def test_first_run_lands_everything_and_saves_cutoff(s3: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    cutoff = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)
    seen: dict[str, Any] = {}

    def fake_window(conn: Any, table: str, since: Any, until: Any) -> tuple[list[str], list[tuple]]:
        seen["since"], seen["until"] = since, until
        return ["customer_id", "updated_at"], [("C1", datetime(2026, 12, 16, 17, 57, tzinfo=timezone.utc))]

    monkeypatch.setattr(ecb, "db_cutoff", lambda conn, lag: cutoff)
    monkeypatch.setattr(ecb, "extract_window", fake_window)

    key, count = ecb.land_incremental_table(None, s3, "landing", "customers",
                                            date(2026, 12, 17), "run1", timedelta(minutes=5))

    assert seen["since"] is None                                                     
    assert key == "source=core_customers/ingestion_date=2026-12-17/customers_run1.csv"
    assert count == 1
    assert ecb.read_watermark(s3, "landing", "customers") == cutoff                   


def test_second_run_starts_at_watermark_and_lands_nothing_without_changes(
        s3: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    first_cutoff = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)
    second_cutoff = datetime(2026, 12, 17, 13, 0, tzinfo=timezone.utc)
    ecb.save_watermark(s3, "landing", "customers", first_cutoff)
    seen: dict[str, Any] = {}

    def fake_window(conn: Any, table: str, since: Any, until: Any) -> tuple[list[str], list[tuple]]:
        seen["since"] = since
        return ["customer_id", "updated_at"], []                     # nothing changed

    monkeypatch.setattr(ecb, "db_cutoff", lambda conn, lag: second_cutoff)
    monkeypatch.setattr(ecb, "extract_window", fake_window)

    key, count = ecb.land_incremental_table(None, s3, "landing", "customers",
                                            date(2026, 12, 17), "run2", timedelta(minutes=5))

    assert seen["since"] == first_cutoff                                                     
    assert (key, count) == (None, 0)
    assert ecb.read_watermark(s3, "landing", "customers") == second_cutoff