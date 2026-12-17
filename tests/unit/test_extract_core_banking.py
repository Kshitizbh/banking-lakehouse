from datetime import date, datetime, timezone

from ingestion.extract_core_banking import rows_to_csv_bytes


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