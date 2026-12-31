from datetime import date

import pytest

from batch.bronze_helpers import ingestion_date_from_path, select_new_files

KEY = "s3a://landing/source=transactions/ingestion_date=2026-11-30/transactions_2026-01-01.csv"


def test_ingestion_date_is_taken_from_the_path_not_the_file_name() -> None:
    assert ingestion_date_from_path(KEY) == date(2026, 11, 30)


def test_path_without_ingestion_date_fails_loudly() -> None:
    with pytest.raises(ValueError):
        ingestion_date_from_path("s3a://landing/source=transactions/transactions_2026-01-01.csv")


def test_select_new_files_skips_loaded_and_sorts() -> None:
    landing = ["s3a://l/b.csv", "s3a://l/a.csv", "s3a://l/c.csv"]
    loaded = {"s3a://l/b.csv"}
    assert select_new_files(landing, loaded) == ["s3a://l/a.csv", "s3a://l/c.csv"]


def test_first_run_with_nothing_loaded_selects_everything() -> None:
    assert select_new_files(["s3a://l/b.csv", "s3a://l/a.csv"], set()) == ["s3a://l/a.csv", "s3a://l/b.csv"]
