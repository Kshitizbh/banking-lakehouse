""" Pure helper for Bronze loads. No spark imports, so they can be unit-tested anywhere. """
import re
from datetime import date

INGESTION_DATE_PATTERN = re.compile(r"ingestion_date=(\d{4}-\d{2}-\d{2})")

def ingestion_date_from_path(path: str) -> date:
    """Return the landing ingestion date from a path like .../ingestion_date=2026-11-30/file.csv."""
    match = INGESTION_DATE_PATTERN.search(path)
    if match is None:
        raise ValueError(f"No ingestion_date=YYYY-MM-DD in path: {path}")
    return date.fromisoformat(match.group(1))

def select_new_files(landing_files: list[str], loaded:set[str]) -> list[str]:
    """ Landing files not yet loaded into Bronze, in a stable (sorted) order."""
    return sorted(f for f in landing_files if f not in loaded)
    