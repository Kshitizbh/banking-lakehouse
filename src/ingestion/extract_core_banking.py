"""Extract core-banking tables from Postgres into the landing bucket (full and incremental)."""
import csv
import io
import os
from datetime import date
from typing import Any

import psycopg
from psycopg import sql

from ingestion.extract_files import build_landing_key

REFERENCE_TABLES = ("branches", "merchant_categories", "transaction_types")


def make_pg_connection() -> psycopg.Connection:
    """Connect to the core_banking database using settings from the environment."""
    return psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def extract_table(conn: psycopg.Connection, table: str) -> tuple[list[str], list[tuple]]:
    """Read every row of one table; return (column names, rows)."""
    query = sql.SQL("SELECT * FROM {} ORDER BY 1").format(sql.Identifier(table))
    with conn.cursor() as cur:
        cur.execute(query)
        columns = [col.name for col in cur.description]
        rows = cur.fetchall()                                  
    return columns, rows

def to_csv_value(value: Any) -> str:
    """ CSV text for one value: empty for NULL, ISO format for dates and timestamps."""
    if value is None:
        return ""
    if isinstance(value, date):
        return value.isoformat()
    return str(value)

def rows_to_csv_bytes(columns: list[str], rows: list[tuple]) -> bytes:
    """Turn query results into UTF-8 CSV bytes: a header line, then one line per row."""
    buffer = io.StringIO()                            # a "file" that lives in memory
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(columns)                            
    for row in rows:
        writer.writerow([to_csv_value(v) for v in row])
    return buffer.getvalue().encode("utf-8")

def land_full_table(conn: psycopg.Connection, s3: Any, bucket: str,
                    table: str, ingestion_date: date) -> tuple[str, int]:
    """Extract one whole table and land it as CSV; return (key, row count)."""
    columns, rows = extract_table(conn, table)
    key = build_landing_key(f"ref_{table}", ingestion_date, f"{table}.csv")
    s3.put_object(Bucket=bucket, Key=key, Body=rows_to_csv_bytes(columns, rows))
    return key, len(rows)