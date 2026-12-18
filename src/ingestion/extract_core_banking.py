"""Extract core-banking tables from Postgres into the landing bucket (full and incremental)."""
import csv
import io
import os
from datetime import date
from typing import Any
import json
from datetime import date, datetime, timedelta
from botocore.exceptions import ClientError

import logging
import time
import uuid
from dotenv import load_dotenv
from common.log_config import setup_logging

import psycopg
from psycopg import sql

from ingestion.extract_files import (
    build_landing_key,
    make_s3_client,
)

logger = logging.getLogger(__name__)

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

def watermark_key(table: str) -> str:
    """ Where one table's watermark lives in the bucket (underscore = hidden from query engines). """
    return f"_state/core_{table}.json"


def read_watermark(s3:Any, bucket:str, table:str) -> datetime | None:
    """ Return the saved watermark for a table, on None if it has never been extracted. """
    try:
        obj = s3.get_object(Bucket=bucket, Key=watermark_key(table))
    except ClientError as err:
        if err.response["Error"]["Code"] in ("404", "NoSuchKey"):
            return None
        raise
    state = json.loads(obj["Body"].read())
    return datetime.fromisoformat(state["watermark"])

def save_watermark(s3:Any, bucket:str, table:str, watermark: datetime) -> None:
    """ Store the newest updated_at that has been landed for a table. """
    state = {"table": table,  "watermark": watermark.isoformat()}
    s3.put_object(Bucket=bucket, Key=watermark_key(table), Body=json.dumps(state).encode("utf-8"))

INCREMENTAL_TABLES = ("customers", "accounts")


def db_cutoff(conn: psycopg.Connection, lag: timedelta) -> datetime:
    """The database's own clock minus the settle lag. Rows newer than this are too fresh to read."""
    with conn.cursor() as cur:
        cur.execute("SELECT now() - %s", (lag,))
        return cur.fetchone()[0]


def extract_window(conn: psycopg.Connection, table: str, since: datetime | None,
                   until: datetime) -> tuple[list[str], list[tuple]]:
    """Rows with since < updated_at <= until (no lower limit when since is None), oldest first."""
    if since is None:
        query = sql.SQL("SELECT * FROM {} WHERE updated_at <= %s ORDER BY updated_at").format(sql.Identifier(table))
        params: tuple = (until,)
    else:
        query = sql.SQL("SELECT * FROM {} WHERE updated_at > %s AND updated_at <= %s ORDER BY updated_at").format(sql.Identifier(table))
        params = (since, until)
    with conn.cursor() as cur:
        cur.execute(query, params)
        columns = [col.name for col in cur.description]
        rows = cur.fetchall()
    return columns, rows

def land_incremental_table(conn: psycopg.Connection, s3:Any, bucket: str, table: str, ingestion_date: date, run_id: str, lag: timedelta) -> tuple[str | None, int]:
    """ Land rows changed since the last watermark, upto the settle cutoff; then move the watermark. """
    since = read_watermark(s3, bucket, table)
    until = db_cutoff(conn, lag)
    columns, rows = extract_window(conn, table, since, until)

    key = None
    if rows:
        key = build_landing_key(f"core_{table}", ingestion_date, f"{table}_{run_id}.csv")
        s3.put_object(Bucket=bucket, Key=key, Body=rows_to_csv_bytes(columns, rows))

    save_watermark(s3, bucket, table, until)
    return key, len(rows)

def main() -> int:
    """ Entry point: land the reference table (full) and customers/account (incremental). """
    load_dotenv()
    setup_logging()
    run_id = uuid.uuid4().hex[:8]
    ingestion_date = date.today()
    bucket = os.environ["LANDING_BUCKET"]
    lag = timedelta(minutes=float(os.getenv("EXTRACT_LAG_MINUTES", "5")))
    logger.info("run_id=%s event=extract_started ingestion_date=%s lag=%s", run_id, ingestion_date, lag)

    s3 = make_s3_client()
    started = time.monotonic()
    total_rows = 0
    try:
        with make_pg_connection() as conn:
            for table in REFERENCE_TABLES:
                key, count = land_full_table(conn, s3, bucket, table, ingestion_date)
                logger.info("run_id=%s event=table_landed mode=full table=%s rowss=%d key=%s", run_id, table, count, key)
                total_rows += count
            
            for table in INCREMENTAL_TABLES:
                key, count = land_incremental_table(conn, s3, bucket, table, ingestion_date, run_id, lag)
                if key is None:
                    logger.info("run_id=%s event=table_unchanged mode=incremental table=%s rows=0", run_id, table)
                else:
                    logger.info("run_id=%s event=table_landed mode=incremental table=%s rows=%d key=%s", run_id, table, count, key)
                total_rows += count
    except Exception:
        logger.exception("run_id=%s event=extract_failed, run_id")
        return 1

    logger.info("run_id=%s event=extract_finished rows=%d duration_s=%.1f", run_id, total_rows, time.monotonic() - started)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
                    

