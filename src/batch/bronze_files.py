"""Bronze load for the daily file drops: landing CSVs → Iceberg lakehouse.bronze.<source> (text columns, append)."""
import logging

import faulthandler
import signal

import os
import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from batch.bronze_helpers import select_new_files
from common.log_config import setup_logging
from common.spark_session import get_spark, list_files


faulthandler.register(signal.SIGUSR1)   # on SIGUSR1, print where every Python thread currently is

logger = logging.getLogger(__name__)

FILE_DROP_SOURCES = ("transactions", "balances", "settlements")
INGESTION_DATE_REGEX = r"ingestion_date=(\d{4}-\d{2}-\d{2})"


def loaded_source_files(spark: SparkSession, table: str) -> set[str]:
    """Landing files already loaded into a Bronze table; empty set if the table doesn't exist yet."""
    if not spark.catalog.tableExists(table):
        return set()                                                              
    rows = spark.table(table).select("_source_file").distinct().collect()
    return {row["_source_file"] for row in rows}


def read_raw_csv(spark: SparkSession, paths: list[str]) -> DataFrame:
    """Read CSV files with the header as column names and EVERY value kept as text."""
    return (spark.read
            .option("header", "true")                                        
            .option("inferSchema", "false")
            .csv(paths))


def add_bronze_metadata(df: DataFrame, run_id: str) -> DataFrame:
    """Add lineage columns: which file, which arrival day, when loaded, which run."""
    return (df
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingestion_date",
                        F.to_date(F.regexp_extract("_source_file", INGESTION_DATE_REGEX, 1)))
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_run_id", F.lit(run_id)))                             


def append_to_bronze(spark: SparkSession, df: DataFrame, table: str) -> None:
    """Create the table (partitioned by arrival day) on the first run; append on every later run."""
    if not spark.catalog.tableExists(table):
        df.writeTo(table).partitionedBy(F.col("_ingestion_date")).create()
    else:
        df.writeTo(table).append()                                                 


def load_source(spark: SparkSession, bucket: str, source: str, run_id: str) -> tuple[int, int]:
    """Load one source's new landing files into Bronze; return (new files, rows written)."""
    table = f"lakehouse.bronze.{source}"
    logger.info("event=listing source=%s run_id=%s", source, run_id)
    landing_files = list_files(spark, f"s3a://{bucket}/source={source}/")
    logger.info("event=listed source=%s landing=%d run_id=%s", source, len(landing_files), run_id)
    loaded = loaded_source_files(spark, table)
    logger.info("event=checked_loaded source=%s loaded=%d run_id=%s", source, len(loaded), run_id)
    new_files = select_new_files(landing_files, loaded)
    if not new_files:
        return 0, 0
    logger.info("event=reading source=%s new=%d run_id=%s", source, len(new_files), run_id)
    df = add_bronze_metadata(read_raw_csv(spark, new_files), run_id)
    logger.info("event=writing source=%s run_id=%s", source, run_id)
    append_to_bronze(spark, df, table)
    rows = spark.table(table).where(F.col("_run_id") == F.lit(run_id)).count()          
    return len(new_files), rows


def main() -> int:
    """Entry point: load every file-drop source into Bronze and log a summary."""
    setup_logging()
    run_id = uuid.uuid4().hex[:8]
    bucket = os.environ["LANDING_BUCKET"]
    spark = get_spark("bronze-file-drops")
    logger.info("run_id=%s event=bronze_started sources=%s", run_id, ",".join(FILE_DROP_SOURCES))
    try:
        logger.info("run_id=%s event=creating_namespace", run_id)
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze")
        logger.info("run_id=%s event=namespace_ready", run_id)
        for source in FILE_DROP_SOURCES:
            files, rows = load_source(spark, bucket, source, run_id)
            logger.info("run_id=%s event=source_loaded source=%s new_files=%d rows=%d",
                        run_id, source, files, rows)
    except Exception:
        logger.exception("run_id=%s event=bronze_failed", run_id)
        return 1
    finally:
        spark.stop()
    logger.info("run_id=%s event=bronze_finished", run_id)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())