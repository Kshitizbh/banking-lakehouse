"""Spark session factory and Hadoop file listing for batch jobs (runs inside the spark container)."""
import sys

from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    """Create (or reuse) a Spark session. Catalog and S3A settings come from spark-defaults.conf."""
    return SparkSession.builder.appName(app_name).getOrCreate()


def list_files(spark: SparkSession, prefix: str, suffix: str = ".csv") -> list[str]:
    """Every file under an s3a:// prefix (all sub-folders), as sorted full s3a:// paths; [] if none."""
    jvm = spark.sparkContext._jvm                              # Spark's Java side (Hadoop lives there)
    conf = spark.sparkContext._jsc.hadoopConfiguration()       # includes our fs.s3a.* settings
    path = jvm.org.apache.hadoop.fs.Path(prefix)
    fs = path.getFileSystem(conf)
    if not fs.exists(path):
        return []
    files: list[str] = []
    it = fs.listFiles(path, True)                              # True = recursive
    while it.hasNext():
        file_path = it.next().getPath().toString()
        if file_path.endswith(suffix):
            files.append(file_path)
    return sorted(files)


if __name__ == "__main__":
    # Quick check: count files under each prefix given on the command line.
    spark = get_spark("list-files-check")
    for prefix in sys.argv[1:]:
        found = list_files(spark, prefix)
        print(f"{prefix} -> {len(found)} files; first: {found[0] if found else None}")
    spark.stop()