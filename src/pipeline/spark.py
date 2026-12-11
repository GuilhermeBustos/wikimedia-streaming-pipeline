"""SparkSession factory shared by every stage and the notebook."""

from __future__ import annotations

from pyspark.sql import SparkSession


def build_spark(app_name: str = "wikimedia-pipeline") -> SparkSession:
    """Create a local Spark session in UTC, with few shuffle partitions for a small stream."""
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
