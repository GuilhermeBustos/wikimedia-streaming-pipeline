"""SparkSession factory shared by every stage and the notebook."""

from __future__ import annotations

from pyspark.sql import SparkSession


def build_spark(app_name: str = "wikimedia-pipeline") -> SparkSession:
    """Local Spark session (inside the container) with settings suited to a small stream."""
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        # Event timestamps and windows are all in UTC, regardless of the host's timezone.
        .config("spark.sql.session.timeZone", "UTC")
        # The default (200) is meant for clusters; a few partitions suit one container.
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
