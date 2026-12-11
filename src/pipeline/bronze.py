"""Bronze: Kafka topic (raw JSON) -> Parquet.

Stores each event's JSON text untouched, plus its Kafka metadata, so silver can always be
rebuilt from bronze.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from pipeline.config import Settings

QUERY_NAME = "bronze"


def read_kafka(spark: SparkSession, settings: Settings) -> DataFrame:
    """Read the topic as a stream, from the earliest offset on the first run.

    Offsets already deleted by retention are skipped instead of failing the query.
    """
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", settings.kafka_topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )


def to_bronze(kafka_df: DataFrame) -> DataFrame:
    """Kafka records -> raw JSON text, lineage columns and the `ingest_date` partition."""
    return kafka_df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_json"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingested_at"),
        F.to_date(F.col("timestamp")).alias("ingest_date"),
    )


def start_bronze(spark: SparkSession, settings: Settings) -> StreamingQuery:
    """Start the query that appends bronze Parquet, partitioned by `ingest_date`."""
    return (
        to_bronze(read_kafka(spark, settings))
        .writeStream.queryName(QUERY_NAME)
        .format("parquet")
        .outputMode("append")
        .partitionBy("ingest_date")
        .option("path", str(settings.bronze_path))
        .option("checkpointLocation", str(settings.checkpoint_path(QUERY_NAME)))
        .trigger(processingTime=settings.trigger_interval)
        .start()
    )
