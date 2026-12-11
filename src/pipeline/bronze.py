"""Bronze: Kafka topic (raw JSON) -> Parquet.

This is the required format change: each Kafka record's value, the JSON text exactly
as Wikimedia sent it, is stored untouched in a Parquet column, next to the Kafka
metadata that says where it came from. No parsing or filtering happens here; that is
silver's job. Keeping the raw text means silver can always be rebuilt from bronze.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from pipeline.config import Settings

QUERY_NAME = "bronze"


def read_kafka(spark: SparkSession, settings: Settings) -> DataFrame:
    """Streaming DataFrame over the topic, with Kafka's fixed schema (key, value, offset...)."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", settings.kafka_topic)
        # First run only: read everything still in the topic. Afterwards the checkpoint
        # decides where to resume.
        .option("startingOffsets", "earliest")
        # If retention deleted offsets the checkpoint still points at, skip them instead of
        # stopping the stream.
        .option("failOnDataLoss", "false")
        .load()
    )


def to_bronze(kafka_df: DataFrame) -> DataFrame:
    """Kafka records -> bronze rows: raw JSON as text plus lineage columns."""
    return kafka_df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_json"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingested_at"),
        # Partition column: one folder per day keeps the Parquet files easy to browse. Kept last
        # so silver can read bronze back as a stream safely (see silver.to_silver).
        F.to_date(F.col("timestamp")).alias("ingest_date"),
    )


def start_bronze(spark: SparkSession, settings: Settings) -> StreamingQuery:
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
