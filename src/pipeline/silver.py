"""Silver: bronze Parquet -> typed, filtered and validated events.

Events are parsed with an explicit schema, canary events are dropped and every rule in `_rules`
is checked. Valid rows go to `silver`, deduplicated; invalid rows go to `quarantine` with the
reasons they failed.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import StructType

from pipeline.config import Settings
from pipeline.schemas import BRONZE_SCHEMA, CORRUPT_RECORD_COLUMN, RECENTCHANGE_SCHEMA

SILVER_QUERY_NAME = "silver"
QUARANTINE_QUERY_NAME = "quarantine"

CANARY_DOMAIN = "canary"
SCHEMA_PREFIX = "/mediawiki/recentchange/1."
VALID_TYPES = ("edit", "new", "log", "categorize", "external")
MAX_CLOCK_SKEW = "10 minutes"


def read_bronze(spark: SparkSession, settings: Settings) -> DataFrame:
    """Read the bronze Parquet as a stream, creating its folder if it doesn't exist yet."""
    settings.bronze_path.mkdir(parents=True, exist_ok=True)
    return spark.readStream.schema(BRONZE_SCHEMA).parquet(str(settings.bronze_path))


def parse_events(bronze_df: DataFrame) -> DataFrame:
    """Parse `raw_json` into an `event` struct, keeping the lineage columns.

    `is_json` tells text that isn't JSON apart from JSON with a wrong field type.
    """
    options = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": CORRUPT_RECORD_COLUMN}
    return bronze_df.select(
        "raw_json",
        F.from_json("raw_json", RECENTCHANGE_SCHEMA, options).alias("event"),
        F.try_parse_json("raw_json").isNotNull().alias("is_json"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        "kafka_timestamp",
        "ingested_at",
        "ingest_date",
    )


def drop_canary(parsed_df: DataFrame) -> DataFrame:
    """Drop Wikimedia's canary (monitoring) events.

    The comparison is null-safe so rows without a domain still reach validation.
    """
    return parsed_df.filter(~F.col("event.meta.domain").eqNullSafe(CANARY_DOMAIN))


def _rules() -> dict[str, Column]:
    """Validation rules: name -> condition that is true when the row breaks the rule."""
    e = F.col("event")
    event_time = F.timestamp_seconds(e["timestamp"])
    needs_revision = e["type"].isin("edit", "new")
    return {
        "malformed_json": F.col("raw_json").isNull() | ~F.col("is_json"),
        "schema_mismatch": F.col("is_json") & e[CORRUPT_RECORD_COLUMN].isNotNull(),
        "unexpected_schema": ~F.coalesce(e["$schema"].startswith(SCHEMA_PREFIX), F.lit(False)),
        "missing_event_id": e["meta"]["id"].isNull(),
        "missing_event_time": e["timestamp"].isNull(),
        "missing_wiki": e["wiki"].isNull() | (F.trim(e["wiki"]) == ""),
        "missing_title": e["title"].isNull(),
        "missing_bot_flag": e["bot"].isNull(),
        "invalid_type": ~F.coalesce(e["type"].isin(*VALID_TYPES), F.lit(False)),
        "invalid_namespace": e["namespace"].isNull() | (e["namespace"] < -2),
        "event_time_in_future": (
            event_time > F.current_timestamp() + F.expr(f"INTERVAL {MAX_CLOCK_SKEW}")
        ),
        "missing_revision": needs_revision
        & (e["revision"]["new"].isNull() | e["length"]["new"].isNull()),
        "negative_length": (e["length"]["new"] < 0) | (e["length"]["old"] < 0),
    }


def validate(parsed_df: DataFrame) -> DataFrame:
    """Add `validation_errors`: the names of every rule the row breaks (empty if none).

    Text that isn't JSON reports only `malformed_json`, since it would fail every other rule too.
    """
    rules = _rules()
    malformed = rules.pop("malformed_json")
    failures = [
        F.when(F.coalesce(broken, F.lit(False)), F.lit(name)) for name, broken in rules.items()
    ]
    errors = F.when(malformed, F.array(F.lit("malformed_json"))).otherwise(
        F.array_compact(F.array(*failures))
    )
    return parsed_df.withColumn("validation_errors", errors)


def to_silver(validated_df: DataFrame) -> DataFrame:
    """Valid rows -> flat, typed columns.

    `bytes_delta` is null for events that don't change content. `event_date` must stay last: Spark
    moves partition columns to the end when gold reads silver back as a stream.
    """
    e = F.col("event")
    event_time = F.timestamp_seconds(e["timestamp"])
    return validated_df.filter(F.size("validation_errors") == 0).select(
        e["meta"]["id"].alias("event_id"),
        event_time.alias("event_time"),
        F.to_timestamp(e["meta"]["dt"]).alias("emitted_at"),
        e["id"].alias("rc_id"),
        e["wiki"].alias("wiki"),
        e["meta"]["domain"].alias("domain"),
        e["type"].alias("type"),
        e["namespace"].alias("namespace"),
        e["title"].alias("title"),
        e["user"].alias("user"),
        e["bot"].alias("is_bot"),
        e["minor"].alias("is_minor"),
        e["patrolled"].alias("is_patrolled"),
        e["comment"].alias("comment"),
        e["length"]["old"].alias("length_old"),
        e["length"]["new"].alias("length_new"),
        (e["length"]["new"] - F.coalesce(e["length"]["old"], F.lit(0))).alias("bytes_delta"),
        e["revision"]["old"].alias("revision_old"),
        e["revision"]["new"].alias("revision_new"),
        e["log_type"].alias("log_type"),
        e["log_action"].alias("log_action"),
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "ingested_at",
        F.current_timestamp().alias("processed_at"),
        F.to_date(event_time).alias("event_date"),
    )


def to_quarantine(validated_df: DataFrame) -> DataFrame:
    """Invalid rows -> the raw JSON, the reasons it failed and whatever could be parsed."""
    e = F.col("event")
    return validated_df.filter(F.size("validation_errors") > 0).select(
        "validation_errors",
        "raw_json",
        e["meta"]["id"].alias("event_id"),
        e["wiki"].alias("wiki"),
        e["type"].alias("type"),
        F.timestamp_seconds(e["timestamp"]).alias("event_time"),
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "ingested_at",
        F.current_timestamp().alias("quarantined_at"),
        "ingest_date",
    )


def silver_schema(spark: SparkSession) -> StructType:
    """Schema of the silver Parquet, derived from the transforms so the two never drift."""
    empty_bronze = spark.createDataFrame([], BRONZE_SCHEMA)
    return to_silver(validate(drop_canary(parse_events(empty_bronze)))).schema


def validated_events(spark: SparkSession, settings: Settings) -> DataFrame:
    """Steps shared by both queries: read bronze, parse, drop canary and validate."""
    return validate(drop_canary(parse_events(read_bronze(spark, settings))))


def start_silver(spark: SparkSession, settings: Settings) -> StreamingQuery:
    """Start the query that appends valid events, partitioned by `event_date`.

    Repeated `event_id`s are dropped within the watermark, since the source can replay events.
    """
    silver = (
        to_silver(validated_events(spark, settings))
        .withWatermark("event_time", settings.watermark_delay)
        .dropDuplicatesWithinWatermark(["event_id"])
    )
    return (
        silver.writeStream.queryName(SILVER_QUERY_NAME)
        .format("parquet")
        .outputMode("append")
        .partitionBy("event_date")
        .option("path", str(settings.silver_path))
        .option("checkpointLocation", str(settings.checkpoint_path(SILVER_QUERY_NAME)))
        .trigger(processingTime=settings.trigger_interval)
        .start()
    )


def start_quarantine(spark: SparkSession, settings: Settings) -> StreamingQuery:
    """Start the query that appends invalid events, partitioned by `ingest_date`."""
    return (
        to_quarantine(validated_events(spark, settings))
        .writeStream.queryName(QUARANTINE_QUERY_NAME)
        .format("parquet")
        .outputMode("append")
        .partitionBy("ingest_date")
        .option("path", str(settings.quarantine_path))
        .option("checkpointLocation", str(settings.checkpoint_path(QUARANTINE_QUERY_NAME)))
        .trigger(processingTime=settings.trigger_interval)
        .start()
    )
