"""Silver: bronze Parquet -> typed, filtered, validated events (+ quarantine for bad rows).

Steps, in order:

1. Parse: `raw_json` is read with the explicit `RECENTCHANGE_SCHEMA`. Text that is not
   JSON, or whose fields have the wrong type, is caught instead of silently becoming nulls.
2. Filter: canary events (`meta.domain == "canary"`) are dropped. Wikimedia injects them
   to monitor the stream; they are not real edits, so they go nowhere (not even quarantine).
3. Validate: every rule in `_rules()` is checked, and the names of the ones that fail are
   collected in `validation_errors`. One row can fail several rules, and all are recorded.
4. Split, as two streaming queries over the same bronze input, each with its own checkpoint:
   - `silver`: rows with no errors, flattened into typed columns and deduplicated by
     `event_id` within the watermark (the SSE source is at-least-once, so a reconnect can
     replay events);
   - `quarantine`: rows with errors, kept with their raw JSON and reasons so they can be
     inspected and replayed later.

Both outputs are plain Parquet written by Spark's file sink, which is exactly-once, and
both read bronze through its `_spark_metadata` log, so they only see committed files.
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
# Clocks differ a little between servers; an event further ahead than this is suspicious.
MAX_CLOCK_SKEW = "10 minutes"


def read_bronze(spark: SparkSession, settings: Settings) -> DataFrame:
    """Streaming DataFrame over the bronze Parquet files, new files picked up as they land."""
    # Streaming file sources need the folder to exist; on a fresh start bronze may not have
    # written anything yet.
    settings.bronze_path.mkdir(parents=True, exist_ok=True)
    return spark.readStream.schema(BRONZE_SCHEMA).parquet(str(settings.bronze_path))


def parse_events(bronze_df: DataFrame) -> DataFrame:
    """Bronze rows -> one row per event: lineage columns plus the parsed `event` struct."""
    options = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": CORRUPT_RECORD_COLUMN}
    return bronze_df.select(
        "raw_json",
        F.from_json("raw_json", RECENTCHANGE_SCHEMA, options).alias("event"),
        # from_json can't tell "not JSON at all" from "JSON with a wrong field type";
        # try_parse_json can, because it only checks the syntax.
        F.try_parse_json("raw_json").isNotNull().alias("is_json"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        "kafka_timestamp",
        "ingested_at",
        "ingest_date",
    )


def drop_canary(parsed_df: DataFrame) -> DataFrame:
    """Drop Wikimedia's canary (monitoring) events.

    eqNullSafe keeps rows whose domain is null (e.g. malformed JSON), so they still
    reach validation and the quarantine; a plain `!=` would make the filter null and
    silently drop them.
    """
    return parsed_df.filter(~F.col("event.meta.domain").eqNullSafe(CANARY_DOMAIN))


def _rules() -> dict[str, Column]:
    """Validation rules: name -> condition that is true when the row BREAKS the rule."""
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
    """Add `validation_errors`: the names of every rule the row breaks (empty if none)."""
    rules = _rules()
    malformed = rules.pop("malformed_json")
    failures = [
        # A rule whose inputs are null (e.g. no length on a log event) counts as passed.
        F.when(F.coalesce(broken, F.lit(False)), F.lit(name))
        for name, broken in rules.items()
    ]
    errors = (
        # Text that isn't JSON fails every other rule too; report just the root cause.
        F.when(malformed, F.array(F.lit("malformed_json"))).otherwise(
            F.array_compact(F.array(*failures))
        )
    )
    return parsed_df.withColumn("validation_errors", errors)


def to_silver(validated_df: DataFrame) -> DataFrame:
    """Valid rows -> flat, typed silver columns."""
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
        # Bytes added (+) or removed (-); a new page counts its whole size. Null for events
        # that don't change content (log, categorize).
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
        # Partition column, kept LAST on purpose. A stream that reads silver back (gold) and
        # starts before any silver file exists can't tell it is a partition column yet; once
        # files arrive, Spark appends it after the data columns. If it sat anywhere else, every
        # column after it would shift by one position.
        F.to_date(event_time).alias("event_date"),
    )


def to_quarantine(validated_df: DataFrame) -> DataFrame:
    """Invalid rows -> raw JSON, the reasons it failed, and whatever could be parsed."""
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
        # Partition column (last, see to_silver): bronze's date, since a broken event may have
        # no usable event time.
        "ingest_date",
    )


def silver_schema(spark: SparkSession) -> StructType:
    """Schema of the silver Parquet, for stages that read it back as a stream.

    Derived by running the silver transforms on an empty bronze DataFrame, so it can never
    drift from what `to_silver` actually writes.
    """
    empty_bronze = spark.createDataFrame([], BRONZE_SCHEMA)
    return to_silver(validate(drop_canary(parse_events(empty_bronze)))).schema


def validated_events(spark: SparkSession, settings: Settings) -> DataFrame:
    """The shared front half of both queries: bronze -> parsed -> no canary -> validated."""
    return validate(drop_canary(parse_events(read_bronze(spark, settings))))


def start_silver(spark: SparkSession, settings: Settings) -> StreamingQuery:
    silver = (
        to_silver(validated_events(spark, settings))
        # Remember each event_id for as long as the watermark allows late events, and drop
        # repeats seen in that time. Events later than the watermark are dropped too.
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
