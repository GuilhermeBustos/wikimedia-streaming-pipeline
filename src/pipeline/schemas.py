"""Explicit Spark schemas: the bronze table and the Wikimedia `recentchange` event.

Streaming sources can't infer a schema the way batch reads do, and inferring one from
whatever happened to arrive first would let a single odd event change the table. So
every stage reads with a fixed schema declared here.

Reference for the event: https://schema.wikimedia.org/#!/primary/jsonschema/mediawiki/recentchange
"""

from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    DateType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Name of the column from_json fills with the raw text when a record doesn't fit the schema.
CORRUPT_RECORD_COLUMN = "_corrupt_record"

# Bronze Parquet, as written by `pipeline.bronze.to_bronze` (silver reads it back as a stream).
BRONZE_SCHEMA = StructType(
    [
        StructField("kafka_key", StringType()),
        StructField("raw_json", StringType()),
        StructField("topic", StringType()),
        StructField("partition", IntegerType()),
        StructField("offset", LongType()),
        StructField("kafka_timestamp", TimestampType()),
        StructField("ingested_at", TimestampType()),
        StructField("ingest_date", DateType()),
    ]
)

_META = StructType(
    [
        StructField("id", StringType()),  # unique event id (UUID)
        StructField("dt", StringType()),  # ISO-8601 time the event was emitted
        StructField("domain", StringType()),  # e.g. "en.wikipedia.org"; "canary" for test events
        StructField("stream", StringType()),
        StructField("uri", StringType()),
        StructField("request_id", StringType()),
    ]
)

_OLD_NEW = StructType(
    [
        StructField("old", LongType()),
        StructField("new", LongType()),
    ]
)

# Only the fields the pipeline uses. Unknown fields (e.g. `log_params`, whose shape varies
# by log type) are ignored by from_json, which is what we want.
RECENTCHANGE_SCHEMA = StructType(
    [
        StructField("$schema", StringType()),
        StructField("meta", _META),
        StructField("id", LongType()),  # recentchange id; absent on some event types
        StructField("type", StringType()),  # edit | new | log | categorize | external
        StructField("namespace", IntegerType()),
        StructField("title", StringType()),
        StructField("comment", StringType()),
        StructField("timestamp", LongType()),  # Unix seconds when the change happened
        StructField("user", StringType()),
        StructField("bot", BooleanType()),
        StructField("minor", BooleanType()),
        StructField("patrolled", BooleanType()),
        StructField("length", _OLD_NEW),  # page size in bytes before/after (edit, new)
        StructField("revision", _OLD_NEW),  # revision ids before/after (edit, new)
        StructField("server_name", StringType()),
        StructField("wiki", StringType()),  # e.g. "enwiki", "commonswiki"
        StructField("log_id", LongType()),
        StructField("log_type", StringType()),
        StructField("log_action", StringType()),
        StructField(CORRUPT_RECORD_COLUMN, StringType()),
    ]
)
