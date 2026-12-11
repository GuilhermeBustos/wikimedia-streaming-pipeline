"""Explicit Spark schemas for the bronze table and the Wikimedia `recentchange` event.

`RECENTCHANGE_SCHEMA` lists only the fields the pipeline uses; `from_json` ignores the rest and
puts text that doesn't fit the schema in `CORRUPT_RECORD_COLUMN`.
Event reference: https://schema.wikimedia.org/#!/primary/jsonschema/mediawiki/recentchange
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

CORRUPT_RECORD_COLUMN = "_corrupt_record"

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
        StructField("id", StringType()),
        StructField("dt", StringType()),
        StructField("domain", StringType()),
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

RECENTCHANGE_SCHEMA = StructType(
    [
        StructField("$schema", StringType()),
        StructField("meta", _META),
        StructField("id", LongType()),
        StructField("type", StringType()),
        StructField("namespace", IntegerType()),
        StructField("title", StringType()),
        StructField("comment", StringType()),
        StructField("timestamp", LongType()),
        StructField("user", StringType()),
        StructField("bot", BooleanType()),
        StructField("minor", BooleanType()),
        StructField("patrolled", BooleanType()),
        StructField("length", _OLD_NEW),
        StructField("revision", _OLD_NEW),
        StructField("server_name", StringType()),
        StructField("wiki", StringType()),
        StructField("log_id", LongType()),
        StructField("log_type", StringType()),
        StructField("log_action", StringType()),
        StructField(CORRUPT_RECORD_COLUMN, StringType()),
    ]
)
