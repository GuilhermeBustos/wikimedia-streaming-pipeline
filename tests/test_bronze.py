"""Bronze transform: raw JSON, lineage columns and the declared schema."""

from __future__ import annotations

import datetime as dt

from pipeline.bronze import to_bronze
from pipeline.schemas import BRONZE_SCHEMA

KAFKA_COLUMNS = (
    "key binary, value binary, topic string, partition int, offset long, "
    "timestamp timestamp, timestampType int"
)


def test_to_bronze_keeps_raw_json_and_lineage(spark):
    ts = dt.datetime(2026, 1, 1, 10, 0, 0)
    kafka_df = spark.createDataFrame(
        [(b"enwiki", b'{"a": 1}', "wikimedia.recentchange", 2, 42, ts, 0)], KAFKA_COLUMNS
    )
    row = to_bronze(kafka_df).first()

    assert row.kafka_key == "enwiki"
    assert row.raw_json == '{"a": 1}'
    assert (row.topic, row.partition, row.offset) == ("wikimedia.recentchange", 2, 42)
    assert row.kafka_timestamp == ts
    assert row.ingest_date == ts.date()
    assert row.ingested_at is not None


def test_to_bronze_matches_the_declared_bronze_schema(spark):
    """Silver reads bronze back with BRONZE_SCHEMA, so the two must agree."""
    kafka_df = spark.createDataFrame([], KAFKA_COLUMNS)
    actual = [(f.name, f.dataType) for f in to_bronze(kafka_df).schema]
    assert actual == [(f.name, f.dataType) for f in BRONZE_SCHEMA]
