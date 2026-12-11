"""Shared fixtures.

Spark tests need Java, so they run in the test container (`docker compose run --rm tests`),
never on the host. The pure-Python tests (config, SSE, producer) don't touch Spark.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterator
from typing import Any

import pytest

from helpers import to_raw


@pytest.fixture(scope="session")
def spark() -> Iterator[Any]:
    from pipeline.spark import build_spark

    session = build_spark("tests")
    yield session
    session.stop()


@pytest.fixture
def bronze_df(spark):
    """Build a bronze DataFrame from payloads; row i gets Kafka offset `start_offset + i`."""
    from pipeline.schemas import BRONZE_SCHEMA

    def build(payloads: list[dict | str | None], start_offset: int = 0):
        now = dt.datetime.now(dt.UTC)
        rows = [
            (None, to_raw(p), "wikimedia.recentchange", 0, start_offset + i, now, now, now.date())
            for i, p in enumerate(payloads)
        ]
        return spark.createDataFrame(rows, BRONZE_SCHEMA)

    return build
