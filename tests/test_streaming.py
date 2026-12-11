"""End to end, as real streaming queries: bronze files -> silver + quarantine -> gold.

Uses the same `start_*` functions the pipeline runs, pointed at a temporary data folder.
Bronze is fed by writing Parquet files into its folder, in rounds, and after each round
every query processes what is available. With 1-minute windows and a 1-minute watermark:

- round 1 (events at 10:00:10-10:00:20, a duplicate, broken JSON): silver dedups,
  quarantine gets the broken row, gold writes nothing (the 10:00 window is still open);
- round 2 (event at 10:05:00): the watermark moves to 10:04:00, past the window's end;
- round 3 (event at 10:05:10): the next gold batch writes the closed 10:00 window, once;
- round 4 (an event at 10:00:30, now too late): dropped, the window is not rewritten.
"""

from __future__ import annotations

import datetime as dt

import pytest

from helpers import T0, make_event
from pipeline.config import load_settings
from pipeline.gold import start_aggregation
from pipeline.silver import start_quarantine, start_silver


def at(seconds: int) -> dt.datetime:
    return T0 + dt.timedelta(seconds=seconds)


@pytest.fixture
def settings(tmp_path):
    return load_settings(
        {
            "DATA_DIR": str(tmp_path),
            "TRIGGER_INTERVAL": "1 second",
            "WATERMARK_DELAY": "1 minute",
            "WINDOW_DURATION": "1 minute",
            "SLIDE_DURATION": "30 seconds",
        }
    )


@pytest.fixture
def pipeline(spark, settings):
    queries = [
        start_silver(spark, settings),
        start_quarantine(spark, settings),
        start_aggregation(spark, settings, name="bot_share"),
    ]
    yield queries
    for q in queries:
        q.stop()


def test_silver_quarantine_and_gold_windows(spark, settings, bronze_df, pipeline):
    offset = 0

    def feed(payloads):
        nonlocal offset
        df = bronze_df(payloads, start_offset=offset)
        df.write.mode("append").partitionBy("ingest_date").parquet(str(settings.bronze_path))
        offset += len(payloads)
        # Upstream queries first; a few passes let each stage see the previous one's output.
        for _ in range(3):
            for q in pipeline:
                q.processAllAvailable()

    def read(path):
        return spark.read.parquet(str(path)) if (path / "_spark_metadata").exists() else None

    def silver_ids():
        return sorted(r.event_id for r in read(settings.silver_path).collect())

    def gold_rows():
        df = read(settings.gold_path / "bot_share")
        return [] if df is None else df.orderBy("window_start").collect()

    # Round 1: two good events, one duplicate (same event_id), one broken payload.
    first = make_event(at(10), event_id="a", bot=True)
    feed([first, make_event(at(20), event_id="b"), first, "{broken"])

    assert silver_ids() == ["a", "b"]
    assert [list(r.validation_errors) for r in read(settings.quarantine_path).collect()] == [
        ["malformed_json"]
    ]
    assert gold_rows() == []  # window 10:00-10:01 still open

    # Rounds 2 and 3: later events push the watermark past 10:01, closing that window.
    feed([make_event(at(300), event_id="c")])
    feed([make_event(at(310), event_id="d")])

    rows = gold_rows()
    assert len(rows) == 1
    w = rows[0]
    assert w.window_start == T0.replace(tzinfo=None)
    assert (w.events, w.bot_events, w.human_events, w.bot_share) == (2, 1, 1, 0.5)

    # Round 4: an event for the closed window arrives too late and is dropped.
    feed([make_event(at(30), event_id="late")])

    assert "late" not in silver_ids()
    # The closed window was written once and never updated.
    assert [r.events for r in gold_rows() if r.window_start == w.window_start] == [2]
