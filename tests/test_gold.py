"""Gold aggregations, checked in batch mode (the watermark is a no-op on batch DataFrames).

Window size and slide come from settings: 1-minute windows sliding every 30 seconds.
Streaming behavior (watermark, append output, late data) is covered in test_streaming.py.
"""

from __future__ import annotations

import datetime as dt

import pytest

from helpers import MISSING, T0, make_event
from pipeline.config import load_settings
from pipeline.gold import bot_share, bytes_changed, edits_per_wiki
from pipeline.silver import drop_canary, parse_events, to_silver, validate

SETTINGS = load_settings({"WINDOW_DURATION": "1 minute", "SLIDE_DURATION": "30 seconds"})


def at(seconds: int) -> dt.datetime:
    return T0 + dt.timedelta(seconds=seconds)


def naive(t: dt.datetime) -> dt.datetime:
    return t.replace(tzinfo=None)


@pytest.fixture
def silver(bronze_df):
    def build(payloads):
        return to_silver(validate(drop_canary(parse_events(bronze_df(payloads)))))

    return build


def test_edits_per_wiki_counts_each_wiki_in_tumbling_windows(silver):
    events = [
        make_event(at(5), user="A"),
        make_event(at(20), user="B", bot=True),
        make_event(at(40), user="A", type="new", length={"new": 10}, revision={"new": 1}),
        make_event(at(30), wiki="dewiki"),
        make_event(at(65), user="C"),  # next window
    ]
    rows = edits_per_wiki(silver(events), SETTINGS).orderBy("window_start", "wiki").collect()

    assert [(naive(r.window_start) - naive(T0), r.wiki) for r in rows] == [
        (dt.timedelta(0), "dewiki"),
        (dt.timedelta(0), "enwiki"),
        (dt.timedelta(minutes=1), "enwiki"),
    ]
    en = rows[1]
    assert naive(en.window_end) - naive(en.window_start) == dt.timedelta(minutes=1)
    assert (en.events, en.edits, en.new_pages, en.bot_events, en.approx_users) == (3, 2, 1, 1, 2)


def test_bot_share_across_all_wikis(silver):
    events = [
        make_event(at(1), bot=True),
        make_event(at(2), bot=True, wiki="frwiki"),
        make_event(at(3), bot=True),
        make_event(at(4), bot=False),
    ]
    row = bot_share(silver(events), SETTINGS).first()
    assert (row.events, row.bot_events, row.human_events, row.bot_share) == (4, 3, 1, 0.75)


def test_bytes_changed_uses_sliding_windows(silver):
    events = [
        make_event(at(10), length={"old": 100, "new": 150}),  # +50, in windows 09:59:30 and 10:00
        make_event(at(40), length={"old": 100, "new": 70}),  # -30, in windows 10:00 and 10:00:30
        make_event(at(45), type="log", revision=MISSING, length=MISSING),  # no content: ignored
    ]
    rows = bytes_changed(silver(events), SETTINGS).orderBy("window_start").collect()

    got = [
        (
            naive(r.window_start) - naive(T0),
            r.content_changes,
            r.bytes_added,
            r.bytes_removed,
            r.net_bytes,
        )
        for r in rows
    ]
    assert got == [
        (dt.timedelta(seconds=-30), 1, 50, 0, 50),
        (dt.timedelta(0), 2, 50, 30, 20),
        (dt.timedelta(seconds=30), 1, 0, 30, -30),
    ]
