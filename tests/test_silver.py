from __future__ import annotations

import datetime as dt

import pytest

from helpers import MISSING, T0, make_event
from pipeline.silver import (
    drop_canary,
    parse_events,
    silver_schema,
    to_quarantine,
    to_silver,
    validate,
)


@pytest.fixture
def validated(bronze_df):
    """payloads -> validated DataFrame (parse, drop canary, validate)."""

    def run(payloads):
        return validate(drop_canary(parse_events(bronze_df(payloads))))

    return run


def errors_of(validated_df) -> list[list[str]]:
    rows = validated_df.orderBy("kafka_offset").collect()
    return [list(r.validation_errors) for r in rows]


def test_valid_edit_passes_every_rule(validated):
    assert errors_of(validated([make_event()])) == [[]]


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ("{not json", ["malformed_json"]),
        (None, ["malformed_json"]),
        (make_event(namespace="zero"), ["schema_mismatch", "invalid_namespace"]),
        (make_event(**{"$schema": "/other/schema/1.0.0"}), ["unexpected_schema"]),
        (make_event(**{"$schema": MISSING}), ["unexpected_schema"]),
        (make_event(meta={"domain": "en.wikipedia.org"}), ["missing_event_id"]),
        (make_event(timestamp=MISSING), ["missing_event_time"]),
        (make_event(wiki=MISSING), ["missing_wiki"]),
        (make_event(wiki="  "), ["missing_wiki"]),
        (make_event(title=MISSING), ["missing_title"]),
        (make_event(bot=MISSING), ["missing_bot_flag"]),
        (make_event(type="weird"), ["invalid_type"]),
        (make_event(namespace=-3), ["invalid_namespace"]),
        (make_event(at=dt.datetime.now(dt.UTC) + dt.timedelta(hours=1)), ["event_time_in_future"]),
        (make_event(revision=MISSING), ["missing_revision"]),
        (make_event(length={"old": 5, "new": -1}), ["negative_length"]),
        # Several broken rules are all reported, in rule order.
        (
            make_event(wiki=MISSING, title=MISSING, type="weird"),
            ["missing_wiki", "missing_title", "invalid_type"],
        ),  # noqa: E501
    ],
)
def test_each_rule_reports_its_own_reason(validated, payload, expected):
    assert errors_of(validated([payload])) == [expected]


def test_log_event_needs_no_revision_or_length(validated):
    log = make_event(type="log", revision=MISSING, length=MISSING, log_type="block")
    assert errors_of(validated([log])) == [[]]


def test_canary_events_are_dropped_but_broken_json_is_kept(validated):
    canary = make_event(meta={"id": "c-1", "domain": "canary"})
    out = validated([make_event(), canary, "{broken"])
    assert errors_of(out) == [[], ["malformed_json"]]


def test_to_silver_flattens_and_types_columns(validated):
    event = make_event(at=T0, event_id="e-1", user="Bob", bot=True)
    row = to_silver(validated([event])).first()

    assert row.event_id == "e-1"
    assert row.event_time == T0.replace(tzinfo=None)
    assert row.event_date == T0.date()
    assert (row.wiki, row.type, row.title, row.user) == ("enwiki", "edit", "Example", "Bob")
    assert row.is_bot is True
    assert (row.length_old, row.length_new, row.bytes_delta) == (100, 120, 20)
    assert (row.revision_old, row.revision_new) == (10, 11)
    assert row.processed_at is not None


@pytest.mark.parametrize(
    ("overrides", "delta"),
    [
        ({"length": {"old": 500, "new": 380}}, -120),  # content removed
        ({"type": "new", "length": {"new": 64}, "revision": {"new": 1}}, 64),  # whole new page
        ({"type": "categorize", "length": MISSING, "revision": MISSING}, None),  # no content
    ],
)
def test_bytes_delta(validated, overrides, delta):
    assert to_silver(validated([make_event(**overrides)])).first().bytes_delta == delta


def test_valid_and_invalid_rows_are_split(validated):
    out = validated([make_event(event_id="ok"), make_event(wiki=MISSING), "{broken"])

    silver = to_silver(out).collect()
    quarantine = to_quarantine(out).orderBy("kafka_offset").collect()

    assert [r.event_id for r in silver] == ["ok"]
    assert [list(r.validation_errors) for r in quarantine] == [["missing_wiki"], ["malformed_json"]]
    assert quarantine[1].raw_json == "{broken"  # raw text kept for inspection / replay
    assert quarantine[1].event_id is None
    assert all(r.quarantined_at is not None and r.ingest_date is not None for r in quarantine)


def test_silver_schema_matches_to_silver_output(spark, validated):
    actual = to_silver(validated([make_event()])).schema
    assert [(f.name, f.dataType) for f in silver_schema(spark)] == [
        (f.name, f.dataType) for f in actual
    ]
