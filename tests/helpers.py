"""Builders for test data: valid Wikimedia `recentchange` events and their raw text."""

from __future__ import annotations

import copy
import datetime as dt
import json
import uuid
from typing import Any

UTC = dt.UTC
# A fixed, past instant: event_time_in_future can never fire by accident.
T0 = dt.datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC)

# Marks a field to delete in `make_event(**overrides)`.
MISSING = object()

_BASE_EVENT: dict[str, Any] = {
    "$schema": "/mediawiki/recentchange/1.0.0",
    "meta": {
        "uri": "https://en.wikipedia.org/wiki/Example",
        "request_id": "req-1",
        "domain": "en.wikipedia.org",
        "stream": "mediawiki.recentchange",
    },
    "id": 1,
    "type": "edit",
    "namespace": 0,
    "title": "Example",
    "comment": "copyedit",
    "user": "Alice",
    "bot": False,
    "minor": False,
    "patrolled": True,
    "length": {"old": 100, "new": 120},
    "revision": {"old": 10, "new": 11},
    "server_name": "en.wikipedia.org",
    "wiki": "enwiki",
}


def make_event(at: dt.datetime = T0, event_id: str | None = None, **overrides: Any) -> dict:
    """A valid `recentchange` edit at `at`; `overrides` replace fields (MISSING deletes one)."""
    event = copy.deepcopy(_BASE_EVENT)
    event["meta"]["id"] = event_id or str(uuid.uuid4())
    event["meta"]["dt"] = at.isoformat().replace("+00:00", "Z")
    event["timestamp"] = int(at.timestamp())
    for key, value in overrides.items():
        if value is MISSING:
            event.pop(key, None)
        else:
            event[key] = value
    return event


def to_raw(payload: dict | str | None) -> str | None:
    """Kafka value text: dicts are serialized, strings (e.g. broken JSON) and None kept as-is."""
    return json.dumps(payload) if isinstance(payload, dict) else payload
