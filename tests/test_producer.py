from __future__ import annotations

import json
import threading

import pytest
import requests

import producer.sse as sse
from producer.main import message_key
from producer.sse import SseEvent, parse_sse, stream_events

# --- message_key ---------------------------------------------------------------------


def test_key_is_the_wiki_field():
    assert message_key(json.dumps({"wiki": "enwiki"})) == b"enwiki"


@pytest.mark.parametrize(
    "data",
    ["not json", "[1, 2]", json.dumps({"wiki": ""}), json.dumps({"wiki": 7}), json.dumps({})],
)
def test_no_key_for_unusable_payloads(data):
    assert message_key(data) is None


# --- parse_sse -----------------------------------------------------------------------


def test_parses_a_message_event():
    lines = ["event: message", 'id: [{"offset": 1}]', 'data: {"a": 1}', ""]
    assert list(parse_sse(lines)) == [
        SseEvent(event="message", data='{"a": 1}', id='[{"offset": 1}]')
    ]


def test_multiline_data_is_joined_with_newlines():
    events = list(parse_sse(["data: line1", "data: line2", ""]))
    assert events == [SseEvent(event="message", data="line1\nline2", id=None)]


def test_comments_and_empty_events_are_skipped():
    lines = [":ok", "", "event: message", "", "data: x", ""]
    assert [e.data for e in parse_sse(lines)] == ["x"]


def test_event_type_resets_but_last_id_persists():
    lines = ["event: custom", "id: 7", "data: a", "", "data: b", ""]
    assert list(parse_sse(lines)) == [
        SseEvent(event="custom", data="a", id="7"),
        SseEvent(event="message", data="b", id="7"),
    ]


def test_only_one_leading_space_is_stripped():
    assert next(parse_sse(["data:  two spaces", ""])).data == " two spaces"


def test_incomplete_trailing_event_is_not_dispatched():
    assert list(parse_sse(["data: never finished"])) == []


# --- stream_events (reconnects) ------------------------------------------------------


class FakeResponse:
    def __init__(self, status: int = 200, lines: list[str] | None = None) -> None:
        self.status_code = status
        self.headers: dict[str, str] = {}
        self._lines = lines or []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(str(self.status_code))

    def iter_lines(self, chunk_size=None):
        yield from (line.encode() for line in self._lines)


class FakeSession:
    """Plays back a list of responses (or exceptions), recording each request's headers."""

    def __init__(self, responses: list[FakeResponse | Exception]) -> None:
        self.responses = responses
        self.headers_seen: list[dict[str, str]] = []

    def get(self, url, headers, stream, timeout):
        self.headers_seen.append(dict(headers))
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def test_reconnects_and_resumes_from_last_event_id(monkeypatch):
    monkeypatch.setattr(sse.random, "uniform", lambda a, b: 0.0)  # no backoff sleep
    session = FakeSession(
        [
            FakeResponse(lines=["id: first", "data: 1", ""]),  # stream then closes
            requests.ConnectionError("boom"),
            FakeResponse(status=503),
            FakeResponse(lines=["id: second", "data: 2", ""]),
        ]
    )
    stop = threading.Event()
    received = []
    for event in stream_events("http://x", "test-agent", stop, session=session):
        received.append(event.data)
        if len(received) == 2:
            stop.set()

    assert received == ["1", "2"]
    assert all(h["User-Agent"] == "test-agent" for h in session.headers_seen)
    assert "Last-Event-ID" not in session.headers_seen[0]
    assert [h.get("Last-Event-ID") for h in session.headers_seen[1:]] == ["first"] * 3
