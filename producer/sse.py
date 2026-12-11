"""Minimal Server-Sent Events (SSE) client with automatic reconnects.

Wikimedia EventStreams speaks plain SSE over HTTP:

    event: message
    id: [{"topic": "...", "partition": 0, "timestamp": 1797012232270}, ...]
    data: {"$schema": "/mediawiki/recentchange/1.0.0", ...}
    <blank line>

`parse_sse` turns those lines into `SseEvent`s. `stream_events` keeps one HTTP
connection open, and when it drops it reconnects with exponential backoff, sending
the last seen `id` back as `Last-Event-ID` so the server resumes where it stopped.
"""

from __future__ import annotations

import logging
import random
import threading
from collections.abc import Iterable, Iterator
from dataclasses import dataclass

import requests

log = logging.getLogger(__name__)

# HTTP and reconnect tuning (protocol details, not pipeline settings).
CONNECT_TIMEOUT_S = 10.0
# recentchange emits several events per second; a minute of silence means a dead connection.
READ_TIMEOUT_S = 60.0
MIN_BACKOFF_S = 1.0
MAX_BACKOFF_S = 60.0


@dataclass(frozen=True, slots=True)
class SseEvent:
    event: str
    data: str
    id: str | None


def parse_sse(lines: Iterable[str]) -> Iterator[SseEvent]:
    """Parse SSE lines (without line terminators) into events, per the WHATWG spec."""
    event_type = ""
    data: list[str] = []
    last_id: str | None = None

    for line in lines:
        if not line:
            # Blank line: dispatch the buffered event, if it carried any data.
            if data:
                yield SseEvent(event=event_type or "message", data="\n".join(data), id=last_id)
            event_type, data = "", []
            continue
        if line.startswith(":"):
            continue  # comment / keep-alive (Wikimedia sends ":ok")

        field, sep, value = line.partition(":")
        if sep and value.startswith(" "):
            value = value[1:]

        match field:
            case "event":
                event_type = value
            case "data":
                data.append(value)
            case "id":
                if "\0" not in value:
                    last_id = value
            case _:
                pass  # "retry" and unknown fields are ignored


def _decode_lines(resp: requests.Response) -> Iterator[str]:
    # Split on raw bytes: bytes.splitlines only breaks on \n / \r, whereas str.splitlines
    # would also break on Unicode separators (e.g. U+2028) that may appear inside JSON data.
    for raw in resp.iter_lines(chunk_size=None):
        yield raw.decode("utf-8", errors="replace")


def _retry_after(resp: requests.Response) -> float | None:
    value = resp.headers.get("Retry-After", "")
    return float(value) if value.isdigit() else None


def stream_events(
    url: str,
    user_agent: str,
    stop: threading.Event,
    session: requests.Session | None = None,
) -> Iterator[SseEvent]:
    """Yield events from `url` until `stop` is set, reconnecting on any failure."""
    session = session or requests.Session()
    last_event_id: str | None = None
    backoff = MIN_BACKOFF_S

    while not stop.is_set():
        headers = {"User-Agent": user_agent, "Accept": "text/event-stream"}
        if last_event_id:
            headers["Last-Event-ID"] = last_event_id
        wait: float | None = None

        try:
            with session.get(
                url,
                headers=headers,
                stream=True,
                timeout=(CONNECT_TIMEOUT_S, READ_TIMEOUT_S),
            ) as resp:
                if resp.status_code == 429 or resp.status_code >= 500:
                    wait = _retry_after(resp)
                    log.warning("server answered HTTP %s; will reconnect", resp.status_code)
                else:
                    resp.raise_for_status()
                    log.info(
                        "connected to %s (%s)",
                        url,
                        "resuming from last event" if last_event_id else "from now",
                    )
                    for event in parse_sse(_decode_lines(resp)):
                        if event.id:
                            last_event_id = event.id
                        backoff = MIN_BACKOFF_S
                        yield event
                        if stop.is_set():
                            return
                    log.warning("server closed the stream; will reconnect")
        except requests.RequestException as exc:
            log.warning("connection error: %s; will reconnect", exc)

        if stop.is_set():
            return
        # Full jitter, so several clients don't reconnect in lockstep.
        delay = wait if wait is not None else random.uniform(0, backoff)
        log.info("reconnecting in %.1fs", delay)
        stop.wait(delay)
        backoff = min(backoff * 2, MAX_BACKOFF_S)
