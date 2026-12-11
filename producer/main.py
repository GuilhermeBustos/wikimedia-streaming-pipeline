"""Producer: Wikimedia EventStreams (SSE) -> Kafka topic on Redpanda.

Each SSE `message` event is forwarded as-is: the Kafka value is the raw JSON text,
untouched, so bronze stores exactly what Wikimedia sent. The key is the `wiki` field
(e.g. "enwiki"), which keeps each wiki's events ordered within one partition.
Events whose payload is not valid JSON are still forwarded (with no key), because
judging them is the job of the silver layer, not the producer.

Run: `python -m producer` (inside the container) or `uv run python -m producer` on the host.
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import threading
import time
from dataclasses import dataclass

from confluent_kafka import KafkaError, Message, Producer

from pipeline.config import Settings, load_settings
from producer.sse import stream_events

log = logging.getLogger("producer")

STATS_INTERVAL_S = 30.0
FLUSH_TIMEOUT_S = 15.0


@dataclass
class Stats:
    received: int = 0
    delivered: int = 0
    failed: int = 0
    unparsable: int = 0

    def on_delivery(self, err: KafkaError | None, _msg: Message) -> None:
        if err is None:
            self.delivered += 1
        else:
            self.failed += 1
            log.error("delivery failed: %s", err)


def build_producer(settings: Settings) -> Producer:
    return Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "client.id": "wikimedia-sse-producer",
            # Durable, no duplicates on retry, small batches for throughput.
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "zstd",
            "linger.ms": 100,
        }
    )


def message_key(data: str) -> bytes | None:
    """Kafka key for an event: its `wiki` field, or None if the payload isn't usable JSON."""
    try:
        payload = json.loads(data)
    except json.JSONDecodeError:
        return None
    wiki = payload.get("wiki") if isinstance(payload, dict) else None
    return wiki.encode() if isinstance(wiki, str) and wiki else None


def produce(producer: Producer, topic: str, key: bytes | None, value: bytes, stats: Stats) -> None:
    while True:
        try:
            producer.produce(topic, value=value, key=key, on_delivery=stats.on_delivery)
            return
        except BufferError:
            # Local queue full (broker slow or down): let it drain, then retry.
            producer.poll(1.0)


def run(settings: Settings, stop: threading.Event, max_events: int | None = None) -> Stats:
    producer = build_producer(settings)
    stats = Stats()
    last_report, received_at_report = time.monotonic(), 0
    log.info(
        "producing %s -> %s @ %s",
        settings.sse_url,
        settings.kafka_topic,
        settings.kafka_bootstrap_servers,
    )

    try:
        for event in stream_events(settings.sse_url, settings.user_agent, stop):
            if event.event != "message":
                continue
            key = message_key(event.data)
            if key is None:
                stats.unparsable += 1
            produce(producer, settings.kafka_topic, key, event.data.encode("utf-8"), stats)
            stats.received += 1
            producer.poll(0)  # serve delivery callbacks

            now = time.monotonic()
            if now - last_report >= STATS_INTERVAL_S:
                rate = (stats.received - received_at_report) / (now - last_report)
                log.info(
                    "received=%d delivered=%d failed=%d no_key=%d (%.1f ev/s)",
                    stats.received,
                    stats.delivered,
                    stats.failed,
                    stats.unparsable,
                    rate,
                )
                last_report, received_at_report = now, stats.received
            if max_events is not None and stats.received >= max_events:
                break
    finally:
        pending = producer.flush(FLUSH_TIMEOUT_S)
        log.info(
            "stopped: received=%d delivered=%d failed=%d no_key=%d pending=%d",
            stats.received,
            stats.delivered,
            stats.failed,
            stats.unparsable,
            pending,
        )
    return stats


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Wikimedia SSE -> Kafka producer")
    parser.add_argument(
        "--max-events",
        type=int,
        default=None,
        help="stop after this many events (default: run until stopped)",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    stop = threading.Event()

    def _handle_signal(signum: int, _frame: object) -> None:
        log.info("received %s, shutting down", signal.Signals(signum).name)
        stop.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    run(load_settings(), stop, max_events=args.max_events)
