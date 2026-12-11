"""Producer: Wikimedia EventStreams (SSE) -> Kafka topic on Redpanda.

Each event's JSON is forwarded untouched, keyed by its `wiki` field so every wiki stays
ordered within one partition. Invalid payloads are forwarded too: judging them is silver's job.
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
    """Event counters, reported in the logs."""

    received: int = 0
    delivered: int = 0
    failed: int = 0
    unparsable: int = 0

    def on_delivery(self, err: KafkaError | None, _msg: Message) -> None:
        """Kafka delivery callback: count the message as delivered or failed."""
        if err is None:
            self.delivered += 1
        else:
            self.failed += 1
            log.error("delivery failed: %s", err)


def build_producer(settings: Settings) -> Producer:
    """Kafka producer tuned for durability (acks=all, idempotent) and small batches."""
    return Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "client.id": "wikimedia-sse-producer",
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "zstd",
            "linger.ms": 100,
        }
    )


def message_key(data: str) -> bytes | None:
    """Return the event's `wiki` field as the Kafka key, or None if it has no usable one."""
    try:
        payload = json.loads(data)
    except json.JSONDecodeError:
        return None
    wiki = payload.get("wiki") if isinstance(payload, dict) else None
    return wiki.encode() if isinstance(wiki, str) and wiki else None


def produce(producer: Producer, topic: str, key: bytes | None, value: bytes, stats: Stats) -> None:
    """Queue one message, waiting for space whenever the local buffer is full."""
    while True:
        try:
            producer.produce(topic, value=value, key=key, on_delivery=stats.on_delivery)
            return
        except BufferError:
            producer.poll(1.0)


def run(settings: Settings, stop: threading.Event, max_events: int | None = None) -> Stats:
    """Forward SSE events to Kafka until `stop` is set or `max_events` is reached."""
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
            producer.poll(0)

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
    """Parse arguments, wire shutdown signals and run the producer."""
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
