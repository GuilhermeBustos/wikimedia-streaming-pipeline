"""Settings: defaults, environment overrides, paths and interval validation."""

from __future__ import annotations

from pathlib import Path

import pytest

from pipeline.config import (
    DEFAULT_KAFKA_BOOTSTRAP_SERVERS,
    DEFAULT_KAFKA_TOPIC,
    DEFAULT_WATERMARK_DELAY,
    load_settings,
)


def test_defaults_when_env_is_empty():
    s = load_settings({})
    assert s.kafka_bootstrap_servers == DEFAULT_KAFKA_BOOTSTRAP_SERVERS
    assert s.kafka_topic == DEFAULT_KAFKA_TOPIC
    assert s.watermark_delay == DEFAULT_WATERMARK_DELAY
    assert s.data_dir == Path("data")
    assert s.checkpoint_dir == Path("data/checkpoints")


def test_env_overrides_defaults():
    s = load_settings(
        {
            "KAFKA_BOOTSTRAP_SERVERS": "redpanda:9092",
            "KAFKA_TOPIC": "other",
            "DATA_DIR": "/tmp/out",
            "WINDOW_DURATION": "5 minutes",
        }
    )
    assert s.kafka_bootstrap_servers == "redpanda:9092"
    assert s.kafka_topic == "other"
    assert s.window_duration == "5 minutes"


def test_paths_derive_from_data_dir():
    s = load_settings({"DATA_DIR": "/tmp/out"})
    assert s.bronze_path == Path("/tmp/out/bronze")
    assert s.silver_path == Path("/tmp/out/silver")
    assert s.quarantine_path == Path("/tmp/out/quarantine")
    assert s.gold_path == Path("/tmp/out/gold")
    assert s.checkpoint_path("silver") == Path("/tmp/out/checkpoints/silver")


def test_checkpoint_dir_can_be_set_separately():
    s = load_settings({"DATA_DIR": "/tmp/out", "CHECKPOINT_DIR": "/tmp/ckpt"})
    assert s.checkpoint_path("bronze") == Path("/tmp/ckpt/bronze")


def test_blank_value_falls_back_to_default():
    assert load_settings({"KAFKA_TOPIC": "   "}).kafka_topic == DEFAULT_KAFKA_TOPIC


@pytest.mark.parametrize("value", ["30s", "1 week", "minutes", "-1 minute", "1.5 minutes"])
def test_invalid_interval_is_rejected(value):
    with pytest.raises(ValueError, match="WATERMARK_DELAY"):
        load_settings({"WATERMARK_DELAY": value})


def test_settings_are_immutable():
    s = load_settings({})
    with pytest.raises(AttributeError):
        s.kafka_topic = "x"
