"""Runtime settings for the producer and every pipeline stage.

Values come from environment variables (injected by Docker Compose from `.env`),
falling back to the defaults below. Nothing else in the project should hardcode a
host, topic, path or duration: import `load_settings()` instead.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

DEFAULT_KAFKA_BOOTSTRAP_SERVERS = "localhost:19092"
DEFAULT_KAFKA_TOPIC = "wikimedia.recentchange"
DEFAULT_SSE_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
DEFAULT_USER_AGENT = (
    "fiap-wikimedia-streaming-pipeline/0.1 "
    "(https://github.com/GuilhermeBustos/wikimedia-streaming-pipeline)"
)
DEFAULT_DATA_DIR = "data"
DEFAULT_WATERMARK_DELAY = "2 minutes"
DEFAULT_WINDOW_DURATION = "1 minute"
DEFAULT_SLIDE_DURATION = "30 seconds"
DEFAULT_TRIGGER_INTERVAL = "30 seconds"

# Spark interval strings such as "30 seconds", "1 minute", "2 hours".
_INTERVAL_RE = re.compile(r"^\d+ (second|minute|hour|day)s?$")


@dataclass(frozen=True, slots=True)
class Settings:
    kafka_bootstrap_servers: str
    kafka_topic: str
    sse_url: str
    user_agent: str
    data_dir: Path
    checkpoint_dir: Path
    watermark_delay: str
    window_duration: str
    slide_duration: str
    trigger_interval: str

    @property
    def bronze_path(self) -> Path:
        return self.data_dir / "bronze"

    @property
    def silver_path(self) -> Path:
        return self.data_dir / "silver"

    @property
    def quarantine_path(self) -> Path:
        return self.data_dir / "quarantine"

    @property
    def gold_path(self) -> Path:
        return self.data_dir / "gold"

    def checkpoint_path(self, stream_name: str) -> Path:
        """Checkpoint location for one streaming query (e.g. "bronze", "gold_edits_per_wiki")."""
        return self.checkpoint_dir / stream_name


def _get(env: Mapping[str, str], key: str, default: str) -> str:
    value = env.get(key, "").strip()
    return value or default


def _interval(env: Mapping[str, str], key: str, default: str) -> str:
    value = _get(env, key, default)
    if not _INTERVAL_RE.match(value):
        raise ValueError(
            f"{key}={value!r} is not a valid interval; expected e.g. '30 seconds' or '1 minute'"
        )
    return value


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    """Build `Settings` from `env` (defaults to `os.environ`)."""
    env = os.environ if env is None else env

    data_dir = Path(_get(env, "DATA_DIR", DEFAULT_DATA_DIR))
    checkpoint_dir = Path(_get(env, "CHECKPOINT_DIR", str(data_dir / "checkpoints")))

    return Settings(
        kafka_bootstrap_servers=_get(
            env, "KAFKA_BOOTSTRAP_SERVERS", DEFAULT_KAFKA_BOOTSTRAP_SERVERS
        ),
        kafka_topic=_get(env, "KAFKA_TOPIC", DEFAULT_KAFKA_TOPIC),
        sse_url=_get(env, "SSE_URL", DEFAULT_SSE_URL),
        user_agent=_get(env, "USER_AGENT", DEFAULT_USER_AGENT),
        data_dir=data_dir,
        checkpoint_dir=checkpoint_dir,
        watermark_delay=_interval(env, "WATERMARK_DELAY", DEFAULT_WATERMARK_DELAY),
        window_duration=_interval(env, "WINDOW_DURATION", DEFAULT_WINDOW_DURATION),
        slide_duration=_interval(env, "SLIDE_DURATION", DEFAULT_SLIDE_DURATION),
        trigger_interval=_interval(env, "TRIGGER_INTERVAL", DEFAULT_TRIGGER_INTERVAL),
    )
