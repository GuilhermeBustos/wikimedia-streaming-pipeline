"""Run the streaming stages: `python -m pipeline [--stages bronze silver gold]`.

All queries share one Spark session and run until SIGTERM/SIGINT or until one of them fails.
Checkpoints let a restart resume where it stopped.
"""

from __future__ import annotations

import argparse
import logging
import signal
import threading
from collections.abc import Callable
from functools import partial

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQuery

from pipeline.bronze import start_bronze
from pipeline.config import Settings, load_settings
from pipeline.gold import AGGREGATIONS, start_aggregation
from pipeline.silver import start_quarantine, start_silver
from pipeline.spark import build_spark

log = logging.getLogger("pipeline")

Starter = Callable[[SparkSession, Settings], StreamingQuery]

STAGES: dict[str, list[Starter]] = {
    "bronze": [start_bronze],
    "silver": [start_silver, start_quarantine],
    "gold": [partial(start_aggregation, name=name) for name in AGGREGATIONS],
}

POLL_INTERVAL_S = 5


def main(argv: list[str] | None = None) -> None:
    """Start the selected stages and keep them running until a stop signal or a failure."""
    parser = argparse.ArgumentParser(description="Wikimedia streaming pipeline")
    parser.add_argument(
        "--stages",
        nargs="+",
        choices=list(STAGES),
        default=list(STAGES),
        help="stages to run (default: all)",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    stop = threading.Event()

    def _handle_signal(signum: int, _frame: object) -> None:
        log.info("received %s, stopping queries", signal.Signals(signum).name)
        stop.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    settings = load_settings()
    spark = build_spark()
    try:
        for stage in args.stages:
            for start in STAGES[stage]:
                query = start(spark, settings)
                log.info("started query %r (id=%s)", query.name, query.id)

        while not stop.is_set():
            if spark.streams.awaitAnyTermination(POLL_INTERVAL_S):
                log.warning("a query ended on its own; shutting down")
                break
    finally:
        for query in spark.streams.active:
            log.info("stopping query %r", query.name)
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
