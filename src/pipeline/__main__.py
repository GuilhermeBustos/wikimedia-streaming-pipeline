"""Run the streaming stages: `python -m pipeline [--stages bronze silver gold]`.

Each stage starts one or more streaming queries, all in one Spark session. The process
runs until it gets SIGTERM/SIGINT (e.g. `docker compose stop`), then stops each query
cleanly so its checkpoint is consistent, or until one query fails (it then exits with an
error and Compose restarts it; the checkpoints make the restart resume where it stopped).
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
    # Quarantine is silver's reject output; running one without the other would lose rows.
    "silver": [start_silver, start_quarantine],
    "gold": [partial(start_aggregation, name=name) for name in AGGREGATIONS],
}

# How often the main loop wakes up to check for a stop signal.
POLL_INTERVAL_S = 5


def main(argv: list[str] | None = None) -> None:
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

        # Returns True once any query has ended; raises if that query failed.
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
