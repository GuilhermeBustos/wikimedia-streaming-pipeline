"""Gold: silver events -> event-time window aggregations, with a watermark.

Three aggregations, each its own streaming query, writing to `gold/<name>/`:

- `edits_per_wiki`: tumbling windows (`WINDOW_DURATION`) per wiki: how many events,
  edits, new pages and bot events each wiki had, and roughly how many distinct users.
- `bot_share`: tumbling windows across all wikis: bot vs. human events and the bot share.
- `bytes_changed`: sliding windows (`WINDOW_DURATION` long, starting every `SLIDE_DURATION`)
  across all wikis: bytes added, bytes removed and the net change in page content.

Windows use `event_time` (when the change happened on the wiki), not the time it reached
the pipeline. The watermark (`WATERMARK_DELAY`) is how long Spark waits for late events:
it trails the newest event time seen. Once it passes the end of a window, that window is
final. Spark then writes it once (append mode, which is all the Parquet sink supports)
and forgets its state. Events that arrive after that are too late and are dropped.

So a window shows up in gold about WINDOW_DURATION + WATERMARK_DELAY after it starts,
plus a trigger or two for bronze and silver to hand the events over.
"""

from __future__ import annotations

from collections.abc import Callable

from pyspark.sql import Column, DataFrame, GroupedData, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from pipeline.config import Settings
from pipeline.silver import silver_schema


def read_silver(spark: SparkSession, settings: Settings) -> DataFrame:
    """Streaming DataFrame over the silver Parquet files, new files picked up as they land."""
    settings.silver_path.mkdir(parents=True, exist_ok=True)
    return spark.readStream.schema(silver_schema(spark)).parquet(str(settings.silver_path))


def _windowed(silver_df: DataFrame, settings: Settings, window: Column, *keys: str) -> GroupedData:
    """Watermark on event_time, then group by the window (and any extra keys)."""
    return silver_df.withWatermark("event_time", settings.watermark_delay).groupBy(window, *keys)


def _flatten_window(df: DataFrame) -> DataFrame:
    """Replace the `window` struct with plain window_start / window_end columns."""
    return df.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        *[c for c in df.columns if c != "window"],
    )


def edits_per_wiki(silver_df: DataFrame, settings: Settings) -> DataFrame:
    """Tumbling windows per wiki: activity counts."""
    window = F.window("event_time", settings.window_duration)
    return _flatten_window(
        _windowed(silver_df, settings, window, "wiki").agg(
            F.count("*").alias("events"),
            F.count_if(F.col("type") == "edit").alias("edits"),
            F.count_if(F.col("type") == "new").alias("new_pages"),
            F.count_if(F.col("is_bot")).alias("bot_events"),
            # Exact distinct counts would keep every user name in state; an estimate is enough.
            F.approx_count_distinct("user").alias("approx_users"),
        )
    )


def bot_share(silver_df: DataFrame, settings: Settings) -> DataFrame:
    """Tumbling windows across all wikis: bot vs. human events."""
    window = F.window("event_time", settings.window_duration)
    counts = _windowed(silver_df, settings, window).agg(
        F.count("*").alias("events"),
        F.count_if(F.col("is_bot")).alias("bot_events"),
        F.count_if(~F.col("is_bot")).alias("human_events"),
    )
    return _flatten_window(
        counts.withColumn("bot_share", F.round(F.col("bot_events") / F.col("events"), 4))
    )


def bytes_changed(silver_df: DataFrame, settings: Settings) -> DataFrame:
    """Sliding windows across all wikis: how much page content was added and removed."""
    window = F.window("event_time", settings.window_duration, settings.slide_duration)
    delta = F.col("bytes_delta")
    content_changes = silver_df.filter(delta.isNotNull())  # edits and new pages only
    return _flatten_window(
        _windowed(content_changes, settings, window).agg(
            F.count("*").alias("content_changes"),
            F.sum(F.when(delta > 0, delta).otherwise(0)).alias("bytes_added"),
            F.sum(F.when(delta < 0, -delta).otherwise(0)).alias("bytes_removed"),
            F.sum(delta).alias("net_bytes"),
        )
    )


AGGREGATIONS: dict[str, Callable[[DataFrame, Settings], DataFrame]] = {
    "edits_per_wiki": edits_per_wiki,
    "bot_share": bot_share,
    "bytes_changed": bytes_changed,
}


def start_aggregation(spark: SparkSession, settings: Settings, name: str) -> StreamingQuery:
    query_name = f"gold_{name}"
    return (
        AGGREGATIONS[name](read_silver(spark, settings), settings)
        .writeStream.queryName(query_name)
        .format("parquet")
        # Each window is written once, when the watermark passes its end.
        .outputMode("append")
        .option("path", str(settings.gold_path / name))
        .option("checkpointLocation", str(settings.checkpoint_path(query_name)))
        .trigger(processingTime=settings.trigger_interval)
        .start()
    )
