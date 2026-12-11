"""Gold: silver events -> event-time window aggregations, with a watermark.

- `edits_per_wiki`: tumbling windows, activity per wiki.
- `bot_share`: tumbling windows, bot vs. human events.
- `bytes_changed`: sliding windows, page content added and removed.

A window is written once, after the watermark passes its end; later events are dropped.
"""

from __future__ import annotations

from collections.abc import Callable

from pyspark.sql import Column, DataFrame, GroupedData, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from pipeline.config import Settings
from pipeline.silver import silver_schema


def read_silver(spark: SparkSession, settings: Settings) -> DataFrame:
    """Read the silver Parquet as a stream, creating its folder if it doesn't exist yet."""
    settings.silver_path.mkdir(parents=True, exist_ok=True)
    return spark.readStream.schema(silver_schema(spark)).parquet(str(settings.silver_path))


def _windowed(silver_df: DataFrame, settings: Settings, window: Column, *keys: str) -> GroupedData:
    """Apply the watermark, then group by the window and any extra keys."""
    return silver_df.withWatermark("event_time", settings.watermark_delay).groupBy(window, *keys)


def _flatten_window(df: DataFrame) -> DataFrame:
    """Replace the `window` struct with `window_start` and `window_end` columns."""
    return df.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        *[c for c in df.columns if c != "window"],
    )


def edits_per_wiki(silver_df: DataFrame, settings: Settings) -> DataFrame:
    """Tumbling windows per wiki: events, edits, new pages, bots and approximate users."""
    window = F.window("event_time", settings.window_duration)
    return _flatten_window(
        _windowed(silver_df, settings, window, "wiki").agg(
            F.count("*").alias("events"),
            F.count_if(F.col("type") == "edit").alias("edits"),
            F.count_if(F.col("type") == "new").alias("new_pages"),
            F.count_if(F.col("is_bot")).alias("bot_events"),
            F.approx_count_distinct("user").alias("approx_users"),
        )
    )


def bot_share(silver_df: DataFrame, settings: Settings) -> DataFrame:
    """Tumbling windows across all wikis: bot vs. human events and the bot share."""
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
    """Sliding windows across all wikis: bytes added, bytes removed and net change."""
    window = F.window("event_time", settings.window_duration, settings.slide_duration)
    delta = F.col("bytes_delta")
    content_changes = silver_df.filter(delta.isNotNull())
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
    """Start the query that appends one aggregation's closed windows to `gold/<name>`."""
    query_name = f"gold_{name}"
    return (
        AGGREGATIONS[name](read_silver(spark, settings), settings)
        .writeStream.queryName(query_name)
        .format("parquet")
        .outputMode("append")
        .option("path", str(settings.gold_path / name))
        .option("checkpointLocation", str(settings.checkpoint_path(query_name)))
        .trigger(processingTime=settings.trigger_interval)
        .start()
    )
