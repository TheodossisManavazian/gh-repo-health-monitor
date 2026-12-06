"""Compaction: raw hourly JSON files -> the cleaned events layer (Parquet partitioned by UTC day).

The lifetime job reads this layer instead of re-parsing every gzipped JSON file. One partition per raw day, `day=YYYY-MM-DD`,
holding the flat, deduplicated, bot-flagged events from `parse_events`. A day is rewritten (never appended to), so
compacting it again gives the same result. `compacted_days` in Postgres records how many raw hourly files each day had
when it was compacted: a day is compacted again when that number changes (a late file arrived).
"""

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from src.common.events import EVENT_SCHEMA, parse_events
from src.replay.producer import hour_of

RAW_HOURS = "year=*/month=*/day=*/hour=*.json.gz"
DAY_IN_PATH = r"year=(\d{4})/month=(\d{2})/day=(\d{2})"


def raw_day_files(spark: SparkSession, raw_base: str) -> dict[date, int]:
    """UTC day -> number of hourly files under the raw base."""
    jvm = spark._jvm
    pattern = jvm.org.apache.hadoop.fs.Path(raw_base + RAW_HOURS)
    fs = pattern.getFileSystem(spark._jsc.hadoopConfiguration())
    counts: dict[date, int] = {}
    for status in fs.globStatus(pattern) or []:
        hour = hour_of(status.getPath().toString())
        if hour:
            counts[hour.date()] = counts.get(hour.date(), 0) + 1
    return counts


def compact_days(spark: SparkSession, raw_base: str, events_base: str, days: list[date]) -> dict[date, int]:
    """Rewrite the partitions of `days` from the raw files. Returns the number of events written per day."""
    if not days:
        return {}
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")  # replace only these days
    paths = [f"{raw_base}year={d:%Y}/month={d:%m}/day={d:%d}/hour=*.json.gz" for d in days]
    day = F.to_date(F.concat_ws("-", *[F.regexp_extract("source_file", DAY_IN_PATH, g) for g in (1, 2, 3)]))
    events = parse_events(spark.read.schema(EVENT_SCHEMA).json(paths)).withColumn("day", day).cache()
    try:
        counts = {r["day"]: r["n"] for r in events.groupBy("day").agg(F.count(F.lit(1)).alias("n")).collect()}
        if counts:
            events.write.mode("overwrite").partitionBy("day").parquet(events_base)
    finally:
        events.unpersist()
    return {d: counts.get(d, 0) for d in days}


def read_events(spark: SparkSession, events_base: str, first_day: date | None, last_day: date) -> DataFrame | None:
    """Events whose file day is in [first_day, last_day] (None = from the start), or None when the layer is empty."""
    try:
        events = spark.read.parquet(events_base)
    except AnalysisException:
        return None
    events = events.filter(F.col("day") <= F.lit(last_day))
    return events if first_day is None else events.filter(F.col("day") >= F.lit(first_day))


__all__ = ["compact_days", "raw_day_files", "read_events"]
