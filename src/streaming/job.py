"""Spark Structured Streaming app (Milestone 2): simulated streaming over the raw GH Archive files.

    make live START=2023-10-23           # runs this with --source kafka as the `consumer` compose service
    spark-submit src/streaming/job.py --once     # reads the raw files directly, process everything then stop

Replays the hourly files under raw/ one per micro-batch (oldest first, as far as file times allow) and keeps the
three indicators up to date in Postgres. Values are provisional until their week closes. Three queries share one
source: weekly activity (indicators 1 and 2), response tracking (indicator 3) and the supporting `events` rows.
Restarting with the same checkpoint resumes where the last run stopped. All writes are upserts of full values.
"""

import argparse
import sys
from datetime import date

import psycopg
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.common.events import EVENT_SCHEMA, flatten_events
from src.common.pg import upsert
from src.common.settings import load_settings
from src.common.spark import build_spark
from src.streaming.processors import (
    ACTIVITY_OUT,
    RESPONSE_OUT,
    ActivityProcessor,
    ResponseProcessor,
)

ROCKSDB = "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
RAW_GLOB = "year=*/month=*/day=*/hour=*.json.gz"


def latest_per_key(df: DataFrame, keys: list[str]) -> DataFrame:
    """A micro-batch can hold several rows for one key (input rows plus timer rows). Keep the final one, else the
    newest. Needed because one INSERT ... ON CONFLICT cannot touch the same key twice."""
    rank = Window.partitionBy(*keys).orderBy(F.col("is_final").desc(), F.col("as_of_ms").desc())
    return df.withColumn("_rk", F.row_number().over(rank)).filter("_rk = 1").drop("_rk")


def _status(is_final):
    return F.when(is_final, "final").otherwise("provisional")


def history_before(conninfo: str) -> date | None:
    """First week the stream owns when demo-prep batch-loaded everything earlier, else None."""
    try:
        with psycopg.connect(conninfo) as conn:
            row = conn.execute("SELECT history_before FROM replay_state WHERE id = 1").fetchone()
    except (psycopg.errors.UndefinedTable, psycopg.errors.UndefinedColumn):
        return None
    return row[0] if row else None


def owned_weeks(out: DataFrame, floor: date | None) -> DataFrame:
    """Drop rows for weeks before `floor`. The stream never saw those weeks whole, so its totals for them (built from
    the few late-dated events that reach it) would overwrite the batch values with far smaller ones."""
    return out if floor is None else out.filter(F.col("week_start") >= F.lit(floor))


def write_activity(low_volume_min: int, floor: date | None = None):
    def sink(batch: DataFrame, batch_id: int) -> None:
        batch = latest_per_key(batch, ["repo_id", "week_start"]).persist()
        try:
            out = batch.select(
                "repo_id",
                F.to_date("week_start").alias("week_start"),
                "active_contributors",
                "total_actions",
                "top3_actions",
                F.when(F.col("total_actions") > 0, F.col("top3_actions") / F.col("total_actions")).alias("top3_share"),
                (F.col("total_actions") < low_volume_min).alias("low_volume"),
                _status(F.col("is_final")).alias("status"),
            )
            n = upsert(owned_weeks(out, floor), "repo_week_metrics", ["repo_id", "week_start"], True)
            print(f"[activity] batch {batch_id}: {n} repo-week rows", flush=True)
        finally:
            batch.unpersist()

    return sink


def write_responses(floor: date | None = None):
    def sink(batch: DataFrame, batch_id: int) -> None:
        _write_responses(batch, batch_id, floor)

    return sink


def _write_responses(batch: DataFrame, batch_id: int, floor: date | None) -> None:
    keys = ["repo_id", "week_start", "item_type"]
    batch = latest_per_key(batch, keys).persist()
    try:
        out = batch.select(
            "repo_id",
            F.to_date("week_start").alias("week_start"),
            "item_type",
            "items_opened",
            "answered",
            "unanswered",
            "not_yet_eligible",
            F.when(F.isnan("median_response_seconds"), None).otherwise(F.col("median_response_seconds")).alias(
                "median_response_seconds"
            ),
            F.when(F.isnan("answered_within_7d_frac"), None).otherwise(F.col("answered_within_7d_frac")).alias(
                "answered_within_7d_frac"
            ),
            _status(F.col("is_final")).alias("status"),
        )
        n = upsert(owned_weeks(out, floor), "repo_response_metrics", ["repo_id", "week_start", "item_type"], True)
        print(f"[responses] batch {batch_id}: {n} repo-week rows", flush=True)
    finally:
        batch.unpersist()


def write_events(batch: DataFrame, batch_id: int) -> None:
    n = upsert(batch.dropDuplicates(["event_id"]), "events", ["event_id"])
    print(f"[events] batch {batch_id}: {n} rows", flush=True)


def main(argv: list[str] | None = None) -> int:
    s = load_settings()
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input-base", default=s.raw_uri, help="where the raw hourly files live")
    ap.add_argument("--cohort", default=s.cohort_uri, help="cohort CSV with repo_id, repo_name")
    ap.add_argument(
        "--checkpoint-base",
        default=s.stream_checkpoint_uri,
        help="where query state is saved (S3 by default; use file:///checkpoints/... with local[*])",
    )
    ap.add_argument("--max-files-per-trigger", type=int, default=s.stream_max_files_per_trigger, help="hourly files per micro-batch")
    ap.add_argument("--trigger-seconds", type=int, default=s.stream_trigger_seconds, help="seconds between micro-batches when running live")
    ap.add_argument("--source", choices=["files", "kafka"], default="files", help="read the raw files directly, or the Kafka topic the replay producer fills")
    ap.add_argument("--topic", default=s.kafka_topic, help="Kafka topic (with --source kafka)")
    ap.add_argument("--bootstrap-servers", default=s.kafka_bootstrap_servers, help="Kafka address (with --source kafka)")
    ap.add_argument("--once", action="store_true", help="process everything available (every file, or the whole topic so far), then stop")
    ap.add_argument("--no-events", action="store_true", help="skip the supporting events table")
    args = ap.parse_args(argv)
    base = args.input_base if args.input_base.endswith("/") else args.input_base + "/"
    ckpt = args.checkpoint_base if args.checkpoint_base.endswith("/") else args.checkpoint_base + "/"

    spark = build_spark("streaming-metrics")
    spark.conf.set("spark.sql.streaming.stateStore.providerClass", ROCKSDB)
    spark.conf.set("spark.sql.shuffle.partitions", str(s.stream_shuffle_partitions))  # fixed for the life of a checkpoint

    cohort = (
        spark.read.option("header", True).csv(args.cohort)
        .select(F.col("repo_id").cast("long").alias("repo_id"), F.col("repo_name"))
    )
    # repos first: the metric tables reference it
    upsert(cohort.withColumn("in_cohort", F.lit(True)), "repos", ["repo_id"])

    if args.source == "kafka":
        # Create the topic if the producer has not yet, so the consumer can be started first.
        from src.replay.producer import ensure_topic

        ensure_topic(args.bootstrap_servers, args.topic, s.kafka_partitions)
        # Each Kafka message is one raw GH Archive JSON line (the replay producer publishes them in time order).
        # The checkpoint stores the offsets, so a restart continues where the last run stopped.
        raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("subscribe", args.topic)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .load()
            .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
            .select("e.*")
        )
    else:
        raw = (
            spark.readStream.schema(EVENT_SCHEMA)
            .option("maxFilesPerTrigger", args.max_files_per_trigger)
            .json(base + RAW_GLOB)
        )
    events = flatten_events(raw).join(F.broadcast(cohort.select("repo_id")), "repo_id", "inner")
    timed = events.withColumn("action_ms", F.unix_millis("action_at")).withColumn(
        "opened_ms", F.unix_millis(F.coalesce("item_opened_at", "action_at"))
    )

    def week_ms(col):
        return F.unix_millis(F.date_trunc("week", col))

    activity = (
        timed.filter(~F.col("is_bot"))
        .withColumn("week_ms", week_ms(F.col("action_at")))
        .select("event_id", "repo_id", "week_ms", "actor_login", "action_ms", "action_at")
        .withWatermark("action_at", s.stream_lateness)
        .groupBy("repo_id", "week_ms")
        .transformWithStateInPandas(
            ActivityProcessor(), ACTIVITY_OUT, "Update", "EventTime", eventTimeColumnName="event_time"
        )
    )
    responses = (
        timed.filter(F.col("item_number").isNotNull())
        .withColumn("week_ms", week_ms(F.coalesce("item_opened_at", "action_at")))
        .select(
            "repo_id", "week_ms", "item_type", "item_number", "event_type", "actor_login", "is_bot",
            "item_author_login", "opened_ms", "action_ms", "action_at",
        )
        .withWatermark("action_at", s.stream_lateness)
        .groupBy("repo_id", "week_ms", "item_type")
        .transformWithStateInPandas(
            ResponseProcessor(s.response_horizon_days), RESPONSE_OUT, "Update", "EventTime",
            eventTimeColumnName="event_time",
        )
    )

    floor = history_before(s.psycopg_conninfo)
    if floor:
        print(f"[stream] weeks before {floor} were batch-loaded and are left alone", flush=True)

    trigger = {"availableNow": True} if args.once else {"processingTime": f"{args.trigger_seconds} seconds"}
    queries = [
        activity.writeStream.queryName("activity").foreachBatch(write_activity(s.low_volume_min_actions, floor))
        .option("checkpointLocation", ckpt + "activity").trigger(**trigger).start(),
        responses.writeStream.queryName("responses").foreachBatch(write_responses(floor))
        .option("checkpointLocation", ckpt + "responses").trigger(**trigger).start(),
    ]
    if not args.no_events:
        queries.append(
            events.writeStream.queryName("events").foreachBatch(write_events)
            .option("checkpointLocation", ckpt + "events").trigger(**trigger).start()
        )
    try:
        for q in queries:
            q.awaitTermination()
    except KeyboardInterrupt:
        pass
    finally:
        for q in queries:
            if q.isActive:
                q.stop()
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
