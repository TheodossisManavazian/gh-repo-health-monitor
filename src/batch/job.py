"""Spark batch job (Milestone 1): raw GH Archive events in S3 -> the three indicators -> Postgres.

    make batch ARGS="--start 2023-11-01 --end 2023-11-01"

Reads s3://<bucket>/raw/ for the given UTC days (written by `make ingest`), keeps the qualifying events, computes
weekly activity (indicators 1 and 2) and response metrics (indicator 3), and upserts them into Postgres.
Safe to run again: every write is an upsert of the full value.
"""

import argparse
import sys
from datetime import date, timedelta

from pyspark.sql import functions as F

from src.batch.metrics import response_metrics, weekly_activity
from src.common.events import EVENT_SCHEMA, input_paths, parse_events
from src.common.pg import upsert
from src.common.settings import load_settings
from src.common.spark import build_spark
from src.common.through import demo_cutoff


def main(argv: list[str] | None = None) -> int:
    s = load_settings()
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start", type=date.fromisoformat, help="first UTC day, YYYY-MM-DD")
    ap.add_argument("--end", type=date.fromisoformat, help="last UTC day (inclusive), YYYY-MM-DD")
    ap.add_argument(
        "--demo-start", type=date.fromisoformat,
        help="instead of --start/--end: every raw day before the Monday on or before this day (what `make demo-prep` runs)",
    )
    ap.add_argument("--input-base", default=s.raw_uri, help="where the raw events live")
    ap.add_argument("--cohort", default=s.cohort_uri, help="cohort CSV with repo_id, repo_name")
    ap.add_argument("--dry-run", action="store_true", help="compute and print, do not write to Postgres")
    args = ap.parse_args(argv)
    if not args.demo_start and not (args.start and args.end):
        raise SystemExit("give --start and --end, or --demo-start")

    spark = build_spark("batch-metrics")
    try:
        if args.demo_start:
            from src.batch.compact import raw_day_files

            base = args.input_base if args.input_base.endswith("/") else args.input_base + "/"
            days = raw_day_files(spark, base)
            args.start, args.end = (min(days) if days else None), demo_cutoff(args.demo_start) - timedelta(days=1)
            if not args.start or args.end < args.start:
                raise SystemExit(f"no raw days before {args.end + timedelta(days=1)}: pick a later --demo-start")
            print(f"[batch] demo start {args.demo_start}: {args.start} .. {args.end}", flush=True)
        if args.end < args.start:
            raise SystemExit("--end is before --start")
        raw = spark.read.schema(EVENT_SCHEMA).json(input_paths(args.input_base, args.start, args.end))
        events = parse_events(raw).cache()
        cohort = (
            spark.read.option("header", True).csv(args.cohort)
            .select(F.col("repo_id").cast("long").alias("repo_id"), F.col("repo_name"))
        )

        activity = weekly_activity(events, cohort, args.start, args.end, s.low_volume_min_actions)
        responses = response_metrics(events, args.start, args.end)

        n_events = events.count()
        print(f"\nevents (qualifying, deduplicated): {n_events:,} for {args.start} .. {args.end}")
        print("top repos by weekly activity:")
        activity.filter("total_actions > 0").orderBy(F.col("total_actions").desc()).show(8, truncate=False)
        print("response metrics, sample:")
        responses.orderBy(F.col("items_opened").desc()).show(8, truncate=False)

        if args.dry_run:
            print("dry run: nothing written")
            return 0

        # repos first: the metric tables reference it
        repos = cohort.select("repo_id", "repo_name").withColumn("in_cohort", F.lit(True))
        written = {
            "repos": upsert(repos, "repos", ["repo_id"]),
            "repo_week_metrics": upsert(activity, "repo_week_metrics", ["repo_id", "week_start"], True),
            "repo_response_metrics": upsert(
                responses, "repo_response_metrics", ["repo_id", "week_start", "item_type"], True
            ),
            "events": upsert(events, "events", ["event_id"]),
        }
        print("\nupserted rows: " + ", ".join(f"{t}={n:,}" for t, n in written.items()))
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
