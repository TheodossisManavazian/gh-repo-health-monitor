"""Correctness check (Milestone 2): streaming results in Postgres against the Spark batch answer key.

    make compare-local ARGS="--start 2023-10-16 --end 2023-11-12"
    make compare ARGS="--start 2023-11-01 --end 2023-11-30"

Recomputes the three indicators with the batch code from the same raw files and the same day range, in memory, and
compares them with what the streaming app wrote to `repo_week_metrics` and `repo_response_metrics`. Nothing is written
to Postgres. Run it on a database that holds streaming output only (`make live-reset`, then `make live`), because
`make batch` writes the same tables.

With --injected (the manifest `generate_sample --inject-faults` writes) the events that were built to arrive too late are left
out of the batch input, since the streaming app is expected to drop them. Exit code 0 means no differences (cutoff
differences are listed but allowed unless --strict), 1 means differences, so it can gate a test run.
"""

import argparse
import csv
import json
import sys
from datetime import date

import pandas as pd
import psycopg
from pyspark.sql import functions as F

from src.batch.metrics import monday_of, response_metrics, weekly_activity
from src.common.events import EVENT_SCHEMA, input_paths, parse_events
from src.common.settings import load_settings
from src.common.spark import build_spark
from src.compare.diff import (
    compare_activity,
    compare_responses,
    format_report,
    is_failure,
)

NUMERIC = ["top3_share", "median_response_seconds", "answered_within_7d_frac"]


def read_table(conninfo: str, table: str, first_week: date, last_day: date) -> pd.DataFrame:
    with psycopg.connect(conninfo) as conn:
        cur = conn.execute(f"SELECT * FROM {table} WHERE week_start BETWEEN %s AND %s", (first_week, last_day))
        frame = pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])
    for column in NUMERIC:
        if column in frame:
            frame[column] = pd.to_numeric(frame[column], errors="coerce").astype(float)
    return frame


def excluded_ids(manifest: str | None, kinds: list[str]) -> list[str]:
    if not manifest:
        return []
    with open(manifest) as f:
        data = json.load(f)["kinds"]
    return sorted({i for kind in kinds for i in data.get(kind, {}).get("event_ids", [])})


def main(argv: list[str] | None = None) -> int:
    s = load_settings()
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start", type=date.fromisoformat, required=True, help="first UTC day replayed, YYYY-MM-DD")
    ap.add_argument("--end", type=date.fromisoformat, required=True, help="last UTC day replayed (inclusive)")
    ap.add_argument("--input-base", default=s.raw_uri, help="where the raw events live")
    ap.add_argument("--cohort", default=s.cohort_uri, help="cohort CSV with repo_id, repo_name")
    ap.add_argument("--injected", help="fault manifest from `generate_sample --inject-faults`")
    ap.add_argument("--exclude-kinds", nargs="*", default=["too_late"], help="manifest kinds left out of the batch input")
    ap.add_argument("--tolerance", type=float, default=1e-9, help="relative tolerance for decimal values")
    ap.add_argument("--strict", action="store_true", help="also fail on cutoff differences")
    ap.add_argument("--limit", type=int, default=20, help="differences to print")
    ap.add_argument("--report", help="write every difference to this CSV file")
    args = ap.parse_args(argv)
    if args.end < args.start:
        raise SystemExit("--end is before --start")

    spark = build_spark("compare-batch-streaming")
    try:
        raw = spark.read.schema(EVENT_SCHEMA).json(input_paths(args.input_base, args.start, args.end))
        events = parse_events(raw)
        skip = excluded_ids(args.injected, args.exclude_kinds)
        if skip:
            events = events.filter(~F.col("event_id").isin(skip))
        events = events.cache()
        cohort = (
            spark.read.option("header", True).csv(args.cohort)
            .select(F.col("repo_id").cast("long").alias("repo_id"), F.col("repo_name"))
        )
        batch_activity = weekly_activity(events, cohort, args.start, args.end, s.low_volume_min_actions).toPandas()
        batch_response = response_metrics(events, args.start, args.end).toPandas()
        print(f"batch input: {events.count():,} qualifying events, {len(skip):,} left out as too late", flush=True)
    finally:
        spark.stop()

    first_week = monday_of(args.start)
    stream_activity = read_table(s.psycopg_conninfo, "repo_week_metrics", first_week, args.end)
    stream_response = read_table(s.psycopg_conninfo, "repo_response_metrics", first_week, args.end)

    batch_ids = set(batch_activity["repo_id"])
    stream_activity = stream_activity[stream_activity["repo_id"].isin(batch_ids)]
    stream_response = stream_response[stream_response["repo_id"].isin(batch_ids)]

    diffs = compare_activity(stream_activity, batch_activity, args.tolerance)
    diffs += compare_responses(stream_response, batch_response, args.tolerance)
    counts = {
        "weekly activity, streaming": int((stream_activity["total_actions"] > 0).sum()),
        "weekly activity, batch": int((batch_activity["total_actions"] > 0).sum()),
        "response metrics, streaming": len(stream_response),
        "response metrics, batch": len(batch_response),
    }
    print(format_report(diffs, counts, args.limit))
    if args.report:
        with open(args.report, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["kind", "table", "key", "field", "streaming", "batch"])
            w.writerows((d.kind, d.table, d.key, d.field, d.streaming, d.batch) for d in diffs)
    failed = is_failure(diffs, args.strict)
    print("FAIL" if failed else "PASS")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
