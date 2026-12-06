"""Lifetime aggregates for the Historical page: raw events -> cohort_week_totals, repo_lifetime and lifetime_meta.

    make lifetime ARGS="--through 2023-11-06"     # everything before that UTC day (omit for all data)
    python3 -m src.batch.lifetime --follow        # the compose `lifetime` service

Reads every raw hourly file under the input base, keeps the human events before --through, and replaces the three
small tables with the result. The dashboard only reads them. With --follow the process watches for the set of
finished weeks to change (the same rule the dashboard uses) and runs this job once for each change, so the cadence is
weekly, not per micro-batch. Safe to run again: the tables always hold the full value for the given cutoff.
"""

import argparse
import subprocess
import sys
import time
from datetime import date

import psycopg

from src.common.settings import load_settings
from src.common.through import NO_LIMIT, NOTHING_YET, finished_through

SUBMIT = "/opt/spark/bin/spark-submit"
RAW_GLOB = "year=*/month=*/day=*/hour=*.json.gz"

# Same statements as in db/init.sql, so a database created before these tables existed keeps working.
DDL = """
CREATE TABLE IF NOT EXISTS cohort_week_totals (
    week_start    DATE   PRIMARY KEY,
    actions       BIGINT NOT NULL,
    contributors  BIGINT NOT NULL,
    active_repos  BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS repo_lifetime (
    repo_id       BIGINT PRIMARY KEY REFERENCES repos (repo_id),
    actions       INTEGER NOT NULL,
    contributors  INTEGER NOT NULL,
    top3_share    NUMERIC,
    active_weeks  INTEGER NOT NULL,
    peak          INTEGER NOT NULL,
    pr_median     NUMERIC,
    issue_median  NUMERIC
);
CREATE TABLE IF NOT EXISTS lifetime_meta (
    id            INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    through       DATE        NOT NULL,
    computed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    actions       BIGINT      NOT NULL,
    contributors  BIGINT      NOT NULL,
    repos         BIGINT      NOT NULL
);
"""


def compute(args: argparse.Namespace) -> int:
    from pyspark.sql import functions as F

    from src.batch.metrics import cohort_totals, cohort_week_totals, repo_lifetime
    from src.common.events import EVENT_SCHEMA, parse_events
    from src.common.pg import upsert
    from src.common.spark import build_spark

    spark = build_spark("lifetime-metrics")
    try:
        base = args.input_base if args.input_base.endswith("/") else args.input_base + "/"
        events = parse_events(spark.read.schema(EVENT_SCHEMA).json(base + RAW_GLOB))
        cohort = (
            spark.read.option("header", True).csv(args.cohort)
            .select(F.col("repo_id").cast("long").alias("repo_id"), F.col("repo_name"))
        )
        events = events.join(F.broadcast(cohort.select("repo_id")), "repo_id", "inner").cache()

        weeks = cohort_week_totals(events, args.through).cache()
        repos = repo_lifetime(events, args.through).cache()
        totals = cohort_totals(events, args.through).first()
        print(f"[lifetime] through {args.through or 'all data'}: {weeks.count()} weeks, {repos.count()} repos", flush=True)
        if args.dry_run:
            weeks.orderBy("week_start").show(truncate=False)
            repos.orderBy(F.col("actions").desc()).show(10, truncate=False)
            print(f"[lifetime] totals: {totals.asDict()}\ndry run: nothing written")
            return 0

        with psycopg.connect(load_settings().psycopg_conninfo, autocommit=True) as conn:
            conn.execute(DDL)
        upsert(cohort.withColumn("in_cohort", F.lit(True)), "repos", ["repo_id"])
        upsert(weeks, "cohort_week_totals", ["week_start"])
        upsert(repos, "repo_lifetime", ["repo_id"])
        # Drop what an earlier, later-reaching run left behind (the cutoff can move back when the replay resumes).
        ids = [r.repo_id for r in repos.select("repo_id").collect()]
        with psycopg.connect(load_settings().psycopg_conninfo) as conn:
            if args.through is not None:
                conn.execute("DELETE FROM cohort_week_totals WHERE week_start >= %s", (args.through,))
            conn.execute("DELETE FROM repo_lifetime WHERE repo_id <> ALL(%s)", (ids,))
            conn.execute(
                "INSERT INTO lifetime_meta (id, through, computed_at, actions, contributors, repos) "
                "VALUES (1, %s, now(), %s, %s, %s) ON CONFLICT (id) DO UPDATE SET through = EXCLUDED.through, "
                "computed_at = EXCLUDED.computed_at, actions = EXCLUDED.actions, "
                "contributors = EXCLUDED.contributors, repos = EXCLUDED.repos",
                (args.through or NO_LIMIT, totals["actions"], totals["contributors"], totals["repos"]),
            )
        print("[lifetime] written", flush=True)
        return 0
    finally:
        spark.stop()


def _replay_started(conn) -> bool:
    """False until the replay producer has written its first position. Before that the dashboard has no limit, but
    nothing has been published yet, so a run over the raw files would show data from the future."""
    try:
        return conn.execute("SELECT 1 FROM replay_state WHERE id = 1").fetchone() is not None
    except psycopg.errors.UndefinedTable:
        return False


def follow(args: argparse.Namespace) -> int:
    """Light-weight watcher: a Spark run is started only when the finished-weeks cutoff has changed."""
    dsn = load_settings().psycopg_conninfo
    while True:
        try:
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute(DDL)
                replaying = _replay_started(conn)
                through = finished_through(conn)
                done = conn.execute("SELECT through FROM lifetime_meta WHERE id = 1").fetchone()
            if replaying and through != NOTHING_YET and (done is None or done[0] != through):
                cmd = [SUBMIT, "src/batch/lifetime.py", "--input-base", args.input_base, "--cohort", args.cohort]
                if through != NO_LIMIT:
                    cmd += ["--through", through.isoformat()]
                print(f"[lifetime] cutoff is now {through}: running {' '.join(cmd)}", flush=True)
                code = subprocess.run(cmd, check=False).returncode
                if code:
                    print(f"[lifetime] job exited with {code}, will retry", flush=True)
        except psycopg.Error as exc:
            print(f"[lifetime] database not ready: {exc}", flush=True)
        time.sleep(args.poll_seconds)


def main(argv: list[str] | None = None) -> int:
    s = load_settings()
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input-base", default=s.raw_uri, help="where the raw hourly files live")
    ap.add_argument("--cohort", default=s.cohort_uri, help="cohort CSV with repo_id, repo_name")
    ap.add_argument("--through", type=date.fromisoformat, help="only events before this UTC day (default: all data)")
    ap.add_argument("--dry-run", action="store_true", help="compute and print, do not write to Postgres")
    ap.add_argument("--follow", action="store_true", help="run forever, recomputing whenever a week finishes")
    ap.add_argument("--poll-seconds", type=int, default=10, help="with --follow: seconds between checks")
    args = ap.parse_args(argv)
    return follow(args) if args.follow else compute(args)


if __name__ == "__main__":
    sys.exit(main())
