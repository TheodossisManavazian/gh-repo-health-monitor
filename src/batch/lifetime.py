"""Lifetime aggregates for the Historical page: events -> cohort_week_totals, repo_lifetime and lifetime_meta.

    make demo-prep START=2023-10-23               # before a demo: also runs this job, up to the demo start's Monday
    python3 -m src.batch.lifetime --follow        # the compose `lifetime` service

Each run does three things:
  1. Compacts raw days that are new (or changed) into the Parquet events layer (`src/batch/compact.py`).
  2. Reads only the events since the previous run (the "window") and adds them to the state in Postgres:
     `lifetime_actor_weeks` (human actions per repo, person and week) and `lifetime_items` (when each issue or PR was
     opened and first answered). The metric rules live in `src/batch/metrics.py`.
  3. Recomputes the output rows of the repos and weeks the window touched and updates `lifetime_meta`.
The state is rebuilt from the whole events layer when it is missing, when the cutoff moves back, or when an earlier run
died half way (`pending_through` differs from `state_through`). With --follow the process watches for the set of
finished weeks to change (the same rule the dashboard uses) and runs this job once per change.
"""

import argparse
import sys
import time
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import psycopg
from psycopg import sql
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.batch import metrics as M
from src.batch.compact import RAW_HOURS, compact_days, raw_day_files, read_events
from src.common.events import EVENT_SCHEMA, parse_events
from src.common.inputs import ensure_slash, read_cohort
from src.common.pg import jdbc_options
from src.common.settings import load_settings
from src.common.spark import build_spark
from src.common.through import NO_LIMIT, NOTHING_YET, demo_cutoff, finished_through, first_full_week

COMPACT_CHUNK_DAYS = 7


def _upsert_rows(conn, table: str, columns: list[str], keys: list[str], rows) -> None:
    """Upsert Spark Rows (full values) into `table`. The outputs of a run are a few hundred rows, so they are collected
    to the driver and written in the caller's transaction: Spark's JDBC writer costs seconds per table for that."""
    if not rows:
        return
    sets = [sql.SQL("{c} = EXCLUDED.{c}").format(c=sql.Identifier(c)) for c in columns if c not in keys]
    statement = sql.SQL("INSERT INTO {t} ({cols}) VALUES ({ph}) ON CONFLICT ({keys}) {action}").format(
        t=sql.Identifier(table),
        cols=sql.SQL(", ").join(map(sql.Identifier, columns)),
        ph=sql.SQL(", ").join(sql.Placeholder() * len(columns)),
        keys=sql.SQL(", ").join(map(sql.Identifier, keys)),
        action=sql.SQL("DO UPDATE SET {}").format(sql.SQL(", ").join(sets)) if sets else sql.SQL("DO NOTHING"),
    )

    def value(v):
        return v.replace(tzinfo=UTC) if isinstance(v, datetime) and v.tzinfo is None else v  # Spark times are UTC

    with conn.cursor() as cur:
        cur.executemany(statement, [tuple(value(r[c]) for c in columns) for r in rows])


def dry_run(spark, args, cohort) -> int:
    """Full recompute straight from the raw files, nothing compacted or written."""
    events = parse_events(spark.read.schema(EVENT_SCHEMA).json(ensure_slash(args.input_base) + RAW_HOURS))
    events = events.join(F.broadcast(cohort.select("repo_id")), "repo_id", "inner").cache()
    M.cohort_week_totals(events, args.through).orderBy("week_start").show(truncate=False)
    M.repo_lifetime(events, args.through).orderBy(F.col("actions").desc()).show(10, truncate=False)
    print(f"[lifetime] totals: {M.cohort_totals(events, args.through).first().asDict()}\ndry run: nothing written")
    return 0


def _choose_days(args, raw_days: dict[date, int], known: dict[date, int]):
    """Which raw days to count and compact. Returns (raw_days, target, stale), or None when there is nothing to do.

    `target` is the exclusive cutoff day. `stale` are the days up to it (all days with --compact-all) whose raw file
    count is new or changed since they were last compacted."""
    if not raw_days:
        print("[lifetime] no raw files yet", flush=True)
        return None
    # an optional last replay day: nothing after it is compacted or counted
    end = getattr(args, "end", None)
    if end:
        raw_days = {d: n for d, n in raw_days.items() if d <= end}
        if not raw_days:
            print(f"[lifetime] no raw files up to {end}", flush=True)
            return None
    target = args.through or (max(raw_days) + timedelta(days=1))
    if end:
        target = min(target, end + timedelta(days=1))
    stale = sorted(d for d, n in raw_days.items() if (args.compact_all or d <= target) and known.get(d) != n)
    return raw_days, target, stale


def _compact(spark, conninfo: str, raw_base: str, events_base: str, raw_days, stale: list[date]) -> dict[date, int]:
    """Compact the stale days a week at a time, recording each week as soon as it is written, so a failed run resumes
    where it stopped. Returns the number of events written per day."""
    written: dict[date, int] = {}
    for i in range(0, len(stale), COMPACT_CHUNK_DAYS):
        chunk = stale[i : i + COMPACT_CHUNK_DAYS]
        written.update(compact_days(spark, raw_base, events_base, chunk))
        with psycopg.connect(conninfo) as conn:
            for d in chunk:
                conn.execute(
                    "INSERT INTO compacted_days (day, files, events) VALUES (%s, %s, %s) ON CONFLICT (day) DO UPDATE "
                    "SET files = EXCLUDED.files, events = EXCLUDED.events, compacted_at = now()",
                    (d, raw_days[d], written[d]),
                )
        print(f"[lifetime] compacted through {chunk[-1]} ({i + len(chunk)} of {len(stale)} days)", flush=True)
    return written


@dataclass
class Outputs:
    """Everything one run writes, already collected to the driver."""

    actor_weeks: list  # changed rows of lifetime_actor_weeks
    items: list  # changed rows of lifetime_items
    repos: list  # repo_lifetime rows of the repos the window touched
    repo_columns: list[str]
    weeks: list  # cohort_week_totals rows of the weeks the window touched
    week_columns: list[str]
    totals: object  # one row: actions, contributors, repos over the whole state
    cohort: list  # repos rows


def _compute_outputs(spark, window: DataFrame, cohort: DataFrame, rebuild: bool, cached: list) -> Outputs:
    """Merge the window into the old state and compute the output rows. Nothing is written here."""
    # Read the old state and compute every output BEFORE writing anything: the state tables are about to change.
    aw_old = M.empty_actor_weeks(spark) if rebuild else spark.read.format("jdbc").options(
        **jdbc_options("lifetime_actor_weeks")
    ).load().select(*M.ACTOR_WEEKS_SCHEMA_COLUMNS)
    items_old = M.empty_items(spark) if rebuild else spark.read.format("jdbc").options(
        **jdbc_options("lifetime_items")
    ).load().select(*M.ITEMS_SCHEMA_COLUMNS)
    window, aw_old, items_old = window.cache(), aw_old.cache(), items_old.cache()
    cached += [window, aw_old, items_old]

    delta = M.actor_week_counts(window)
    merged = M.merge_actor_weeks(aw_old, delta)
    changed_aw = merged.join(delta.select(*M.ACTOR_WEEK_KEY), M.ACTOR_WEEK_KEY, "left_semi")
    items_changed = M.merge_items(items_old, window)
    items_all = items_old.join(items_changed.select(*M.ITEM_KEY), M.ITEM_KEY, "left_anti").unionByName(items_changed)
    touched_repos = window.select("repo_id").distinct()
    repos_out = M.lifetime_from_state(
        merged.join(touched_repos, "repo_id", "left_semi"), items_all.join(touched_repos, "repo_id", "left_semi")
    )
    weeks_out = M.week_totals_from_state(merged.join(delta.select("week_start").distinct(), "week_start", "left_semi"))
    return Outputs(
        actor_weeks=changed_aw.collect(),
        items=items_changed.collect(),
        repos=repos_out.collect(),
        repo_columns=list(repos_out.columns),
        weeks=weeks_out.collect(),
        week_columns=list(weeks_out.columns),
        totals=M.cohort_totals_from_state(merged).first(),
        cohort=cohort.collect(),
    )


def _write_outputs(conninfo: str, out: Outputs, rebuild: bool, target: date, through_marker: date) -> None:
    # First mark the run as started, so a crash from here on is noticed and the state is rebuilt.
    with psycopg.connect(conninfo, autocommit=True) as conn:
        conn.execute(
            "INSERT INTO lifetime_meta (id, through, actions, contributors, repos, pending_through) "
            "VALUES (1, %s, 0, 0, 0, %s) ON CONFLICT (id) DO UPDATE SET pending_through = EXCLUDED.pending_through",
            (NOTHING_YET, target),
        )
    with psycopg.connect(conninfo) as conn:  # one transaction for everything below
        if rebuild:
            conn.execute("TRUNCATE lifetime_actor_weeks, lifetime_items, repo_lifetime, cohort_week_totals")
        _upsert_rows(conn, "repos", ["repo_id", "repo_name"], ["repo_id"], out.cohort)
        _upsert_rows(conn, "lifetime_actor_weeks", M.ACTOR_WEEKS_SCHEMA_COLUMNS, M.ACTOR_WEEK_KEY, out.actor_weeks)
        _upsert_rows(conn, "lifetime_items", M.ITEMS_SCHEMA_COLUMNS, M.ITEM_KEY, out.items)
        _upsert_rows(conn, "repo_lifetime", out.repo_columns, ["repo_id"], out.repos)
        _upsert_rows(conn, "cohort_week_totals", out.week_columns, ["week_start"], out.weeks)
        conn.execute(
            "UPDATE lifetime_meta SET through = %s, computed_at = now(), actions = %s, contributors = %s, "
            "repos = %s, state_through = %s, pending_through = %s WHERE id = 1",
            (through_marker, out.totals["actions"] or 0, out.totals["contributors"], out.totals["repos"], target, target),
        )


def compute(args: argparse.Namespace, spark=None) -> int:
    """One run. With a `spark` session the caller keeps it (the --follow watcher), otherwise one is made and stopped."""
    s = load_settings()
    owns_spark = spark is None
    spark = spark or build_spark("lifetime-metrics")
    spark.conf.set("spark.sql.shuffle.partitions", str(s.stream_shuffle_partitions))  # a few hundred rows, not 200 shuffle tasks
    cached = []
    started = time.monotonic()
    try:
        cohort = read_cohort(spark, args.cohort)
        if args.dry_run:
            return dry_run(spark, args, cohort)

        raw_base, events_base = ensure_slash(args.input_base), ensure_slash(args.events_base)
        with psycopg.connect(s.psycopg_conninfo, autocommit=True) as conn:
            meta = conn.execute("SELECT state_through, pending_through FROM lifetime_meta WHERE id = 1").fetchone()
            known = dict(conn.execute("SELECT day, files FROM compacted_days").fetchall())

        # 1. compaction: raw days whose file count is new or changed
        chosen = _choose_days(args, raw_day_files(spark, raw_base), known)
        if chosen is None:
            return 0
        raw_days, target, stale = chosen
        written = _compact(spark, s.psycopg_conninfo, raw_base, events_base, raw_days, stale)
        print(
            f"[lifetime] compacted {len(stale)} day(s), {sum(written.values()):,} events ({time.monotonic() - started:.1f}s)",
            flush=True,
        )

        # 2. which events are new since the last run?
        prev, pending = meta if meta else (None, None)
        rebuild = (
            prev is None
            or pending != prev  # an earlier run died between its first and last write
            or target < prev  # the cutoff moved back
            or any(d in known and d < prev for d in stale)  # an already-processed day changed
        )
        through_marker = args.through or NO_LIMIT
        if not rebuild and target == prev:
            with psycopg.connect(s.psycopg_conninfo) as conn:
                conn.execute("UPDATE lifetime_meta SET through = %s, computed_at = now() WHERE id = 1", (through_marker,))
            print(f"[lifetime] state already at {prev}", flush=True)
            return 0
        lower = None if rebuild else prev
        layer = read_events(spark, events_base, None if rebuild else prev - timedelta(days=1), target)
        if layer is None:
            print("[lifetime] events layer is empty", flush=True)
            return 0
        window = layer.filter(
            (F.col("action_at") < M.midnight(target)) & (F.col("action_at") >= M.midnight(first_full_week(min(raw_days))))
        )
        if lower is not None:
            window = window.filter(F.col("action_at") >= M.midnight(lower))
        window = window.join(F.broadcast(cohort.select("repo_id")), "repo_id", "inner")

        # 3. merge the window into the state and write the outputs
        out = _compute_outputs(spark, window, cohort, rebuild, cached)
        print(
            f"[lifetime] {'rebuild' if rebuild else 'window ' + str(lower)} .. {target}: {len(out.actor_weeks)} actor-week "
            f"rows, {len(out.items)} items, {len(out.repos)} repos, {len(out.weeks)} weeks ({time.monotonic() - started:.1f}s)",
            flush=True,
        )
        _write_outputs(s.psycopg_conninfo, out, rebuild, target, through_marker)
        print(f"[lifetime] written ({time.monotonic() - started:.1f}s in all)", flush=True)
        return 0
    finally:
        for df in cached:
            df.unpersist()
        if owns_spark:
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
    spark = build_spark("lifetime-metrics")  # one warm session: starting a JVM per run was most of the time of a run
    while True:
        try:
            with psycopg.connect(dsn, autocommit=True) as conn:
                replaying = _replay_started(conn)
                through = finished_through(conn)
                done = conn.execute("SELECT through FROM lifetime_meta WHERE id = 1").fetchone()
            if replaying and through != NOTHING_YET and (done is None or done[0] != through):
                print(f"[lifetime] cutoff is now {through}", flush=True)
                # a failed run ends the process; the container restarts it and a half-finished state is rebuilt
                compute(argparse.Namespace(**{**vars(args), "through": None if through == NO_LIMIT else through}), spark)
        except psycopg.Error as exc:
            print(f"[lifetime] database not ready: {exc}", flush=True)
        time.sleep(args.poll_seconds)


def main(argv: list[str] | None = None) -> int:
    s = load_settings()
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input-base", default=s.raw_uri, help="where the raw hourly files live")
    ap.add_argument("--events-base", default=s.events_uri, help="where the compacted Parquet events layer lives")
    ap.add_argument("--cohort", default=s.cohort_uri, help="cohort CSV with repo_id, repo_name")
    ap.add_argument("--end", type=date.fromisoformat, default=s.replay_end or None, help="last raw day to include (REPLAY_END)")
    ap.add_argument("--through", type=date.fromisoformat, help="only events before this UTC day (default: all data)")
    ap.add_argument("--demo-start", type=date.fromisoformat, help="precompute for a live start on this day (sets --through)")
    ap.add_argument("--compact-all", action="store_true", help="also compact the days after the cutoff, so later runs only add events to the state")
    ap.add_argument("--dry-run", action="store_true", help="recompute from the raw files and print, write nothing")
    ap.add_argument("--follow", action="store_true", help="run forever, updating whenever a week finishes")
    ap.add_argument("--poll-seconds", type=int, default=10, help="with --follow: seconds between checks")
    args = ap.parse_args(argv)
    if args.demo_start:
        args.through = demo_cutoff(args.demo_start)
        print(f"[lifetime] demo start {args.demo_start}: precomputing through {args.through}", flush=True)
    return follow(args) if args.follow else compute(args)


if __name__ == "__main__":
    sys.exit(main())
