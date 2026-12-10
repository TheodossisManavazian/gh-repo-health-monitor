"""Replay producer: reads the hourly files under raw/ and publishes every event to a Kafka topic.

    make live START=2023-10-23     # always-on: `--follow` as a compose service, reads data/sample by default
    python3 -m src.replay.producer --start 2023-11-01 --end 2023-11-07     # one-off replay of a date range

Hours are published oldest first. Inside an hour, events are sorted by their event time (`created_at`), so Kafka holds
the whole replay in time order. The message key is the repo id (one repo's events stay in order within a partition)
and the value is the raw JSON line, unchanged. After each hour the producer waits until `seconds_per_hour` real
seconds have passed since that hour started, which is what makes simulated time go by at a watchable speed.
With --follow the producer never exits. Hours before --anchor are published at once (catch-up, so history and the
start of the anchor week are complete), later hours are paced. It records the last hour it published in Postgres
(replay_state), so a restart resumes where it stopped, and once it has published everything available it keeps
checking for new hourly files. This is simulation only: in production events would reach Kafka directly and nothing would be replayed.
"""

import argparse
import gzip
import json
import re
import sys
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from src.common.settings import load_settings

HOUR_FILE = re.compile(r"year=(\d{4})/month=(\d{2})/day=(\d{2})/hour=(\d{2})\.json\.gz$")


def hour_of(path: str) -> datetime | None:
    """The UTC hour a raw file covers, from its path (raw/year=2023/month=11/day=01/hour=05.json.gz), else None."""
    m = HOUR_FILE.search(path)
    if not m:
        return None
    y, mo, d, h = (int(g) for g in m.groups())
    return datetime(y, mo, d, h, tzinfo=UTC)


def select_hours(paths: list[str], start: date | None = None, end: date | None = None) -> list[tuple[datetime, str]]:
    """Raw files in the date range (inclusive), as (hour, path), oldest hour first."""
    found = []
    for p in paths:
        hour = hour_of(p)
        if hour is None:
            continue
        if start and hour.date() < start:
            continue
        if end and hour.date() > end:
            continue
        found.append((hour, p))
    return sorted(found)


def prepare_events(lines: list[bytes]) -> tuple[list[tuple[bytes, bytes]], int]:
    """Raw JSON lines -> [(key, value)] sorted by event time (ties by event id), plus a count of unreadable lines.
    The key is the repo id, so one repo's events share a partition and stay in order."""
    rows, bad = [], 0
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            e = json.loads(line)
            repo_id = e["repo"]["id"]
        except (ValueError, KeyError, TypeError):
            bad += 1
            continue
        rows.append(((e.get("created_at") or "", str(e.get("id") or "")), str(repo_id).encode(), line))
    rows.sort(key=lambda r: r[0])
    return [(k, v) for _, k, v in rows], bad


# --- where the files live -------------------------------------------------------------------------------------------


def _split_base(base: str) -> tuple[str, str, str]:
    """('s3', bucket, prefix) for s3a:// / s3:// addresses, ('file', '', path) for file:// or a plain path."""
    for scheme in ("s3a://", "s3://"):
        if base.startswith(scheme):
            bucket, _, prefix = base.removeprefix(scheme).partition("/")
            return "s3", bucket, prefix
    return "file", "", base.removeprefix("file://")


def list_files(base: str) -> list[str]:
    kind, bucket, prefix = _split_base(base)
    if kind == "file":
        return [str(p) for p in Path(prefix).rglob("hour=*.json.gz")]
    import boto3

    paginator = boto3.client("s3").get_paginator("list_objects_v2")
    return [
        obj["Key"]
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix)
        for obj in page.get("Contents", [])
    ]


def read_lines(base: str, path: str) -> list[bytes]:
    kind, bucket, _ = _split_base(base)
    if kind == "file":
        with gzip.open(path, "rb") as f:
            return f.read().splitlines()
    import boto3

    body = boto3.client("s3").get_object(Bucket=bucket, Key=path)["Body"]
    return gzip.decompress(body.read()).splitlines()


# --- Kafka ----------------------------------------------------------------------------------------------------------


def ensure_topic(servers: str, topic: str, partitions: int) -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": servers})
    if topic in admin.list_topics(timeout=30).topics:
        return
    for future in admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)]).values():
        try:
            future.result()
        except Exception as exc:  # another run may have created it in the meantime
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise


def publish(producer, topic: str, rows: list[tuple[bytes, bytes]]) -> None:
    for key, value in rows:
        while True:
            try:
                producer.produce(topic, key=key, value=value)
                break
            except BufferError:  # local queue full: let delivery catch up
                producer.poll(0.5)
        producer.poll(0)
    producer.flush()


# --- follow mode ----------------------------------------------------------------------------------------------------

STATE_DDL = """
CREATE TABLE IF NOT EXISTS replay_state (
    id               INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    last_hour        TIMESTAMPTZ NOT NULL,
    sim_now          TIMESTAMPTZ NOT NULL,
    anchor           TIMESTAMPTZ,
    status           TEXT        NOT NULL CHECK (status IN ('catching_up', 'running', 'caught_up')),
    seconds_per_hour NUMERIC     NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    history_before   DATE
);
ALTER TABLE replay_state ADD COLUMN IF NOT EXISTS history_before DATE
"""


def parse_anchor(value: str | None) -> datetime | None:
    """'2023-10-23' or '2023-10-23T12:00' (UTC) -> an aware datetime, or None when empty."""
    if not value:
        return None
    dt = datetime.fromisoformat(value)
    return dt if dt.tzinfo else dt.replace(tzinfo=UTC)


def pending_hours(available: list[tuple[datetime, str]], last_done: datetime | None) -> list[tuple[datetime, str]]:
    """The hours still to publish: everything after the last one published, oldest first."""
    return [(h, p) for h, p in available if last_done is None or h > last_done]


def follow_status(hour: datetime, anchor: datetime | None, more_after: bool) -> str:
    """'catching_up' while the next hour is still before the anchor, 'caught_up' with nothing left, else 'running'."""
    if not more_after:
        return "caught_up"
    return "catching_up" if anchor and hour + timedelta(hours=1) < anchor else "running"


def _connect(conninfo: str):
    import psycopg

    return psycopg.connect(conninfo, autocommit=True)


def read_state(conninfo: str) -> tuple[datetime | None, datetime | None]:
    """(last published hour, anchor) from replay_state, creating the table if needed. (None, None) on a fresh start."""
    with _connect(conninfo) as conn:
        conn.execute(STATE_DDL)
        row = conn.execute("select last_hour, anchor from replay_state where id = 1").fetchone()
    return (row[0], row[1]) if row else (None, None)


def write_state(conninfo: str, last_hour: datetime, anchor: datetime | None, status: str, seconds_per_hour: float) -> None:
    with _connect(conninfo) as conn:
        conn.execute(
            """
            insert into replay_state (id, last_hour, sim_now, anchor, status, seconds_per_hour)
            values (1, %(h)s, %(h)s + interval '1 hour', %(a)s, %(s)s, %(p)s)
            on conflict (id) do update set last_hour = excluded.last_hour, sim_now = excluded.sim_now,
                anchor = excluded.anchor, status = excluded.status, seconds_per_hour = excluded.seconds_per_hour,
                updated_at = now()
            """,
            {"h": last_hour, "a": anchor, "s": status, "p": seconds_per_hour},
        )


def follow(args, s, base: str) -> int:
    """Run forever: publish every hour not yet published, pace the ones after the anchor, then wait for more files."""
    from confluent_kafka import Producer

    ensure_topic(args.bootstrap_servers, args.topic, s.kafka_partitions)
    producer = Producer({"bootstrap.servers": args.bootstrap_servers, "linger.ms": 20, "enable.idempotence": True})
    conninfo = s.psycopg_conninfo
    last_done, saved_anchor = read_state(conninfo)
    anchor = saved_anchor or parse_anchor(args.anchor)
    if last_done:
        print(f"[follow] resuming after {last_done:%Y-%m-%d %H:00} UTC", flush=True)
    print(f"[follow] anchor {anchor or 'none (everything paced)'}, {args.seconds_per_hour}s per hour -> topic {args.topic}", flush=True)

    try:
        while True:
            todo = pending_hours(select_hours(list_files(base), None, args.end), last_done)
            if not todo:
                time.sleep(s.replay_idle_seconds)
                continue
            for i, (hour, path) in enumerate(todo):
                began = time.monotonic()
                rows, bad = prepare_events(read_lines(base, path))
                publish(producer, args.topic, rows)
                last_done = hour
                status = follow_status(hour, anchor, more_after=i + 1 < len(todo))
                write_state(conninfo, hour, anchor, status, args.seconds_per_hour)
                note = f", {bad} unreadable lines skipped" if bad else ""
                print(f"[follow] {hour:%Y-%m-%d %H:00} UTC: {len(rows)} events{note} ({status})", flush=True)
                if anchor and hour + timedelta(hours=1) <= anchor:
                    continue  # catch-up: no pacing before the anchor
                wait = args.seconds_per_hour - (time.monotonic() - began)
                if wait > 0:
                    time.sleep(wait)
    except KeyboardInterrupt:
        print("[follow] stopped", flush=True)
    producer.flush()
    return 0


def main(argv: list[str] | None = None) -> int:
    s = load_settings()
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input-base", default=s.replay_input_base, help="where the raw hourly files live (s3a://... or file:///...)")
    ap.add_argument("--start", type=date.fromisoformat, help="first UTC day to replay (default: earliest file)")
    ap.add_argument("--end", type=date.fromisoformat, default=s.replay_end or None, help="last UTC day to replay (default: REPLAY_END, else latest file)")
    ap.add_argument("--seconds-per-hour", type=float, default=s.replay_seconds_per_hour, help="real seconds per simulated hour, 0 = no pacing")
    ap.add_argument("--topic", default=s.kafka_topic)
    ap.add_argument("--bootstrap-servers", default=s.kafka_bootstrap_servers)
    ap.add_argument("--follow", action="store_true", help="run forever: resume from replay_state, pick up new hourly files as they appear")
    ap.add_argument("--anchor", default=s.replay_anchor, help="with --follow: UTC date/time before which hours are published unpaced (catch-up)")
    args = ap.parse_args(argv)
    base = args.input_base if args.input_base.endswith("/") else args.input_base + "/"
    if args.follow:
        return follow(args, s, base)

    hours = select_hours(list_files(base), args.start, args.end)
    if not hours:
        print(f"[replay] no hourly files found under {base} for that range", file=sys.stderr)
        return 1
    print(f"[replay] {len(hours)} hourly files, {hours[0][0]:%Y-%m-%d %H:00} to {hours[-1][0]:%Y-%m-%d %H:00} UTC, "
          f"{args.seconds_per_hour}s per hour -> topic {args.topic}", flush=True)

    from confluent_kafka import Producer

    ensure_topic(args.bootstrap_servers, args.topic, s.kafka_partitions)
    producer = Producer({"bootstrap.servers": args.bootstrap_servers, "linger.ms": 20, "enable.idempotence": True})

    total = 0
    try:
        for hour, path in hours:
            began = time.monotonic()
            rows, bad = prepare_events(read_lines(base, path))
            publish(producer, args.topic, rows)
            total += len(rows)
            note = f", {bad} unreadable lines skipped" if bad else ""
            print(f"[replay] {hour:%Y-%m-%d %H:00} UTC: {len(rows)} events{note}", flush=True)
            wait = args.seconds_per_hour - (time.monotonic() - began)
            if wait > 0:
                time.sleep(wait)
    except KeyboardInterrupt:
        print("[replay] stopped", flush=True)
    producer.flush()
    print(f"[replay] published {total} events", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
