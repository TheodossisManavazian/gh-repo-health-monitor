"""Compaction of raw hourly files into the Parquet events layer."""

import gzip
import json
from datetime import date

import pytest
from pyspark.sql import SparkSession

from src.batch.compact import compact_days, raw_day_files, read_events
from src.common.events import EVENT_SCHEMA, parse_events
from src.tests.test_batch_metrics import build_events


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("tests-compact")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture()
def lake(tmp_path):
    """Raw hourly files laid out like `make ingest` writes them: each event goes in the file of its UTC hour."""
    by_hour: dict[str, list[dict]] = {}
    for event in build_events():
        t = event["created_at"]  # 2023-10-31T10:00:00Z
        key = f"year={t[0:4]}/month={t[5:7]}/day={t[8:10]}/hour={t[11:13]}.json.gz"
        by_hour.setdefault(key, []).append(event)
    for key, events in by_hour.items():
        path = tmp_path / "raw" / key
        path.parent.mkdir(parents=True, exist_ok=True)
        with gzip.open(path, "wt") as f:
            f.write("\n".join(json.dumps(e) for e in events) + "\n")
    return f"file://{tmp_path}/raw/", f"file://{tmp_path}/events/"


def test_raw_days_are_counted_by_file(spark, lake):
    raw, _ = lake
    counts = raw_day_files(spark, raw)
    assert set(counts) == {date(2023, 10, 31), date(2023, 11, 1), date(2023, 11, 8), date(2023, 11, 10)}
    assert counts[date(2023, 10, 31)] == 5  # one file for each of hours 08 to 12


def test_compaction_matches_parsing_the_raw_files(spark, lake):
    raw, events_base = lake
    days = sorted(raw_day_files(spark, raw))
    written = compact_days(spark, raw, events_base, days)
    assert sum(written.values()) == 9  # e1..e9, the duplicate e2 and the non-qualifying events are gone
    layer = read_events(spark, events_base, None, date(2023, 11, 30))
    want = parse_events(spark.read.schema(EVENT_SCHEMA).json(raw + "year=*/month=*/day=*/hour=*.json.gz"))
    assert {r.event_id for r in layer.collect()} == {r.event_id for r in want.collect()}
    assert {(r.event_id, r.day) for r in layer.collect()} >= {("e1", date(2023, 10, 31)), ("e9", date(2023, 11, 8))}


def test_compacting_again_replaces_the_day(spark, lake):
    raw, events_base = lake
    day = date(2023, 10, 31)
    compact_days(spark, raw, events_base, [day])
    first = read_events(spark, events_base, day, day).count()
    compact_days(spark, raw, events_base, [day])
    assert read_events(spark, events_base, day, day).count() == first  # replaced, not appended to


def test_reading_limits_the_days(spark, lake):
    raw, events_base = lake
    compact_days(spark, raw, events_base, sorted(raw_day_files(spark, raw)))
    only = read_events(spark, events_base, date(2023, 11, 1), date(2023, 11, 8))
    assert {r.day for r in only.collect()} <= {date(2023, 11, 1), date(2023, 11, 8)}
    assert read_events(spark, "file:///nonexistent/events/", None, date(2023, 11, 8)) is None
