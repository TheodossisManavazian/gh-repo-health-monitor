import json
from datetime import UTC, date, datetime

from src.replay.producer import hour_of, prepare_events, select_hours


def _line(event_id, repo_id, created_at):
    return json.dumps({"id": event_id, "repo": {"id": repo_id}, "created_at": created_at}).encode()


def test_hour_of_reads_the_path():
    assert hour_of("raw/year=2023/month=11/day=01/hour=05.json.gz") == datetime(2023, 11, 1, 5, tzinfo=UTC)
    assert hour_of("raw/_manifest/year=2023/month=11/day=01/hour=05.json") is None


def test_select_hours_sorts_by_hour_and_filters_days():
    paths = [
        "raw/year=2023/month=11/day=02/hour=00.json.gz",
        "raw/year=2023/month=11/day=01/hour=10.json.gz",
        "raw/year=2023/month=11/day=01/hour=02.json.gz",
        "raw/year=2023/month=11/day=03/hour=00.json.gz",
        "raw/_manifest/year=2023/month=11/day=01/hour=02.json",
    ]
    got = select_hours(paths, date(2023, 11, 1), date(2023, 11, 2))
    assert [p for _, p in got] == [
        "raw/year=2023/month=11/day=01/hour=02.json.gz",
        "raw/year=2023/month=11/day=01/hour=10.json.gz",
        "raw/year=2023/month=11/day=02/hour=00.json.gz",
    ]


def test_events_come_out_in_time_order_keyed_by_repo():
    lines = [
        _line("3", 7, "2023-11-01T05:30:00Z"),
        _line("1", 9, "2023-11-01T05:00:00Z"),
        _line("2", 7, "2023-11-01T05:10:00Z"),
    ]
    rows, bad = prepare_events(lines)
    assert bad == 0
    assert [json.loads(v)["id"] for _, v in rows] == ["1", "2", "3"]
    assert [k for k, _ in rows] == [b"9", b"7", b"7"]


def test_value_is_the_original_line_and_bad_lines_are_counted():
    good = _line("1", 7, "2023-11-01T05:00:00Z")
    rows, bad = prepare_events([good + b"\n", b"", b"not json", b'{"id": "x"}'])
    assert rows == [(b"7", good)]
    assert bad == 2


def test_parse_anchor_accepts_dates_and_datetimes():
    from src.replay.producer import parse_anchor

    assert parse_anchor("") is None
    assert parse_anchor("2023-10-23") == datetime(2023, 10, 23, tzinfo=UTC)
    assert parse_anchor("2023-10-23T12:00") == datetime(2023, 10, 23, 12, tzinfo=UTC)


def test_pending_hours_skips_what_was_published():
    from src.replay.producer import pending_hours

    avail = [(datetime(2023, 10, 23, h, tzinfo=UTC), f"f{h}") for h in range(4)]
    assert pending_hours(avail, None) == avail
    assert [p for _, p in pending_hours(avail, datetime(2023, 10, 23, 1, tzinfo=UTC))] == ["f2", "f3"]
    assert pending_hours(avail, datetime(2023, 10, 23, 3, tzinfo=UTC)) == []


def test_follow_status():
    from src.replay.producer import follow_status

    anchor = datetime(2023, 10, 23, tzinfo=UTC)
    assert follow_status(datetime(2023, 10, 20, tzinfo=UTC), anchor, True) == "catching_up"
    assert follow_status(datetime(2023, 10, 23, tzinfo=UTC), anchor, True) == "running"
    assert follow_status(datetime(2023, 10, 25, tzinfo=UTC), anchor, False) == "caught_up"
    assert follow_status(datetime(2023, 10, 25, tzinfo=UTC), None, True) == "running"
