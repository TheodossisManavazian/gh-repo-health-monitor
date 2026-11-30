import gzip
import json
from datetime import UTC, date, datetime

import pytest

from src.ingest.gharchive import (
    filter_lines,
    gunzip_lines,
    hour_url,
    hours_between,
    manifest_key,
    raw_key,
    repo_id_of,
)


def event(repo_id: int, event_id: str = "1", extra: str = "") -> bytes:
    return (
        f'{{"id":"{event_id}","type":"PushEvent","actor":{{"id":9,"login":"a"}},'
        f'"repo":{{"id":{repo_id},"name":"o/r"}},"payload":{{"x":{{"repo":{{"id":777,"name":"n"}}}}{extra}}},'
        f'"public":true,"created_at":"2023-11-01T00:00:01Z"}}'
    ).encode()


def test_hours_between_counts_and_bounds():
    hours = hours_between(date(2023, 11, 1), date(2023, 11, 2))
    assert len(hours) == 48
    assert hours[0] == datetime(2023, 11, 1, 0, tzinfo=UTC)
    assert hours[-1] == datetime(2023, 11, 2, 23, tzinfo=UTC)
    with pytest.raises(ValueError):
        hours_between(date(2023, 11, 2), date(2023, 11, 1))


def test_url_does_not_zero_pad_the_hour():
    assert hour_url(datetime(2023, 11, 1, 0, tzinfo=UTC), "https://x.test/").endswith("x.test/2023-11-01-0.json.gz")
    assert hour_url(datetime(2023, 11, 1, 15, tzinfo=UTC), "https://x.test").endswith("x.test/2023-11-01-15.json.gz")


def test_keys_are_partitioned_and_sortable():
    h = datetime(2023, 11, 1, 5, tzinfo=UTC)
    assert raw_key("raw/", h) == "raw/year=2023/month=11/day=01/hour=05.json.gz"
    assert manifest_key("raw/", h) == "raw/_manifest/year=2023/month=11/day=01/hour=05.json"


def test_repo_id_uses_the_top_level_repo_not_a_nested_one():
    assert repo_id_of(event(123)) == 123  # the payload contains a nested "repo":{"id":777}


def test_repo_id_falls_back_to_full_parse_for_unusual_layout():
    line = json.dumps({"repo": {"name": "o/r", "id": 55}, "type": "X"}).encode()
    assert repo_id_of(line) == 55
    assert repo_id_of(b'{"type":"X"}') is None


def test_filter_lines_keeps_only_cohort():
    lines = [event(1, "a"), event(2, "b"), b"", event(1, "c"), event(3, "d")]
    kept, total = filter_lines(lines, {1, 3})
    assert total == 4  # empty lines are not counted
    assert [json.loads(k)["id"] for k in kept] == ["a", "c", "d"]


def test_gunzip_lines_across_arbitrary_chunk_boundaries():
    lines = [event(i, str(i)) for i in range(50)]
    blob = gzip.compress(b"\n".join(lines) + b"\n")
    for size in (1, 7, 64, 100_000):
        chunks = [blob[i : i + size] for i in range(0, len(blob), size)]
        assert list(gunzip_lines(chunks)) == lines


def test_gunzip_lines_handles_multi_member_gzip():
    a, b = [event(1, "a")], [event(2, "b")]
    blob = gzip.compress(b"\n".join(a) + b"\n") + gzip.compress(b"\n".join(b) + b"\n")
    assert list(gunzip_lines([blob[:10], blob[10:]])) == a + b


def test_gunzip_lines_raises_on_truncated_download():
    blob = gzip.compress(b"\n".join(event(i, str(i)) for i in range(200)) + b"\n")
    with pytest.raises(ValueError, match="truncated"):
        list(gunzip_lines([blob[: len(blob) // 2]]))
