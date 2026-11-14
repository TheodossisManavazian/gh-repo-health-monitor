"""Pure helpers for reading GH Archive hourly files. No network and no S3 in here, so they are easy to test."""

import json
import re
import zlib
from collections.abc import Iterable, Iterator
from datetime import UTC, date, datetime, timedelta

BASE_URL = "https://data.gharchive.org"

# Every event line starts like {"id":"..","type":"..","actor":{...},"repo":{"id":123,"name":...
# so the top-level repo id can be found without parsing the whole (often large) JSON line.
_REPO_ID = re.compile(rb'"repo":\{"id":(\d+),')
_SEARCH_LIMIT = 2000


def hours_between(start: date, end: date) -> list[datetime]:
    """Every UTC hour from the start of `start` through the last hour of `end` (both days inclusive)."""
    if end < start:
        raise ValueError("end date is before start date")
    first = datetime(start.year, start.month, start.day, tzinfo=UTC)
    count = ((end - start).days + 1) * 24
    return [first + timedelta(hours=i) for i in range(count)]


def hour_url(hour: datetime) -> str:
    """GH Archive does not zero-pad the hour: .../2023-11-01-0.json.gz ... .../2023-11-01-23.json.gz"""
    return f"{BASE_URL}/{hour:%Y-%m-%d}-{hour.hour}.json.gz"


def _partition(hour: datetime) -> str:
    return f"year={hour:%Y}/month={hour:%m}/day={hour:%d}/hour={hour:%H}"


def raw_key(prefix: str, hour: datetime) -> str:
    """Where the filtered events for one hour live in S3."""
    return f"{prefix}{_partition(hour)}.json.gz"


def manifest_key(prefix: str, hour: datetime) -> str:
    """Where the manifest record for one hour lives in S3 (one small object per hour, so reruns never conflict)."""
    return f"{prefix}_manifest/{_partition(hour)}.json"


def repo_id_of(line: bytes) -> int | None:
    """Top-level repo id of one raw event line, or None if the line has none."""
    match = _REPO_ID.search(line, 0, _SEARCH_LIMIT)
    if match:
        return int(match.group(1))
    # Unusual line layout: fall back to a full parse so we never silently drop a cohort event.
    try:
        return int(json.loads(line)["repo"]["id"])
    except (ValueError, KeyError, TypeError):
        return None


def gunzip_lines(chunks: Iterable[bytes]) -> Iterator[bytes]:
    """Stream-decompress gzip chunks into lines. Handles multi-member gzip and raises on a truncated stream."""
    decomp = zlib.decompressobj(zlib.MAX_WBITS | 16)
    in_member = False
    tail = b""
    for chunk in chunks:
        while chunk:
            in_member = True
            out = decomp.decompress(chunk)
            if decomp.eof:
                chunk = decomp.unused_data
                decomp = zlib.decompressobj(zlib.MAX_WBITS | 16)
                in_member = False
            else:
                chunk = b""
            if out:
                parts = (tail + out).split(b"\n")
                tail = parts.pop()
                yield from parts
    if in_member:
        raise ValueError("truncated gzip stream")
    if tail:
        yield tail


def filter_lines(lines: Iterable[bytes], cohort: set[int]) -> tuple[list[bytes], int]:
    """Keep only lines whose repo is in the cohort. Returns (kept lines, total non-empty lines seen)."""
    kept: list[bytes] = []
    total = 0
    for line in lines:
        if not line:
            continue
        total += 1
        if repo_id_of(line) in cohort:
            kept.append(line)
    return kept, total
