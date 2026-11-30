"""Download GH Archive hours, keep only cohort repos, upload to S3 raw/, write a manifest record per hour.

    make ingest ARGS="--start 2023-11-01 --end 2023-11-01"

Per hour it streams the ~100 MB archive (nothing is written to local disk), computes the SHA-256 and size of the
ORIGINAL file for the manifest, keeps only events for repos in the cohort, and uploads those as gzipped JSON Lines
exactly as GH Archive wrote them. Hours that already have a manifest record are skipped, so an interrupted or
failed run can simply be started again.
"""

import argparse
import csv
import gzip
import hashlib
import io
import json
import sys
import time
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor, as_completed
from datetime import UTC, date, datetime

import boto3
import requests
from botocore.exceptions import ClientError

from src.common.settings import load_settings
from src.ingest.gharchive import (
    filter_lines,
    gunzip_lines,
    hour_url,
    hours_between,
    manifest_key,
    raw_key,
)

CHUNK = 1024 * 1024

# Per-process state, set once by _init_worker.
_cohort: set[int] = set()
_s3 = None
_http = None
_bucket = ""
_prefix = ""
_settings = None


def load_cohort(s3, bucket: str, key: str) -> set[int]:
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    ids = {int(row["repo_id"]) for row in csv.DictReader(io.StringIO(body))}
    if not ids:
        raise SystemExit(f"cohort file s3://{bucket}/{key} has no repo_id values")
    return ids


def _init_worker(cohort: set[int], settings) -> None:
    global _cohort, _s3, _http, _bucket, _prefix, _settings
    _cohort, _bucket, _prefix, _settings = cohort, settings.s3_bucket, settings.s3_raw_prefix, settings
    _s3 = boto3.client("s3", region_name=settings.aws_region)
    _http = requests.Session()


def _exists(key: str) -> bool:
    try:
        _s3.head_object(Bucket=_bucket, Key=key)
        return True
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return False
        raise


def _get(url: str) -> requests.Response:
    """GET with retries on connection errors and 5xx. Returns the response (possibly 404) with stream=True."""
    last: Exception | None = None
    for attempt in range(_settings.ingest_retries):
        try:
            resp = _http.get(url, stream=True, timeout=(_settings.ingest_connect_timeout, _settings.ingest_read_timeout))
            if resp.status_code < 500:
                return resp
            last = RuntimeError(f"HTTP {resp.status_code}")
            resp.close()
        except requests.RequestException as exc:
            last = exc
        time.sleep(2**attempt)
    raise RuntimeError(f"giving up on {url}: {last}")


def process_hour(hour: datetime) -> dict:
    """Process one hour. Returns the manifest record. Raises on failure (no manifest is written, so it is retried)."""
    mkey = manifest_key(_prefix, hour)
    if _exists(mkey):
        return {"hour_utc": hour.isoformat(), "skipped": True}

    started = time.time()
    url = hour_url(hour, _settings.gharchive_url)
    resp = _get(url)
    record = {
        "hour_utc": hour.isoformat(),
        "url": url,
        "http_status": resp.status_code,
        "original_bytes": None,
        "original_sha256": None,
        "total_events": None,
        "kept_events": 0,
        "kept_bytes": 0,
        "s3_key": None,
        "cohort_size": len(_cohort),
    }

    if resp.status_code == 200:
        sha, size = hashlib.sha256(), 0

        def chunks() -> Iterator[bytes]:
            nonlocal size
            for chunk in resp.iter_content(CHUNK):
                sha.update(chunk)
                size += len(chunk)
                yield chunk

        try:
            kept, total = filter_lines(gunzip_lines(chunks()), _cohort)
        finally:
            resp.close()
        expected = resp.headers.get("Content-Length")
        if expected and int(expected) != size:
            raise RuntimeError(f"{url}: downloaded {size} bytes, server said {expected}")

        record.update(original_bytes=size, original_sha256=sha.hexdigest(), total_events=total, kept_events=len(kept))
        if kept:
            payload = gzip.compress(b"\n".join(kept) + b"\n", compresslevel=6)
            key = raw_key(_prefix, hour)
            _s3.put_object(Bucket=_bucket, Key=key, Body=payload, ContentType="application/gzip")
            record.update(kept_bytes=len(payload), s3_key=key)
    else:
        resp.close()  # 404 and friends: a gap in the archive. Recorded, never silently skipped.

    record["downloaded_at"] = datetime.now(UTC).isoformat()
    record["seconds"] = round(time.time() - started, 1)
    _s3.put_object(Bucket=_bucket, Key=mkey, Body=json.dumps(record).encode(), ContentType="application/json")
    return record


def _parse_date(value: str) -> date:
    return date.fromisoformat(value)


def main(argv: list[str] | None = None) -> int:
    s = load_settings()
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start", type=_parse_date, required=True, help="first UTC day, YYYY-MM-DD")
    ap.add_argument("--end", type=_parse_date, required=True, help="last UTC day (inclusive), YYYY-MM-DD")
    ap.add_argument("--workers", type=int, default=s.ingest_workers, help=f"parallel hours (default {s.ingest_workers})")
    ap.add_argument("--cohort-key", default=s.s3_cohort_key, help=f"S3 key of the cohort CSV (default {s.s3_cohort_key})")
    ap.add_argument("--max-hours", type=int, default=0, help="stop after this many hours (testing)")
    args = ap.parse_args(argv)

    s3 = boto3.client("s3", region_name=s.aws_region)
    cohort = load_cohort(s3, s.s3_bucket, args.cohort_key)
    hours = hours_between(args.start, args.end)
    if args.max_hours:
        hours = hours[: args.max_hours]
    print(f"cohort: {len(cohort):,} repos. hours: {len(hours)} ({hours[0]:%Y-%m-%d %H}h .. {hours[-1]:%Y-%m-%d %H}h UTC). "
          f"target: s3://{s.s3_bucket}/{s.s3_raw_prefix}", flush=True)

    done = skipped = missing = 0
    kept_total = events_total = 0
    failures: list[tuple[str, str]] = []
    began = time.time()
    with ProcessPoolExecutor(max_workers=args.workers, initializer=_init_worker,
                             initargs=(cohort, s)) as pool:
        futures = {pool.submit(process_hour, h): h for h in hours}
        for n, fut in enumerate(as_completed(futures), 1):
            hour = futures[fut]
            try:
                rec = fut.result()
            except Exception as exc:  # noqa: BLE001 - any failure in one hour is reported and retried next run, it must not stop the others
                failures.append((hour.isoformat(), str(exc)[:200]))
                print(f"[{n}/{len(hours)}] {hour:%Y-%m-%d %H}h FAILED: {str(exc)[:160]}", flush=True)
                continue
            if rec.get("skipped"):
                skipped += 1
                continue
            done += 1
            if rec["http_status"] != 200:
                missing += 1
                print(f"[{n}/{len(hours)}] {hour:%Y-%m-%d %H}h HTTP {rec['http_status']} (gap recorded)", flush=True)
                continue
            kept_total += rec["kept_events"]
            events_total += rec["total_events"]
            print(f"[{n}/{len(hours)}] {hour:%Y-%m-%d %H}h kept {rec['kept_events']:,} of {rec['total_events']:,} events, "
                  f"{rec['original_bytes'] / 1e6:.0f} MB in {rec['seconds']}s", flush=True)

    print(f"\nfinished in {time.time() - began:.0f}s: processed {done}, already done {skipped}, archive gaps {missing}, "
          f"failed {len(failures)}. kept {kept_total:,} of {events_total:,} events.")
    for hour, why in failures:
        print(f"  FAILED {hour}: {why}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
