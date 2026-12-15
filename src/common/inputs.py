"""Small helpers for locating and reading the job inputs: raw hourly file paths and the cohort CSV."""

import re
from datetime import UTC, datetime

HOUR_FILE = re.compile(r"year=(\d{4})/month=(\d{2})/day=(\d{2})/hour=(\d{2})\.json\.gz$")


def ensure_slash(base: str) -> str:
    """A base URI with exactly one trailing slash, so file names can be appended to it."""
    return base if base.endswith("/") else base + "/"


def hour_of(path: str) -> datetime | None:
    """The UTC hour a raw file covers, from its path (raw/year=2023/month=11/day=01/hour=05.json.gz), else None."""
    m = HOUR_FILE.search(path)
    if not m:
        return None
    y, mo, d, h = (int(g) for g in m.groups())
    return datetime(y, mo, d, h, tzinfo=UTC)


def read_cohort(spark, path: str):
    """The cohort CSV (repo_id, repo_name) as a DataFrame with repo_id as long."""
    from pyspark.sql import functions as F  # imported here so the replay producer does not need pyspark

    return (
        spark.read.option("header", True).csv(path)
        .select(F.col("repo_id").cast("long").alias("repo_id"), F.col("repo_name"))
    )
