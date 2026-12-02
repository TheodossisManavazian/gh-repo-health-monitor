"""Pure comparison logic: streaming rows (as stored in Postgres) against the batch answer key. No Spark here.

Both inputs are pandas DataFrames shaped like the Postgres tables `repo_week_metrics` and `repo_response_metrics`.

Rules
  Zero-activity weeks      batch writes a zero row for every repo-week, streaming only for weeks it saw events in.
                           Rows with no activity are dropped on both sides before comparing.
  Hard fields              must match: contributors and action counts, top-3 share, low-volume flag, items opened,
                           answered, median response time.
  Cutoff fields            unanswered, not-yet-eligible and the 7-day fraction depend on the instant follow-up is
                           measured to (end of the data range in batch, the watermark in streaming). If the hard fields
                           match and unanswered + not-yet-eligible agree, a difference in them is reported as `cutoff`
                           and only fails the run with --strict.
  Status                   not compared: streaming `final` means the week closed, batch `final` means 7 days of follow-up.
"""

import math
from dataclasses import dataclass

import pandas as pd

ACTIVITY_KEYS = ["repo_id", "week_start"]
ACTIVITY_EXACT = ["active_contributors", "total_actions", "top3_actions", "low_volume"]
ACTIVITY_FLOAT = ["top3_share"]

RESPONSE_KEYS = ["repo_id", "week_start", "item_type"]
RESPONSE_EXACT = ["items_opened", "answered"]
RESPONSE_FLOAT = ["median_response_seconds"]
CUTOFF_EXACT = ["unanswered", "not_yet_eligible"]
CUTOFF_FLOAT = ["answered_within_7d_frac"]

VALUE, CUTOFF, ONLY_STREAMING, ONLY_BATCH = "value", "cutoff", "only_streaming", "only_batch"


@dataclass(frozen=True)
class Diff:
    table: str
    key: tuple
    field: str
    streaming: object
    batch: object
    kind: str


def _missing(x) -> bool:
    return x is None or (isinstance(x, float) and math.isnan(x)) or x is pd.NA or x is pd.NaT


def same(a, b, tol: float) -> bool:
    """Equal, treating NULL / NaN as equal to each other and numbers as equal within a relative tolerance."""
    if _missing(a) or _missing(b):
        return _missing(a) and _missing(b)
    if isinstance(a, bool) or isinstance(b, bool):
        return bool(a) == bool(b)
    try:
        return abs(float(a) - float(b)) <= tol * max(1.0, abs(float(b)))
    except (TypeError, ValueError):
        return a == b


def _merge(streaming: pd.DataFrame, batch: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    return streaming.merge(batch, on=keys, how="outer", suffixes=("_s", "_b"), indicator=True)


def _key(row, keys: list[str]) -> tuple:
    return tuple(row[k] for k in keys)


def _drop_inactive(df: pd.DataFrame, column: str) -> pd.DataFrame:
    return df[df[column].fillna(0) > 0]


def compare_activity(streaming: pd.DataFrame, batch: pd.DataFrame, tol: float = 1e-9) -> list[Diff]:
    """Indicators 1 and 2 per (repo, week)."""
    merged = _merge(_drop_inactive(streaming, "total_actions"), _drop_inactive(batch, "total_actions"), ACTIVITY_KEYS)
    diffs: list[Diff] = []
    for _, row in merged.iterrows():
        key = _key(row, ACTIVITY_KEYS)
        if row["_merge"] == "left_only":
            diffs.append(Diff("repo_week_metrics", key, "row", "present", "missing", ONLY_STREAMING))
        elif row["_merge"] == "right_only":
            diffs.append(Diff("repo_week_metrics", key, "row", "missing", "present", ONLY_BATCH))
        else:
            for field in ACTIVITY_EXACT + ACTIVITY_FLOAT:
                if not same(row[f"{field}_s"], row[f"{field}_b"], tol):
                    diffs.append(Diff("repo_week_metrics", key, field, row[f"{field}_s"], row[f"{field}_b"], VALUE))
    return diffs


def compare_responses(streaming: pd.DataFrame, batch: pd.DataFrame, tol: float = 1e-9) -> list[Diff]:
    """Indicator 3 per (repo, week opened, item type)."""
    merged = _merge(streaming, batch, RESPONSE_KEYS)
    diffs: list[Diff] = []
    for _, row in merged.iterrows():
        key = _key(row, RESPONSE_KEYS)
        if row["_merge"] == "left_only":
            diffs.append(Diff("repo_response_metrics", key, "row", "present", "missing", ONLY_STREAMING))
            continue
        if row["_merge"] == "right_only":
            diffs.append(Diff("repo_response_metrics", key, "row", "missing", "present", ONLY_BATCH))
            continue
        hard = [
            Diff("repo_response_metrics", key, f, row[f"{f}_s"], row[f"{f}_b"], VALUE)
            for f in RESPONSE_EXACT + RESPONSE_FLOAT
            if not same(row[f"{f}_s"], row[f"{f}_b"], tol)
        ]
        diffs += hard
        soft = [
            Diff("repo_response_metrics", key, f, row[f"{f}_s"], row[f"{f}_b"], CUTOFF)
            for f in CUTOFF_EXACT + CUTOFF_FLOAT
            if not same(row[f"{f}_s"], row[f"{f}_b"], tol)
        ]
        not_answered_agrees = same(
            row["unanswered_s"] + row["not_yet_eligible_s"], row["unanswered_b"] + row["not_yet_eligible_b"], tol
        )
        # a split that moves items between unanswered and not-yet-eligible is only a cutoff difference if the hard
        # fields agree and the total of the two is the same
        kind = CUTOFF if (not hard and not_answered_agrees) else VALUE
        diffs += [Diff(d.table, d.key, d.field, d.streaming, d.batch, kind) for d in soft]
    return diffs


def is_failure(diffs: list[Diff], strict: bool = False) -> bool:
    return any(d.kind != CUTOFF or strict for d in diffs)


def format_report(diffs: list[Diff], counts: dict[str, int], limit: int = 20) -> str:
    """Plain-text summary: row counts, differences by kind and table, then the first `limit` of them."""
    lines = ["rows compared (after dropping zero-activity rows):"]
    lines += [f"  {name}: {n:,}" for name, n in counts.items()]
    if not diffs:
        lines.append("no differences")
        return "\n".join(lines)
    lines.append(f"differences: {len(diffs):,}")
    for table in sorted({d.table for d in diffs}):
        by_kind: dict[str, int] = {}
        for d in diffs:
            if d.table == table:
                by_kind[d.kind] = by_kind.get(d.kind, 0) + 1
        lines.append(f"  {table}: " + ", ".join(f"{k}={v}" for k, v in sorted(by_kind.items())))
    ordered = sorted(diffs, key=lambda d: (d.kind == CUTOFF, d.table, str(d.key), d.field))
    lines.append(f"first {min(limit, len(ordered))}:")
    for d in ordered[:limit]:
        lines.append(f"  [{d.kind}] {d.table} {d.key} {d.field}: streaming={d.streaming} batch={d.batch}")
    return "\n".join(lines)
