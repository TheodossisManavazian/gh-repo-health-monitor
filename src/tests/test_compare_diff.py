"""Batch-vs-streaming comparison rules (pure pandas, no Spark)."""

from datetime import date

import pandas as pd

from src.compare.diff import (
    CUTOFF,
    ONLY_BATCH,
    ONLY_STREAMING,
    VALUE,
    compare_activity,
    compare_responses,
    format_report,
    is_failure,
    same,
)

WEEK = date(2023, 10, 30)


def activity(*rows):
    cols = ["repo_id", "week_start", "active_contributors", "total_actions", "top3_actions", "top3_share", "low_volume"]
    return pd.DataFrame(rows, columns=cols)


def responses(*rows):
    cols = [
        "repo_id", "week_start", "item_type", "items_opened", "answered", "unanswered", "not_yet_eligible",
        "median_response_seconds", "answered_within_7d_frac",
    ]
    return pd.DataFrame(rows, columns=cols)


def test_same_handles_nulls_bools_and_tolerance():
    assert same(None, float("nan"), 1e-9)
    assert not same(None, 0.0, 1e-9)
    assert same(0.5, 0.5 + 1e-12, 1e-9)
    assert not same(0.5, 0.6, 1e-9)
    assert same(True, True, 1e-9) and not same(True, False, 1e-9)


def test_identical_activity_has_no_differences():
    a = activity((1, WEEK, 3, 10, 8, 0.8, False))
    assert compare_activity(a, a.copy()) == []


def test_zero_activity_rows_are_ignored_on_either_side():
    stream = activity((1, WEEK, 3, 10, 8, 0.8, False))
    batch = activity((1, WEEK, 3, 10, 8, 0.8, False), (2, WEEK, 0, 0, 0, None, True))
    assert compare_activity(stream, batch) == []


def test_activity_value_and_missing_rows():
    stream = activity((1, WEEK, 3, 9, 8, 8 / 9, False), (3, WEEK, 1, 1, 1, 1.0, True))
    batch = activity((1, WEEK, 3, 10, 8, 0.8, False), (2, WEEK, 2, 5, 5, 1.0, True))
    diffs = compare_activity(stream, batch)
    kinds = {(d.key[0], d.field, d.kind) for d in diffs}
    assert (1, "total_actions", VALUE) in kinds and (1, "top3_share", VALUE) in kinds
    assert (2, "row", ONLY_BATCH) in kinds and (3, "row", ONLY_STREAMING) in kinds
    assert is_failure(diffs)


def test_responses_match_with_null_medians():
    r = responses((1, WEEK, "pr", 2, 0, 1, 1, None, None))
    assert compare_responses(r, r.copy()) == []


def test_cutoff_split_is_allowed_unless_strict():
    stream = responses((1, WEEK, "issue", 4, 2, 1, 1, 100.0, 0.5))
    batch = responses((1, WEEK, "issue", 4, 2, 2, 0, 100.0, 1.0))
    diffs = compare_responses(stream, batch)
    assert diffs and all(d.kind == CUTOFF for d in diffs)
    assert not is_failure(diffs)
    assert is_failure(diffs, strict=True)


def test_cutoff_fields_become_value_diffs_when_the_hard_fields_differ():
    stream = responses((1, WEEK, "issue", 4, 1, 1, 2, 100.0, 0.5))
    batch = responses((1, WEEK, "issue", 4, 2, 1, 1, 100.0, 0.5))
    diffs = compare_responses(stream, batch)
    assert any(d.field == "answered" and d.kind == VALUE for d in diffs)
    assert all(d.kind == VALUE for d in diffs)


def test_report_text():
    assert "no differences" in format_report([], {"x": 3})
    stream = activity((1, WEEK, 3, 9, 8, 8 / 9, False))
    batch = activity((1, WEEK, 3, 10, 8, 0.8, False))
    text = format_report(compare_activity(stream, batch), {"weekly activity": 1}, limit=5)
    assert "repo_week_metrics" in text and "total_actions" in text
