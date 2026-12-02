"""Streaming metric logic (pure Python), checked against hand-computed answers."""

import math

from src.streaming import logic
from src.streaming.logic import DAY_MS, NO_RESPONSE, apply_event, response_summary

T0 = 1_698_624_000_000  # 2023-10-30 00:00 UTC, a Monday


def ev(item, kind, actor, at, *, author="alice", bot=False, opened=T0):
    return apply_event(
        item, event_type=kind, actor_login=actor, is_bot=bot, author=author, opened_ms=opened, action_ms=at
    )


def test_week_label():
    assert logic.week_label(T0) == "2023-10-30"


def test_activity_summary_top3():
    assert logic.activity_summary({"a": 5, "b": 3, "c": 2, "d": 1, "e": 1}) == (5, 12, 10)
    assert logic.activity_summary({}) == (0, 0, 0)


def test_first_response_is_earliest_non_author_non_bot_reply():
    item = ev(None, "IssuesEvent", "alice", T0)
    item = ev(item, "IssueCommentEvent", "alice", T0 + 10)  # author
    item = ev(item, "IssueCommentEvent", "ci[bot]", T0 + 20, bot=True)  # bot
    item = ev(item, "IssueCommentEvent", "BOB", T0 + 500)
    item = ev(item, "IssueCommentEvent", "carol", T0 + 900)
    assert item == (T0, "alice", 1, T0 + 500)


def test_author_compare_is_case_insensitive():
    item = ev(None, "IssuesEvent", "Alice", T0, author="Alice")
    item = ev(item, "IssueCommentEvent", "alice", T0 + 5, author="Alice")
    assert item[3] == NO_RESPONSE


def test_reply_before_opening_event_and_repeated_events():
    item = ev(None, "PullRequestReviewEvent", "bob", T0 + 60)  # arrives first
    assert item[2] == 0  # not counted until the opening is seen
    item = ev(item, "PullRequestEvent", "alice", T0)
    again = ev(item, "PullRequestEvent", "alice", T0)
    assert item == again == (T0, "alice", 1, T0 + 60)


def test_reply_earlier_than_opened_is_ignored():
    item = ev(None, "IssueCommentEvent", "bob", T0 - 5)
    assert item[3] == NO_RESPONSE


def test_response_summary_buckets_and_median():
    answered_fast = (T0, "a", 1, T0 + 100_000)
    answered_slow = (T0, "a", 1, T0 + 9 * DAY_MS)
    unanswered_old = (T0, "a", 1, NO_RESPONSE)
    recent = (T0 + 6 * DAY_MS, "a", 1, NO_RESPONSE)
    not_counted = (T0, "a", 0, T0 + 5)
    s = response_summary([answered_fast, answered_slow, unanswered_old, recent, not_counted], T0 + 8 * DAY_MS)
    assert s["items_opened"] == 4 and s["answered"] == 2
    assert s["unanswered"] == 1 and s["not_yet_eligible"] == 1
    assert s["median_response_seconds"] == (100 + 9 * 86400) / 2
    # eligible: first three (8 days of follow-up). Answered within 7 days: only the fast one.
    assert s["answered_within_7d_frac"] == 1 / 3


def test_response_summary_empty_and_unavailable():
    assert response_summary([(T0, "a", 0, NO_RESPONSE)], T0) is None
    s = response_summary([(T0, "a", 1, NO_RESPONSE)], T0 + DAY_MS)
    assert math.isnan(s["median_response_seconds"]) and math.isnan(s["answered_within_7d_frac"])
