"""Pure-Python metric logic for the streaming app. No Spark imports, so it is unit-testable on its own.

Written from the definitions in PROJECT_PLAN.md section 2 and docs/data_model.md, independently of src/batch/metrics.py.
The batch job is the answer key these results are compared against, so the two must not share metric math.
"""

import statistics
from datetime import UTC, datetime

DAY_MS = 24 * 3600 * 1000
WEEK_MS = 7 * DAY_MS
FOLLOW_UP_MS = 7 * DAY_MS  # an item needs this much follow-up before "no response" counts as unanswered
NO_RESPONSE = -1  # sentinel in state: no first response seen yet

REPLY_TYPES = ("IssueCommentEvent", "PullRequestReviewEvent", "PullRequestReviewCommentEvent")
OPEN_TYPES = ("PullRequestEvent", "IssuesEvent")


def week_label(week_ms: int) -> str:
    return datetime.fromtimestamp(week_ms / 1000, tz=UTC).strftime("%Y-%m-%d")


def activity_summary(counts: dict[str, int]) -> tuple[int, int, int]:
    """Per-actor action counts for one repo-week -> (active_contributors, total_actions, top3_actions)."""
    ordered = sorted(counts.values(), reverse=True)  # the top-3 share does not depend on how ties are ordered
    return len(counts), sum(ordered), sum(ordered[:3])


def apply_event(
    item: tuple | None,
    *,
    event_type: str,
    actor_login: str | None,
    is_bot: bool,
    author: str | None,
    opened_ms: int,
    action_ms: int,
) -> tuple[int, str, int, int]:
    """Fold one event into an item's state: (opened_ms, author, open_seen, first_response_ms).

    The opening event marks the item as counted (`open_seen`). A reply is the first response if it comes from a
    non-bot who is not the item's author (case-insensitive) and is not before the item was opened. Every event
    carries the item's author and opening time, so replies that arrive before the opening event still work, and
    repeated or reordered events give the same state.
    """
    opened, known_author, open_seen, first = item if item else (opened_ms, author or "", 0, NO_RESPONSE)
    opened = min(opened, opened_ms)
    known_author = known_author or author or ""
    if event_type in OPEN_TYPES:
        open_seen = 1
    elif (
        event_type in REPLY_TYPES
        and not is_bot
        and known_author
        and action_ms >= opened
        and (actor_login or "").lower() != known_author.lower()
        and (first == NO_RESPONSE or action_ms < first)
    ):
        first = action_ms
    return opened, known_author, open_seen, first


def response_summary(items: list[tuple], now_ms: int) -> dict | None:
    """Items of one (repo, opened-week, item type) -> indicator 3 counts. None if no item has been seen opening.

    Follow-up is measured up to `now_ms` (the streaming watermark): answered / unanswered (7+ days, no response) /
    not_yet_eligible (less than 7 days). The fraction answered within 7 days is over eligible items only.
    """
    counted = [i for i in items if i[2]]
    if not counted:
        return None
    answered = [i for i in counted if i[3] != NO_RESPONSE]
    eligible = [i for i in counted if now_ms - i[0] >= FOLLOW_UP_MS]
    eligible_fast = [i for i in eligible if i[3] != NO_RESPONSE and i[3] - i[0] <= FOLLOW_UP_MS]
    unanswered = [i for i in eligible if i[3] == NO_RESPONSE]
    seconds = [(i[3] - i[0]) / 1000 for i in answered]
    return {
        "items_opened": len(counted),
        "answered": len(answered),
        "unanswered": len(unanswered),
        "not_yet_eligible": len(counted) - len(answered) - len(unanswered),
        "median_response_seconds": statistics.median(seconds) if seconds else float("nan"),
        "answered_within_7d_frac": len(eligible_fast) / len(eligible) if eligible else float("nan"),
    }
