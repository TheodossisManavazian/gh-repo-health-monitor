"""The three indicators checked against hand-computed answers on a small synthetic dataset.

Range: 2023-10-30 (a Monday) .. 2023-11-12, so two full UTC weeks, data ends 2023-11-13 00:00.
"""

import json
from datetime import date, datetime
from itertools import pairwise

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.batch.metrics import (
    ACTOR_WEEKS_SCHEMA,
    ITEM_KEY,
    ITEMS_SCHEMA,
    actor_week_counts,
    cohort_totals,
    cohort_totals_from_state,
    cohort_week_totals,
    empty_actor_weeks,
    empty_items,
    lifetime_from_state,
    merge_actor_weeks,
    merge_items,
    monday_of,
    repo_lifetime,
    response_metrics,
    week_totals_from_state,
    weekly_activity,
    weeks_between,
)
from src.common.events import EVENT_SCHEMA, is_bot, parse_events

START, END = date(2023, 10, 30), date(2023, 11, 12)
WEEK1, WEEK2 = date(2023, 10, 30), date(2023, 11, 6)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def issue_event(event_id, kind, repo, actor, number, opened, at, *, pr=False, author, action="created", state=None):
    """Build one raw event shaped like GH Archive. `at` is the time of the action itself."""
    payload = {"action": action}
    if kind == "IssuesEvent":
        payload["issue"] = {"number": number, "user": {"login": author}, "created_at": opened}
    elif kind == "IssueCommentEvent":
        issue = {"number": number, "user": {"login": author}, "created_at": opened}
        if pr:
            issue["pull_request"] = {"url": f"https://api.github.com/repos/o/r/pulls/{number}"}
        payload["issue"] = issue
        payload["comment"] = {"created_at": at}
    elif kind == "PullRequestEvent":
        payload["pull_request"] = {"number": number, "user": {"login": author}, "created_at": opened}
    elif kind == "PullRequestReviewEvent":
        payload["pull_request"] = {"number": number, "user": {"login": author}, "created_at": opened}
        payload["review"] = {"submitted_at": at}
    return {
        "id": event_id,
        "type": kind,
        "actor": {"id": sum(map(ord, actor)), "login": actor},
        "repo": {"id": repo, "name": f"org/repo{repo}"},
        "payload": payload,
        "created_at": at,
    }


def build_events():
    return [
        # PR #1: opened by alice, answered by bob after 2h, later reviewed by carol
        issue_event("e1", "PullRequestEvent", 1, "alice", 1, "2023-10-31T10:00:00Z", "2023-10-31T10:00:00Z", author="alice", action="opened"),
        issue_event("e2", "IssueCommentEvent", 1, "bob", 1, "2023-10-31T10:00:00Z", "2023-10-31T12:00:00Z", pr=True, author="alice"),
        issue_event("e3", "PullRequestReviewEvent", 1, "carol", 1, "2023-10-31T10:00:00Z", "2023-11-01T09:00:00Z", author="alice"),
        # issue #2: opened by dave, only a self-reply and a bot reply -> unanswered
        issue_event("e4", "IssuesEvent", 1, "dave", 2, "2023-10-31T09:00:00Z", "2023-10-31T09:00:00Z", author="dave", action="opened"),
        issue_event("e5", "IssueCommentEvent", 1, "dave", 2, "2023-10-31T09:00:00Z", "2023-10-31T10:00:00Z", author="dave"),
        issue_event("e6", "IssueCommentEvent", 1, "ci[bot]", 2, "2023-10-31T09:00:00Z", "2023-10-31T11:00:00Z", author="dave"),
        # issue #3: opened by erin on Nov 10, no reply yet, only 3 days of follow-up -> not yet eligible
        issue_event("e7", "IssuesEvent", 1, "erin", 3, "2023-11-10T08:00:00Z", "2023-11-10T08:00:00Z", author="erin", action="opened"),
        # PR #4: opened by frank, first response 8 days later by gina (answered, but not within 7 days)
        issue_event("e8", "PullRequestEvent", 1, "frank", 4, "2023-10-31T08:00:00Z", "2023-10-31T08:00:00Z", author="frank", action="opened"),
        issue_event("e9", "IssueCommentEvent", 1, "gina", 4, "2023-10-31T08:00:00Z", "2023-11-08T08:00:00Z", pr=True, author="frank"),
        # exact duplicate of e2 (same event id) must be counted once
        issue_event("e2", "IssueCommentEvent", 1, "bob", 1, "2023-10-31T10:00:00Z", "2023-10-31T12:00:00Z", pr=True, author="alice"),
        # a non-qualifying event type and a non-qualifying action are ignored
        {"id": "e10", "type": "WatchEvent", "actor": {"id": 1, "login": "zed"}, "repo": {"id": 1, "name": "org/repo1"}, "payload": {"action": "started"}, "created_at": "2023-10-31T10:00:00Z"},
        issue_event("e11", "IssuesEvent", 1, "dave", 2, "2023-10-31T09:00:00Z", "2023-11-01T09:00:00Z", author="dave", action="closed"),
    ]


@pytest.fixture(scope="module")
def parsed(spark, tmp_path_factory):
    path = tmp_path_factory.mktemp("raw") / "events.jsonl"
    path.write_text("\n".join(json.dumps(e) for e in build_events()) + "\n")
    return parse_events(spark.read.schema(EVENT_SCHEMA).json(str(path))).cache()


@pytest.fixture(scope="module")
def cohort(spark):
    return spark.createDataFrame([(1, "org/repo1"), (2, "org/repo2")], "repo_id long, repo_name string")


def rows(df, *keys):
    return {tuple(r[k] for k in keys): r.asDict() for r in df.collect()}


def test_week_helpers():
    assert monday_of(date(2023, 11, 1)) == date(2023, 10, 30)  # a Wednesday
    assert weeks_between(START, END) == [WEEK1, WEEK2]


def test_parse_keeps_qualifying_events_dedupes_and_uses_payload_times(parsed):
    ids = {r.event_id for r in parsed.collect()}
    assert ids == {"e1", "e2", "e3", "e4", "e5", "e6", "e7", "e8", "e9"}  # no watch event, no "closed", e2 once
    by_id = rows(parsed, "event_id")
    assert by_id[("e2",)]["item_type"] == "pr"  # comment on a PR, detected via issue.pull_request
    assert by_id[("e5",)]["item_type"] == "issue"
    assert by_id[("e6",)]["is_bot"] is True
    assert by_id[("e2",)]["item_number"] == 1 and by_id[("e2",)]["item_author_login"] == "alice"


def test_weekly_activity(spark, parsed, cohort):
    got = rows(weekly_activity(parsed, cohort, START, END, low_volume_min=3), "repo_id", "week_start")
    w1 = got[(1, WEEK1)]
    # human actions in week 1: alice(open), bob, carol, dave(open), dave(self comment), frank(open) = 6. Bot excluded.
    assert (w1["total_actions"], w1["active_contributors"]) == (6, 5)
    assert w1["top3_actions"] == 4  # dave 2 + two of the 1-action accounts
    assert w1["top3_share"] == pytest.approx(4 / 6)
    assert w1["status"] == "final" and w1["low_volume"] is False
    w2 = got[(1, WEEK2)]  # erin (open) and gina (reply)
    assert (w2["total_actions"], w2["active_contributors"], w2["top3_actions"]) == (2, 2, 2)
    assert w2["top3_share"] == pytest.approx(1.0)
    assert w2["low_volume"] is True  # 2 < 3
    # a cohort repo with no events still gets a row per week, with the share "unavailable" (NULL)
    empty = got[(2, WEEK1)]
    assert (empty["total_actions"], empty["active_contributors"], empty["top3_share"]) == (0, 0, None)


def test_partial_weeks_are_provisional(spark, parsed, cohort):
    # data range ends Wednesday Nov 1: the week of Oct 30 is not fully covered yet
    got = rows(weekly_activity(parsed, cohort, date(2023, 10, 30), date(2023, 11, 1), 3), "repo_id", "week_start")
    assert got[(1, WEEK1)]["status"] == "provisional"


def test_response_metrics(spark, parsed):
    got = rows(response_metrics(parsed, START, END), "repo_id", "week_start", "item_type")

    prs = got[(1, WEEK1, "pr")]  # PR #1 answered after 2h, PR #4 after 8 days
    assert (prs["items_opened"], prs["answered"], prs["unanswered"], prs["not_yet_eligible"]) == (2, 2, 0, 0)
    assert prs["median_response_seconds"] == pytest.approx((2 * 3600 + 8 * 86400) / 2)
    assert prs["answered_within_7d_frac"] == pytest.approx(0.5)
    assert prs["status"] == "final"

    issues = got[(1, WEEK1, "issue")]  # issue #2: self-reply and bot reply do not count
    assert (issues["items_opened"], issues["answered"], issues["unanswered"], issues["not_yet_eligible"]) == (1, 0, 1, 0)
    assert issues["median_response_seconds"] is None
    assert issues["answered_within_7d_frac"] == pytest.approx(0.0)

    late = got[(1, WEEK2, "issue")]  # issue #3: 3 days of follow-up, no reply yet
    assert (late["items_opened"], late["answered"], late["unanswered"], late["not_yet_eligible"]) == (1, 0, 0, 1)
    assert late["answered_within_7d_frac"] is None  # no item has 7 days of follow-up yet
    assert late["status"] == "provisional"


def test_every_item_is_in_exactly_one_bucket(spark, parsed):
    for r in response_metrics(parsed, START, END).collect():
        assert r["items_opened"] == r["answered"] + r["unanswered"] + r["not_yet_eligible"]


def test_is_bot_rules(spark):
    df = spark.createDataFrame(
        [("dependabot[bot]",), ("K8S-CI-ROBOT",), ("alice",), ("mrbbot",), (None,)], "login string"
    )
    got = {r.login: r.flag for r in df.select("login", is_bot("login").alias("flag")).collect()}
    assert got == {"dependabot[bot]": True, "K8S-CI-ROBOT": True, "alice": False, "mrbbot": False, None: False}


def test_cohort_week_totals_and_totals(spark, parsed):
    got = rows(cohort_week_totals(parsed), "week_start")
    assert (got[(WEEK1,)]["actions"], got[(WEEK1,)]["contributors"], got[(WEEK1,)]["active_repos"]) == (6, 5, 1)
    assert (got[(WEEK2,)]["actions"], got[(WEEK2,)]["contributors"], got[(WEEK2,)]["active_repos"]) == (2, 2, 1)
    total = cohort_totals(parsed).first()  # alice, bob, carol, dave, frank, erin, gina; the bot is not counted
    assert (total["actions"], total["contributors"], total["repos"]) == (8, 7, 1)


def test_repo_lifetime(spark, parsed):
    got = rows(repo_lifetime(parsed), "repo_id")
    assert list(got) == [(1,)]  # repo 2 has no activity, so no row
    r = got[(1,)]
    assert (r["actions"], r["contributors"], r["active_weeks"], r["peak"]) == (8, 7, 2, 5)
    assert r["top3_share"] == pytest.approx(4 / 8)  # dave 2 + two accounts with 1
    assert r["pr_median"] == pytest.approx((2 * 3600 + 8 * 86400) / 2)  # same PR answers as the weekly metrics
    assert r["issue_median"] is None  # both issues are unanswered


def test_lifetime_through_leaves_out_later_events(spark, parsed):
    # cutoff at the start of week 2: erin's issue and gina's reply (Nov 8) do not exist yet
    through = WEEK2
    r = rows(repo_lifetime(parsed, through), "repo_id")[(1,)]
    assert (r["actions"], r["contributors"], r["active_weeks"], r["peak"]) == (6, 5, 1, 5)
    assert r["top3_share"] == pytest.approx(4 / 6)
    assert r["pr_median"] == pytest.approx(2 * 3600)  # PR #4 has no response before the cutoff
    assert list(rows(cohort_week_totals(parsed, through), "week_start")) == [(WEEK1,)]
    assert cohort_totals(parsed, through).first()["contributors"] == 5


def run_incremental(spark, parsed, cuts):
    """Feed the events through the incremental state one window at a time (the way the lifetime job does)."""
    aw, items = empty_actor_weeks(spark), empty_items(spark)
    bounds = [None, *cuts, None]
    for lo, hi in pairwise(bounds):
        window = parsed
        if lo is not None:
            window = window.filter(F.col("action_at") >= F.lit(datetime(lo.year, lo.month, lo.day)))
        if hi is not None:
            window = window.filter(F.col("action_at") < F.lit(datetime(hi.year, hi.month, hi.day)))
        aw_next = merge_actor_weeks(aw, actor_week_counts(window))
        changed = merge_items(items, window)
        items_next = items.join(changed.select(*ITEM_KEY), ITEM_KEY, "left_anti").unionByName(changed)
        # a real run reads the state back from Postgres: cut the query plan here, it would grow with every window
        aw = spark.createDataFrame(aw_next.collect(), ACTOR_WEEKS_SCHEMA)
        items = spark.createDataFrame(items_next.collect(), ITEMS_SCHEMA)
    return aw, items


@pytest.mark.parametrize(
    "cuts",
    [
        [date(2023, 11, 6)],  # at a week boundary
        [date(2023, 11, 1), date(2023, 11, 6), date(2023, 11, 9)],  # mid-week, and the PR #4 reply lands in a later window
        [date(2023, 10, 31), date(2023, 11, 1), date(2023, 11, 2), date(2023, 11, 8), date(2023, 11, 9)],
    ],
)
def test_incremental_state_equals_full_recompute(spark, parsed, cuts):
    aw, items = run_incremental(spark, parsed, cuts)
    got = rows(lifetime_from_state(aw, items), "repo_id")
    want = rows(repo_lifetime(parsed), "repo_id")
    assert got.keys() == want.keys()
    for key, expected in want.items():
        for column, value in expected.items():
            assert got[key][column] == pytest.approx(value), (key, column)
    assert rows(week_totals_from_state(aw), "week_start") == rows(cohort_week_totals(parsed), "week_start")
    assert cohort_totals_from_state(aw).first() == cohort_totals(parsed).first()


def test_first_response_found_in_a_later_window(spark, parsed):
    # PR #4 is opened Oct 31 and answered Nov 8: with a cut between them the state must update the item
    _, items = run_incremental(spark, parsed, [date(2023, 11, 6)])
    pr4 = {r["item_number"]: r for r in items.collect()}[4]
    assert pr4["first_response_at"] is not None
    assert (pr4["first_response_at"] - pr4["opened_at"]).total_seconds() == 8 * 86400
