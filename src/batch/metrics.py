"""The three indicators, computed in batch straight from the definitions in docs/metrics.md section 1.

Written independently of the streaming code on purpose: the batch job is the answer key the streaming results are
compared against. Only plumbing (parsing, bot rule) is shared, never this metric math.

Inputs are the flat events from `src.common.events.parse_events`. Weeks are UTC weeks starting Monday
(Spark's date_trunc('week') is Monday-based).
"""

from datetime import date, datetime, timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

SEVEN_DAYS_S = 7 * 24 * 3600


def monday_of(day: date) -> date:
    return day - timedelta(days=day.weekday())


def weeks_between(start: date, end: date) -> list[date]:
    """Mondays of every week touched by [start, end] (both days inclusive)."""
    weeks, current = [], monday_of(start)
    while current <= end:
        weeks.append(current)
        current += timedelta(days=7)
    return weeks


def midnight(day: date):
    """Midnight UTC at the start of `day`, as a Spark timestamp literal."""
    return F.lit(datetime(day.year, day.month, day.day)).cast("timestamp")


def _week_start(column):
    return F.to_date(F.date_trunc("week", column))


def weekly_activity(
    events: DataFrame, cohort: DataFrame, start: date, end: date, low_volume_min: int
) -> DataFrame:
    """Indicators 1 and 2 per (repo, week): active contributors, total actions, top-3 share.

    Every cohort repo gets a row for every week in the range, so a week with no activity shows up as zeros
    (top3_share stays NULL = "unavailable") instead of silently missing. Bots are excluded.
    A week is `final` only if the data range covers the whole week, otherwise `provisional`.
    """
    end_excl = end + timedelta(days=1)
    human = events.filter(
        ~F.col("is_bot") & (F.col("action_at") >= midnight(start)) & (F.col("action_at") < midnight(end_excl))
    ).withColumn("week_start", _week_start(F.col("action_at")))

    per_actor = human.groupBy("repo_id", "week_start", "actor_login").agg(F.count(F.lit(1)).alias("n"))
    # ties on the action count are broken by login, so results are deterministic (the share does not depend on it)
    rank = Window.partitionBy("repo_id", "week_start").orderBy(F.col("n").desc(), F.col("actor_login").asc())
    per_week = (
        per_actor.withColumn("rk", F.row_number().over(rank))
        .groupBy("repo_id", "week_start")
        .agg(
            F.sum("n").alias("total_actions"),
            F.count(F.lit(1)).alias("active_contributors"),
            F.sum(F.when(F.col("rk") <= 3, F.col("n")).otherwise(0)).alias("top3_actions"),
        )
    )

    spark = SparkSession.getActiveSession()
    grid = cohort.select("repo_id").distinct().crossJoin(
        spark.createDataFrame([(w,) for w in weeks_between(start, end)], "week_start date")
    )
    last_final_week = end_excl - timedelta(days=7)
    return (
        grid.join(per_week, ["repo_id", "week_start"], "left")
        .fillna(0, ["total_actions", "active_contributors", "top3_actions"])
        .select(
            "repo_id",
            "week_start",
            F.col("active_contributors").cast("int").alias("active_contributors"),
            F.col("total_actions").cast("int").alias("total_actions"),
            F.col("top3_actions").cast("int").alias("top3_actions"),
            F.when(F.col("total_actions") > 0, F.col("top3_actions") / F.col("total_actions")).alias("top3_share"),
            (F.col("total_actions") < low_volume_min).alias("low_volume"),
            F.when(
                (F.col("week_start") >= F.lit(start)) & (F.col("week_start") <= F.lit(last_final_week)), "final"
            )
            .otherwise("provisional")
            .alias("status"),
        )
    )


ITEM_KEY = ["repo_id", "item_type", "item_number"]


def _opened_items(events: DataFrame) -> DataFrame:
    """One row per issue or PR with its opening time and author, from the opening events."""
    return (
        events.filter(F.col("event_type").isin("PullRequestEvent", "IssuesEvent"))
        .groupBy(*ITEM_KEY)
        .agg(F.min("action_at").alias("opened_at"), F.max("item_author_login").alias("item_author"))
    )


def _human_replies(events: DataFrame) -> DataFrame:
    """Every comment, review or inline review comment by a non-bot: (item key, replier, reply_at)."""
    return events.filter(
        F.col("event_type").isin("IssueCommentEvent", "PullRequestReviewEvent", "PullRequestReviewCommentEvent")
        & ~F.col("is_bot")
    ).select(*ITEM_KEY, F.col("actor_login").alias("replier"), F.col("action_at").alias("reply_at"))


def _earliest_reply(items: DataFrame, replies: DataFrame, column: str) -> DataFrame:
    """The first-response rule, in one place: the earliest reply by someone other than the item's author (compared
    case-insensitively), not before the item was opened. `items` needs opened_at and item_author."""
    return (
        items.join(replies, ITEM_KEY)
        .filter(F.lower(F.col("replier")) != F.lower(F.col("item_author")))
        .filter(F.col("reply_at") >= F.col("opened_at"))
        .groupBy(*ITEM_KEY)
        .agg(F.min("reply_at").alias(column))
    )


def first_responses(events: DataFrame, opened_from=None, opened_before=None) -> DataFrame:
    """One row per issue or PR whose opening event is in [opened_from, opened_before) (either bound may be None).

    Columns: repo_id, item_type, item_number, opened_at, item_author, first_response_at, response_s. The first response
    is the earliest comment, review or inline review comment by someone who is neither the item's author nor a bot
    (NULL, with response_s NULL, when there is none). The one place this rule lives, used by the weekly and lifetime
    metrics alike.
    """
    opened = _opened_items(events)
    if opened_from is not None:
        opened = opened.filter(F.col("opened_at") >= opened_from)
    if opened_before is not None:
        opened = opened.filter(F.col("opened_at") < opened_before)
    first_reply = _earliest_reply(opened, _human_replies(events), "first_response_at")
    return opened.join(first_reply, ITEM_KEY, "left").withColumn(
        "response_s", F.unix_timestamp("first_response_at") - F.unix_timestamp("opened_at")
    )


def response_metrics(events: DataFrame, start: date, end: date) -> DataFrame:
    """Indicator 3 per (repo, week the items were opened, item type).

    An item is an issue or PR whose opening event is inside [start, end]. Its first response is the earliest
    comment, review or inline review comment by someone who is neither the item's author nor a bot.
    Follow-up time is measured to the end of the data range:
      answered          has a first response
      unanswered        no response and at least 7 days of follow-up
      not_yet_eligible  no response and less than 7 days of follow-up
    items_opened = answered + unanswered + not_yet_eligible.
    answered_within_7d_frac is taken over items with at least 7 days of follow-up only.
    """
    start_ts, end_ts = midnight(start), midnight(end + timedelta(days=1))
    items = (
        first_responses(events, start_ts, end_ts)
        .withColumn("week_start", _week_start(F.col("opened_at")))
        .withColumn("eligible", (F.unix_timestamp(end_ts) - F.unix_timestamp("opened_at")) >= SEVEN_DAYS_S)
        .withColumn("answered", F.col("first_response_at").isNotNull())
    )

    def count_where(condition):
        return F.sum(F.when(condition, 1).otherwise(0))

    # final only once every item of the week has had its 7 days of follow-up (week end + 7 days <= data end)
    last_final_week = end + timedelta(days=1) - timedelta(days=14)
    return (
        items.groupBy("repo_id", "week_start", "item_type")
        .agg(
            F.count(F.lit(1)).cast("int").alias("items_opened"),
            count_where(F.col("answered")).cast("int").alias("answered"),
            count_where(~F.col("answered") & F.col("eligible")).cast("int").alias("unanswered"),
            count_where(~F.col("answered") & ~F.col("eligible")).cast("int").alias("not_yet_eligible"),
            F.expr("percentile(response_s, 0.5)").alias("median_response_seconds"),
            count_where(F.col("eligible")).alias("_eligible"),
            count_where(F.col("eligible") & F.col("answered") & (F.col("response_s") <= SEVEN_DAYS_S)).alias(
                "_eligible_fast"
            ),
        )
        .select(
            "repo_id",
            "week_start",
            "item_type",
            "items_opened",
            "answered",
            "unanswered",
            "not_yet_eligible",
            "median_response_seconds",
            F.when(F.col("_eligible") > 0, F.col("_eligible_fast") / F.col("_eligible")).alias(
                "answered_within_7d_frac"
            ),
            F.when(
                (F.col("week_start") >= F.lit(start)) & (F.col("week_start") <= F.lit(last_final_week)), "final"
            )
            .otherwise("provisional")
            .alias("status"),
        )
    )


# ---- Lifetime aggregates (Historical page, built by src/batch/lifetime.py) ----
#
# The state is two small tables that grow as weeks finish, so a run only reads the newest events:
#   actor_weeks  (repo_id, actor_login, week_start, actions)   human actions per repo, person and UTC week
#   items        (repo_id, item_type, item_number, opened_at, item_author, first_response_at)
# Everything on the page is derived from those two. `repo_lifetime(events)` computes the state from scratch and is the
# answer key the incremental path (`merge_actor_weeks`, `merge_items`, one window of events at a time) must equal.

ACTOR_WEEKS_SCHEMA = "repo_id long, actor_login string, week_start date, actions long"
ITEMS_SCHEMA = (
    "repo_id long, item_type string, item_number long, opened_at timestamp, item_author string, "
    "first_response_at timestamp"
)
ACTOR_WEEKS_SCHEMA_COLUMNS = [c.split()[0] for c in ACTOR_WEEKS_SCHEMA.split(", ")]
ITEMS_SCHEMA_COLUMNS = [c.split()[0] for c in ITEMS_SCHEMA.split(", ")]
ACTOR_WEEK_KEY = ["repo_id", "actor_login", "week_start"]


def empty_actor_weeks(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame([], ACTOR_WEEKS_SCHEMA)


def empty_items(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame([], ITEMS_SCHEMA)


def actor_week_counts(events: DataFrame) -> DataFrame:
    """Human actions per (repo, person, UTC week) in `events`."""
    return (
        events.filter(~F.col("is_bot") & F.col("actor_login").isNotNull())
        .groupBy("repo_id", "actor_login", _week_start(F.col("action_at")).alias("week_start"))
        .agg(F.count(F.lit(1)).alias("actions"))
    )


def merge_actor_weeks(state: DataFrame, delta: DataFrame) -> DataFrame:
    """The state after adding one window of counts. Counts of the same key add up."""
    return state.unionByName(delta).groupBy(*ACTOR_WEEK_KEY).agg(F.sum("actions").alias("actions"))


def merge_items(state: DataFrame, window: DataFrame) -> DataFrame:
    """Full updated rows for every item the window touches: opened in it, or replied to in it.

    An item opened in the window enters the state. A reply updates the item's first response (the earliest
    non-bot reply by someone other than the author, not before the item was opened), also when the item was opened
    in an earlier window. Replies to items we never saw opened are ignored, as in the batch rule.
    """
    opens = (
        _opened_items(window)
        .withColumn("first_response_at", F.lit(None).cast("timestamp"))
        .select(*ITEMS_SCHEMA_COLUMNS)
    )
    replies = _human_replies(window)
    touched = opens.select(*ITEM_KEY).unionByName(replies.select(*ITEM_KEY)).distinct()
    known = (
        state.join(touched, ITEM_KEY, "left_semi")
        .unionByName(opens)
        .groupBy(*ITEM_KEY)
        .agg(
            F.min("opened_at").alias("opened_at"),
            F.max("item_author").alias("item_author"),
            F.min("first_response_at").alias("first_response_at"),
        )
    )
    first_new = _earliest_reply(known, replies, "new_response_at")
    return (
        known.join(first_new, ITEM_KEY, "left")
        .withColumn("first_response_at", F.least("first_response_at", "new_response_at"))  # least() skips nulls
        .select(*ITEMS_SCHEMA_COLUMNS)
    )


def week_totals_from_state(actor_weeks: DataFrame) -> DataFrame:
    """Per UTC week across the whole cohort: human actions, unique contributors and repos with activity."""
    return actor_weeks.groupBy("week_start").agg(
        F.sum("actions").alias("actions"),
        F.countDistinct("actor_login").alias("contributors"),
        F.countDistinct("repo_id").alias("active_repos"),
    )


def cohort_totals_from_state(actor_weeks: DataFrame) -> DataFrame:
    """One row: human actions, unique contributors and active repos over everything in the state."""
    return actor_weeks.agg(
        F.sum("actions").alias("actions"),
        F.countDistinct("actor_login").alias("contributors"),
        F.countDistinct("repo_id").alias("repos"),
    )


def lifetime_from_state(actor_weeks: DataFrame, items: DataFrame) -> DataFrame:
    """One row per repo with human activity, over everything in the state.

    contributors: distinct humans over the whole period (a person active in several weeks counts once).
    top3_share: actions by the three most active humans over the whole period / all actions.
    active_weeks: weeks with at least one human action. peak: most contributors in any single week.
    pr_median / issue_median: median seconds to first human response over answered items (same rule as weekly).
    """
    per_actor = actor_weeks.groupBy("repo_id", "actor_login").agg(F.sum("actions").alias("n"))
    rank = Window.partitionBy("repo_id").orderBy(F.col("n").desc(), F.col("actor_login").asc())
    life = (
        per_actor.withColumn("rk", F.row_number().over(rank))
        .groupBy("repo_id")
        .agg(
            F.sum("n").alias("actions"),
            F.count(F.lit(1)).alias("contributors"),
            F.sum(F.when(F.col("rk") <= 3, F.col("n")).otherwise(0)).alias("top3_actions"),
        )
    )
    weekly = (
        actor_weeks.groupBy("repo_id", "week_start")
        .agg(F.count(F.lit(1)).alias("c"))
        .groupBy("repo_id")
        .agg(F.count(F.lit(1)).alias("active_weeks"), F.max("c").alias("peak"))
    )
    medians = (
        items.filter(F.col("first_response_at").isNotNull())
        .withColumn("response_s", F.unix_timestamp("first_response_at") - F.unix_timestamp("opened_at"))
        .groupBy("repo_id")
        .agg(
            F.expr("percentile(CASE WHEN item_type = 'pr' THEN response_s END, 0.5)").alias("pr_median"),
            F.expr("percentile(CASE WHEN item_type = 'issue' THEN response_s END, 0.5)").alias("issue_median"),
        )
    )
    return (
        life.join(weekly, "repo_id")
        .join(medians, "repo_id", "left")
        .select(
            "repo_id",
            F.col("actions").cast("int").alias("actions"),
            F.col("contributors").cast("int").alias("contributors"),
            (F.col("top3_actions") / F.col("actions")).alias("top3_share"),
            F.col("active_weeks").cast("int").alias("active_weeks"),
            F.col("peak").cast("int").alias("peak"),
            F.col("pr_median"),
            F.col("issue_median"),
        )
    )


# ---- The same aggregates from the events directly (full recompute, the answer key) ----


def _before(events: DataFrame, through: date | None) -> DataFrame:
    return events if through is None else events.filter(F.col("action_at") < midnight(through))


def _items_from_events(events: DataFrame) -> DataFrame:
    return first_responses(events).select(*ITEMS_SCHEMA_COLUMNS)


def cohort_week_totals(events: DataFrame, through: date | None = None) -> DataFrame:
    return week_totals_from_state(actor_week_counts(_before(events, through)))


def cohort_totals(events: DataFrame, through: date | None = None) -> DataFrame:
    return cohort_totals_from_state(actor_week_counts(_before(events, through)))


def repo_lifetime(events: DataFrame, through: date | None = None) -> DataFrame:
    """One row per repo with human activity, over all events before `through` (None = all)."""
    events = _before(events, through)
    return lifetime_from_state(actor_week_counts(events), _items_from_events(events))
