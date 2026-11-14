"""The three indicators, computed in batch straight from the definitions in PROJECT_PLAN.md section 2.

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


def _midnight(day: date):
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
        ~F.col("is_bot") & (F.col("action_at") >= _midnight(start)) & (F.col("action_at") < _midnight(end_excl))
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
    start_ts, end_ts = _midnight(start), _midnight(end + timedelta(days=1))
    key = ["repo_id", "item_type", "item_number"]

    opened = (
        events.filter(F.col("event_type").isin("PullRequestEvent", "IssuesEvent"))
        .groupBy(*key)
        .agg(F.min("action_at").alias("opened_at"), F.max("item_author_login").alias("item_author"))
        .filter((F.col("opened_at") >= start_ts) & (F.col("opened_at") < end_ts))
    )
    replies = events.filter(
        F.col("event_type").isin("IssueCommentEvent", "PullRequestReviewEvent", "PullRequestReviewCommentEvent")
        & ~F.col("is_bot")
    ).select(*key, F.col("actor_login").alias("replier"), F.col("action_at").alias("reply_at"))

    first_reply = (
        opened.join(replies, key)
        .filter(F.lower(F.col("replier")) != F.lower(F.col("item_author")))
        .filter(F.col("reply_at") >= F.col("opened_at"))
        .groupBy(*key)
        .agg(F.min("reply_at").alias("first_response_at"))
    )

    items = (
        opened.join(first_reply, key, "left")
        .withColumn("week_start", _week_start(F.col("opened_at")))
        .withColumn("response_s", F.unix_timestamp("first_response_at") - F.unix_timestamp("opened_at"))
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
