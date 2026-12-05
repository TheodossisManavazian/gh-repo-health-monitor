"""Parsing raw GH Archive events (the JSON lines in S3 raw/) into the flat event schema in docs/data_model.md section 2.

Shared plumbing: both the batch job and the streaming app start from `parse_events`. The metric math is NOT in here.
"""

from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

QUALIFYING_TYPES = (
    "PullRequestEvent",
    "IssuesEvent",
    "IssueCommentEvent",
    "PullRequestReviewEvent",
    "PullRequestReviewCommentEvent",
)

_user = StructType([StructField("login", StringType())])

# Only the fields we use. Spark skips everything else in the (large) JSON lines.
EVENT_SCHEMA = StructType(
    [
        StructField("id", StringType()),
        StructField("type", StringType()),
        StructField("actor", StructType([StructField("id", LongType()), StructField("login", StringType())])),
        StructField("repo", StructType([StructField("id", LongType()), StructField("name", StringType())])),
        StructField("created_at", StringType()),
        StructField(
            "payload",
            StructType(
                [
                    StructField("action", StringType()),
                    StructField(
                        "issue",
                        StructType(
                            [
                                StructField("number", LongType()),
                                StructField("user", _user),
                                StructField("created_at", StringType()),
                                # present only when the "issue" is really a pull request
                                StructField("pull_request", StructType([StructField("url", StringType())])),
                            ]
                        ),
                    ),
                    StructField(
                        "pull_request",
                        StructType(
                            [
                                StructField("number", LongType()),
                                StructField("user", _user),
                                StructField("created_at", StringType()),
                            ]
                        ),
                    ),
                    StructField("comment", StructType([StructField("created_at", StringType())])),
                    StructField("review", StructType([StructField("submitted_at", StringType())])),
                ]
            ),
        ),
    ]
)


def input_paths(base: str, start: date, end: date) -> list[str]:
    """One glob per UTC day, matching what `make ingest` writes: raw/year=/month=/day=/hour=HH.json.gz"""
    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    return [f"{base}year={d:%Y}/month={d:%m}/day={d:%d}/hour=*.json.gz" for d in days]


def _ts(column):
    return F.try_to_timestamp(column)


BOTS_FILE = Path(__file__).with_name("bots.txt")


def load_bots(path: Path = BOTS_FILE) -> list[str]:
    """Logins from the reviewed exclusion list (one per line, # comments), lower-cased and sorted."""
    names = {line.strip().lower() for line in path.read_text().splitlines()}
    return sorted(n for n in names if n and not n.startswith("#"))


BOT_LOGINS = load_bots()


def is_bot(login):
    """Bot rule: the login ends in [bot], or it is on the reviewed list in src/common/bots.txt."""
    lowered = F.lower(login)
    return F.coalesce(lowered.endswith("[bot]") | lowered.isin(BOT_LOGINS), F.lit(False))


def flatten_events(raw: DataFrame) -> DataFrame:
    """Raw events (read with EVENT_SCHEMA) -> qualifying events with the flat data-model columns. Works on batch and
    streaming DataFrames. Does NOT deduplicate: `parse_events` does that for batch, the streaming app does it per key.

    Qualifying = opened PRs, opened issues, and created comments / reviews / inline review comments.
    Times use the payload timestamps (the action's own time), not the event's top-level created_at.
    Item key is (repo_id, item_number): PR and issue ids differ between event kinds, numbers do not.
    """
    kind = F.col("type")
    action = F.col("payload.action")
    qualifying = ((kind.isin("PullRequestEvent", "IssuesEvent")) & (action == "opened")) | (
        kind.isin("IssueCommentEvent", "PullRequestReviewEvent", "PullRequestReviewCommentEvent")
        & (action == "created")
    )

    issue_based = kind.isin("IssuesEvent", "IssueCommentEvent")  # the item lives under payload.issue
    on_pull_request = F.col("payload.issue.pull_request.url").isNotNull()
    item_type = (
        F.when(kind == "IssuesEvent", "issue")
        .when(kind == "IssueCommentEvent", F.when(on_pull_request, "pr").otherwise("issue"))
        .otherwise("pr")
    )
    action_at = (
        F.when(kind == "PullRequestEvent", _ts(F.col("payload.pull_request.created_at")))
        .when(kind == "IssuesEvent", _ts(F.col("payload.issue.created_at")))
        .when(kind.isin("IssueCommentEvent", "PullRequestReviewCommentEvent"), _ts(F.col("payload.comment.created_at")))
        .when(kind == "PullRequestReviewEvent", _ts(F.col("payload.review.submitted_at")))
    )

    flat = raw.filter(qualifying).select(
        F.col("id").alias("event_id"),
        kind.alias("event_type"),
        F.col("repo.id").alias("repo_id"),
        F.col("repo.name").alias("repo_name"),
        F.col("actor.id").alias("actor_id"),
        F.col("actor.login").alias("actor_login"),
        is_bot(F.col("actor.login")).alias("is_bot"),
        action.alias("action"),
        item_type.alias("item_type"),
        F.when(issue_based, F.col("payload.issue.number"))
        .otherwise(F.col("payload.pull_request.number"))
        .alias("item_number"),
        F.when(issue_based, F.col("payload.issue.user.login"))
        .otherwise(F.col("payload.pull_request.user.login"))
        .alias("item_author_login"),
        F.when(issue_based, _ts(F.col("payload.issue.created_at")))
        .otherwise(_ts(F.col("payload.pull_request.created_at")))
        .alias("item_opened_at"),
        action_at.alias("action_at"),
        _ts(F.col("created_at")).alias("event_created_at"),
        F.input_file_name().alias("source_file"),
    )
    return flat.filter(F.col("action_at").isNotNull())


def parse_events(raw: DataFrame) -> DataFrame:
    """Batch entry point: `flatten_events` plus a global dedupe on the GH Archive event id."""
    return flatten_events(raw).dropDuplicates(["event_id"])
