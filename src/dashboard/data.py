"""Read-only queries for the dashboard. Everything comes from Postgres."""

from datetime import date

import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError

from src.common.settings import load_settings
from src.common.through import NO_LIMIT, finished_through


@st.cache_resource
def _engine():
    return create_engine(load_settings().sqlalchemy_url, pool_pre_ping=True)


def _through_uncached() -> date:
    """End (exclusive) of the newest finished week, see src.common.through."""
    raw = _engine().raw_connection()
    try:
        return finished_through(raw)
    finally:
        raw.close()


@st.cache_data(ttl=5)
def _through() -> date:
    return _through_uncached()


def _query(sql: str, **params) -> pd.DataFrame:
    """Every query can use :through to leave out weeks that are not finished yet (see _through_uncached)."""
    params.setdefault("through", _through())
    with _engine().connect() as conn:
        return pd.read_sql(text(sql), conn, params=params)


def version() -> tuple:
    """Cheap "did the page content change?" marker. Not cached: the live refresh polls it every few seconds.
    With the replay running it changes once per finished week (and again when the lifetime job has written its tables),
    otherwise whenever the pipeline writes."""
    through = _through_uncached()
    stamp = _snapshot("select computed_at from lifetime_meta", ["computed_at"])
    stamp = str(stamp["computed_at"].iloc[0]) if not stamp.empty else ""  # the Historical page changes when this does
    if through != NO_LIMIT:
        return (str(through), stamp)
    row = _query("select max(updated_at) as last_write, count(*) as n from repo_week_metrics").iloc[0]
    return (str(row["last_write"]), int(row["n"]), stamp)


@st.cache_data(ttl=30)
def weeks() -> pd.DataFrame:
    """Every week we have metrics for, newest first, with how much of it is final."""
    df = _query(
        """
        select week_start,
               count(*) filter (where total_actions > 0) as active_repos,
               sum(total_actions) as total_actions,
               bool_and(status = 'final') as all_final
        from repo_week_metrics where week_start < :through group by week_start order by week_start desc
        """
    )
    df["week_start"] = pd.to_datetime(df["week_start"]).dt.date
    return df


@st.cache_data(ttl=30)
def coverage() -> dict:
    row = _query(
        """
        select count(*) as events, min(event_created_at) as first_event, max(event_created_at) as last_event,
               count(distinct date_trunc('day', event_created_at)) as days
        from events where event_created_at < :through
        """
    ).iloc[0]
    return row.to_dict()


@st.cache_data(ttl=30)
def repo_options(week) -> pd.DataFrame:
    """Repos for the picker, busiest first in the chosen week."""
    return _query(
        """
        select r.repo_id, r.repo_name, coalesce(m.total_actions, 0) as total_actions
        from repos r left join repo_week_metrics m on m.repo_id = r.repo_id and m.week_start = :week
        order by coalesce(m.total_actions, 0) desc, r.repo_name
        """,
        week=week,
    )


@st.cache_data(ttl=30)
def overview(week) -> pd.DataFrame:
    """One row per repo for one week: indicators 1 and 2, plus first-response medians for PRs and issues.
    A repo with no row that week had no human activity (the stream only writes repos it saw events for, the batch job
    writes zeros): it is listed as a quiet repo either way."""
    return _query(
        """
        select r.repo_id, r.repo_name,
               coalesce(m.active_contributors, 0) as active_contributors, coalesce(m.total_actions, 0) as total_actions,
               m.top3_share, coalesce(m.low_volume, true) as low_volume, coalesce(m.status, 'final') as status,
               pr.items_opened as pr_items, pr.median_response_seconds as pr_median,
               iss.items_opened as issue_items, iss.median_response_seconds as issue_median
        from repos r
        left join repo_week_metrics m on m.repo_id = r.repo_id and m.week_start = :week
        left join repo_response_metrics pr on pr.repo_id = r.repo_id and pr.week_start = :week and pr.item_type = 'pr'
        left join repo_response_metrics iss on iss.repo_id = r.repo_id and iss.week_start = :week and iss.item_type = 'issue'
        order by m.total_actions desc, r.repo_name
        """,
        week=week,
    )


@st.cache_data(ttl=30)
def repo_weeks(repo_id: int) -> pd.DataFrame:
    df = _query("select * from repo_week_metrics where repo_id = :id and week_start < :through order by week_start", id=repo_id)
    df["week_start"] = pd.to_datetime(df["week_start"])
    return df


@st.cache_data(ttl=30)
def repo_responses(repo_id: int) -> pd.DataFrame:
    df = _query("select * from repo_response_metrics where repo_id = :id and week_start < :through order by week_start", id=repo_id)
    df["week_start"] = pd.to_datetime(df["week_start"])
    return df


@st.cache_data(ttl=30)
def repo_event_types(repo_id: int, week) -> list[str]:
    """Event types seen in the repo in one UTC week, without the "Event" suffix, for the filter."""
    df = _query(
        """
        select distinct event_type from events
        where repo_id = :id and action_at < :through
          and (action_at at time zone 'UTC')::date >= :week and (action_at at time zone 'UTC')::date < :week + 7
        order by 1
        """,
        id=repo_id,
        week=week,
    )
    return [t.removesuffix("Event") for t in df["event_type"]]


@st.cache_data(ttl=30)
def repo_events(repo_id: int, week, event_types: tuple[str, ...] = (), actor: str = "", limit: int = 300) -> pd.DataFrame:
    """The actions behind one UTC week's numbers, newest first. Optional filters: event types (full names) and a contributor search."""
    return _query(
        """
        select action_at, event_type, actor_login, is_bot, item_type, item_number, repo_name
        from events
        where repo_id = :id and action_at < :through
          and (action_at at time zone 'UTC')::date >= :week and (action_at at time zone 'UTC')::date < :week + 7
          and (cardinality(cast(:types as text[])) = 0 or event_type = any(cast(:types as text[])))
          and (cast(:actor as text) = '' or actor_login ilike '%' || cast(:actor as text) || '%')
        order by action_at desc limit :limit
        """,
        id=repo_id,
        week=week,
        types=list(event_types),
        actor=actor,
        limit=limit,
    )


@st.cache_data(ttl=30)
def cohort_matrix() -> pd.DataFrame:
    """Total actions for every repo and week (for the cohort heatmap)."""
    df = _query(
        """
        select r.repo_name, m.week_start, m.total_actions
        from repo_week_metrics m join repos r on r.repo_id = m.repo_id
        where m.week_start < :through
        """
    )
    df["week_start"] = pd.to_datetime(df["week_start"])
    return df


@st.cache_data(ttl=30)
def repo_hour_counts(repo_id: int, week) -> pd.DataFrame:
    """Human actions by ISO weekday (1 = Monday) and UTC hour, in one UTC week."""
    return _query(
        """
        select extract(isodow from action_at at time zone 'UTC')::int as dow,
               extract(hour from action_at at time zone 'UTC')::int as hr,
               count(*) as n
        from events
        where repo_id = :id and not is_bot and action_at < :through
          and (action_at at time zone 'UTC')::date >= :week and (action_at at time zone 'UTC')::date < :week + 7
        group by 1, 2
        """,
        id=repo_id,
        week=week,
    )


@st.cache_data(ttl=30)
def repo_days(repo_id: int, week) -> pd.DataFrame:
    """Human actions and distinct contributors for each of the 7 UTC days of one week (zeros for quiet days)."""
    df = _query(
        """
        select d::date as day, count(e.action_at) as actions, count(distinct e.actor_login) as contributors
        from generate_series(cast(:week as date), cast(:week as date) + 6, interval '1 day') d
        left join events e
          on e.repo_id = :id and not e.is_bot and e.actor_login is not null and e.action_at < :through
         and (e.action_at at time zone 'UTC')::date = d::date
        group by 1 order by 1
        """,
        id=repo_id,
        week=week,
    )
    df["day"] = pd.to_datetime(df["day"])
    return df


@st.cache_data(ttl=30)
def repo_actor_counts(repo_id: int, week) -> pd.DataFrame:
    """Human actions per contributor in one UTC week, most active first."""
    return _query(
        """
        select actor_login, count(*) as n
        from events
        where repo_id = :id and not is_bot
          and (action_at at time zone 'UTC')::date >= :week
          and (action_at at time zone 'UTC')::date < :week + 7
        group by actor_login order by n desc, actor_login
        """,
        id=repo_id,
        week=week,
    )


@st.cache_data(ttl=30)
def repo_response_times(repo_id: int) -> pd.DataFrame:
    """Seconds to the first human response for every answered item, with the week it was opened.

    Same rule as the batch job: the first comment, review or inline review comment by someone who is neither
    the item's author nor a bot. These are the values behind the weekly medians.
    """
    df = _query(
        """
        with opened as (
            select item_type, item_number, min(action_at) as opened_at, max(item_author_login) as author
            from events
            where repo_id = :id and event_type in ('PullRequestEvent', 'IssuesEvent') and action_at < :through
            group by item_type, item_number
        )
        select (date_trunc('week', o.opened_at at time zone 'UTC'))::date as week_start,
               o.item_type,
               extract(epoch from min(e.action_at) - o.opened_at) as seconds
        from opened o
        join events e
          on e.repo_id = :id and e.item_type = o.item_type and e.item_number = o.item_number
         and e.event_type in ('IssueCommentEvent', 'PullRequestReviewEvent', 'PullRequestReviewCommentEvent')
         and not e.is_bot and lower(e.actor_login) <> lower(o.author) and e.action_at >= o.opened_at
         and e.action_at < :through
        group by o.item_type, o.item_number, o.opened_at
        """,
        id=repo_id,
    )
    df["week_start"] = pd.to_datetime(df["week_start"])
    return df


@st.cache_data(ttl=10)
def replay_state() -> dict | None:
    """Where the always-on replay is in simulated time, or None when it has never run (or the table does not exist)."""
    try:
        df = _query("select sim_now, status, seconds_per_hour from replay_state where id = 1")
    except SQLAlchemyError:
        return None
    return None if df.empty else df.iloc[0].to_dict()


def _snapshot(sql: str, columns: list[str], **params) -> pd.DataFrame:
    """Read a lifetime table. Empty (not an error) before the lifetime job has created or filled it."""
    try:
        return _query(sql, **params)
    except (SQLAlchemyError, pd.errors.DatabaseError):  # read_sql re-raises driver errors as its own type
        return pd.DataFrame(columns=columns)


@st.cache_data(ttl=30)
def cohort_history() -> pd.DataFrame:
    """Every finished week across the whole cohort: human actions, unique contributors and active repos, with running totals."""
    df = _snapshot(
        "select week_start, actions, contributors, active_repos from cohort_week_totals order by week_start",
        ["week_start", "actions", "contributors", "active_repos"],
    )
    df["week_start"] = pd.to_datetime(df["week_start"])
    df["cumulative_actions"] = df["actions"].cumsum()
    return df


@st.cache_data(ttl=30)
def lifetime_totals() -> dict:
    """Cohort-wide totals over everything stored so far."""
    df = _snapshot("select actions, contributors, repos from lifetime_meta", ["actions", "contributors", "repos"])
    return df.iloc[0].to_dict() if not df.empty else {"actions": 0, "contributors": 0, "repos": 0}


@st.cache_data(ttl=30)
def repo_lifetime() -> pd.DataFrame:
    """One row per repo over all stored weeks (computed by the lifetime job)."""
    return _snapshot(
        """
        select r.repo_name, l.actions, l.contributors, l.top3_share::float8 as top3_share, l.active_weeks, l.peak,
               l.pr_median::float8 as pr_median, l.issue_median::float8 as issue_median
        from repo_lifetime l join repos r on r.repo_id = l.repo_id
        order by l.actions desc, r.repo_name
        """,
        ["repo_name", "actions", "contributors", "top3_share", "active_weeks", "peak", "pr_median", "issue_median"],
    )


@st.cache_data(ttl=30)
def repo_lifetime_row(repo_id: int) -> pd.Series | None:
    """One repo's all-time row from the lifetime job, or None when it has no human activity (or no job run yet)."""
    df = _snapshot(
        """
        select actions, contributors, top3_share::float8 as top3_share, active_weeks, peak,
               pr_median::float8 as pr_median, issue_median::float8 as issue_median
        from repo_lifetime where repo_id = :id
        """,
        ["actions", "contributors", "top3_share", "active_weeks", "peak", "pr_median", "issue_median"],
        id=repo_id,
    )
    return None if df.empty else df.iloc[0]


@st.cache_data(ttl=30)
def repo_lifetime_weeks(repo_id: int) -> pd.DataFrame:
    """One repo's weeks with human activity: actions, contributors, first-time contributors and running totals."""
    columns = ["week_start", "actions", "contributors", "new_contributors"]
    df = _snapshot(
        """
        with first_week as (
            select actor_login, min(week_start) as first_week from lifetime_actor_weeks where repo_id = :id group by 1
        ), per_week as (
            select week_start, sum(actions)::bigint as actions, count(*) as contributors
            from lifetime_actor_weeks where repo_id = :id group by 1
        ), fresh as (
            select first_week as week_start, count(*) as new_contributors from first_week group by 1
        )
        select w.week_start, w.actions, w.contributors, coalesce(f.new_contributors, 0) as new_contributors
        from per_week w left join fresh f on f.week_start = w.week_start order by w.week_start
        """,
        columns,
        id=repo_id,
    )
    df["week_start"] = pd.to_datetime(df["week_start"])
    df["cumulative_actions"] = df["actions"].cumsum()
    df["cumulative_contributors"] = df["new_contributors"].cumsum()
    return df


@st.cache_data(ttl=30)
def repo_lifetime_actors(repo_id: int) -> pd.DataFrame:
    """Every human who acted in the repo, most active first: all-time actions, active weeks and first and last week."""
    return _snapshot(
        """
        select actor_login, sum(actions)::bigint as n, count(*) as weeks,
               min(week_start) as first_week, max(week_start) as last_week
        from lifetime_actor_weeks where repo_id = :id group by actor_login order by n desc, actor_login
        """,
        ["actor_login", "n", "weeks", "first_week", "last_week"],
        id=repo_id,
    )
