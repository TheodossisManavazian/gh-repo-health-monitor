"""Read-only queries for the dashboard. Everything comes from Postgres."""

from datetime import date, timedelta

import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError

from src.common.settings import load_settings


@st.cache_resource
def _engine():
    return create_engine(load_settings().sqlalchemy_url, pool_pre_ping=True)


NO_LIMIT = date(9999, 12, 31)
NOTHING_YET = date(1970, 1, 1)


def _through_uncached() -> date:
    """With the always-on replay running, the dashboard shows finished weeks only: this is the end (exclusive) of the
    newest week whose metrics are all final, and everything later is hidden. Without a replay there is no limit."""
    with _engine().connect() as conn:
        try:
            state = conn.execute(
                text("select status, updated_at < now() - interval '30 seconds' from replay_state where id = 1")
            ).first()
        except SQLAlchemyError:
            return NO_LIMIT
        if state is None:
            return NO_LIMIT
        if state[0] == "caught_up" and state[1]:
            return NO_LIMIT  # nothing more is coming, so the last (unfinalizable) week is as complete as it gets
        newest = conn.execute(
            text("select max(week_start) from (select week_start from repo_week_metrics group by 1 having bool_and(status = 'final')) t")
        ).scalar()
    return NOTHING_YET if newest is None else newest + timedelta(days=7)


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
    With the replay running it changes once per finished week, otherwise whenever the pipeline writes."""
    through = _through_uncached()
    if through != NO_LIMIT:
        return (str(through),)
    row = _query("select max(updated_at) as last_write, count(*) as n from repo_week_metrics").iloc[0]
    return (str(row["last_write"]), int(row["n"]))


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
    """One row per repo for one week: indicators 1 and 2, plus first-response medians for PRs and issues."""
    return _query(
        """
        select r.repo_id, r.repo_name,
               m.active_contributors, m.total_actions, m.top3_share, m.low_volume, m.status,
               pr.items_opened as pr_items, pr.median_response_seconds as pr_median,
               iss.items_opened as issue_items, iss.median_response_seconds as issue_median
        from repos r
        join repo_week_metrics m on m.repo_id = r.repo_id and m.week_start = :week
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
def repo_events(repo_id: int, limit: int = 300) -> pd.DataFrame:
    """The actions behind the numbers, newest first."""
    return _query(
        """
        select action_at, event_type, actor_login, is_bot, item_type, item_number, repo_name
        from events where repo_id = :id and action_at < :through order by action_at desc limit :limit
        """,
        id=repo_id,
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
def repo_hour_counts(repo_id: int) -> pd.DataFrame:
    """Human actions by ISO weekday (1 = Monday) and UTC hour, over all stored weeks."""
    return _query(
        """
        select extract(isodow from action_at at time zone 'UTC')::int as dow,
               extract(hour from action_at at time zone 'UTC')::int as hr,
               count(*) as n
        from events where repo_id = :id and not is_bot and action_at < :through group by 1, 2
        """,
        id=repo_id,
    )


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


@st.cache_data(ttl=30)
def cohort_history() -> pd.DataFrame:
    """Every week across the whole cohort: human actions, unique contributors and active repos, with running totals."""
    df = _query(
        """
        select (date_trunc('week', action_at at time zone 'UTC'))::date as week_start,
               count(*) as actions,
               count(distinct actor_login) as contributors,
               count(distinct repo_id) as active_repos
        from events where not is_bot and action_at < :through group by 1 order by 1
        """
    )
    df["week_start"] = pd.to_datetime(df["week_start"])
    df["cumulative_actions"] = df["actions"].cumsum()
    return df


@st.cache_data(ttl=30)
def lifetime_totals() -> dict:
    """Cohort-wide totals over everything stored so far."""
    row = _query(
        """
        select count(*) as actions, count(distinct actor_login) as contributors, count(distinct repo_id) as repos,
               count(distinct (date_trunc('week', action_at at time zone 'UTC'))::date) as weeks
        from events where not is_bot and action_at < :through
        """
    ).iloc[0]
    return row.to_dict()


@st.cache_data(ttl=30)
def repo_lifetime() -> pd.DataFrame:
    """One row per repo over all stored weeks. Contributors and top-3 share come from the human events (a person active
    in several weeks counts once), response times use the same first-human-response rule as the repo page."""
    return _query(
        """
        with human as (
            select repo_id, actor_login, count(*) as n from events where not is_bot and action_at < :through group by 1, 2
        ), ranked as (
            select *, row_number() over (partition by repo_id order by n desc, actor_login) as rk from human
        ), life as (
            select repo_id, sum(n) as actions, count(*) as contributors, sum(n) filter (where rk <= 3) as top3
            from ranked group by repo_id
        ), weeks as (
            select repo_id, count(*) filter (where total_actions > 0) as active_weeks, max(active_contributors) as peak
            from repo_week_metrics where week_start < :through group by repo_id
        ), opened as (
            select repo_id, item_type, item_number, min(action_at) as opened_at, max(item_author_login) as author
            from events where event_type in ('PullRequestEvent', 'IssuesEvent') and action_at < :through group by 1, 2, 3
        ), first_reply as (
            select o.repo_id, o.item_type, extract(epoch from min(e.action_at) - o.opened_at) as seconds
            from opened o
            join events e on e.repo_id = o.repo_id and e.item_type = o.item_type and e.item_number = o.item_number
             and e.event_type in ('IssueCommentEvent', 'PullRequestReviewEvent', 'PullRequestReviewCommentEvent')
             and not e.is_bot and lower(e.actor_login) <> lower(o.author) and e.action_at >= o.opened_at
             and e.action_at < :through
            group by o.repo_id, o.item_type, o.item_number, o.opened_at
        ), medians as (
            select repo_id,
                   percentile_cont(0.5) within group (order by seconds) filter (where item_type = 'pr') as pr_median,
                   percentile_cont(0.5) within group (order by seconds) filter (where item_type = 'issue') as issue_median
            from first_reply group by repo_id
        )
        select r.repo_name, life.actions, life.contributors, life.top3::float / life.actions as top3_share,
               weeks.active_weeks, weeks.peak, medians.pr_median, medians.issue_median
        from life join repos r on r.repo_id = life.repo_id
        left join weeks on weeks.repo_id = life.repo_id
        left join medians on medians.repo_id = life.repo_id
        order by life.actions desc, r.repo_name
        """
    )
