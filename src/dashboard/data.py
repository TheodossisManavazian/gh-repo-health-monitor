"""Read-only queries for the dashboard. Everything comes from Postgres."""

import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text

from src.common.settings import load_settings


@st.cache_resource
def _engine():
    return create_engine(load_settings().sqlalchemy_url, pool_pre_ping=True)


def _query(sql: str, **params) -> pd.DataFrame:
    with _engine().connect() as conn:
        return pd.read_sql(text(sql), conn, params=params)


@st.cache_data(ttl=30)
def weeks() -> pd.DataFrame:
    """Every week we have metrics for, newest first, with how much of it is final."""
    df = _query(
        """
        select week_start,
               count(*) filter (where total_actions > 0) as active_repos,
               sum(total_actions) as total_actions,
               bool_and(status = 'final') as all_final
        from repo_week_metrics group by week_start order by week_start desc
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
        from events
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
    df = _query("select * from repo_week_metrics where repo_id = :id order by week_start", id=repo_id)
    df["week_start"] = pd.to_datetime(df["week_start"])
    return df


@st.cache_data(ttl=30)
def repo_responses(repo_id: int) -> pd.DataFrame:
    df = _query("select * from repo_response_metrics where repo_id = :id order by week_start", id=repo_id)
    df["week_start"] = pd.to_datetime(df["week_start"])
    return df


@st.cache_data(ttl=30)
def repo_events(repo_id: int, limit: int = 300) -> pd.DataFrame:
    """The actions behind the numbers, newest first."""
    return _query(
        """
        select action_at, event_type, actor_login, is_bot, item_type, item_number, repo_name
        from events where repo_id = :id order by action_at desc limit :limit
        """,
        id=repo_id,
        limit=limit,
    )
