"""Which weeks the dashboard may show. One rule, shared by the dashboard and the lifetime job.

With the always-on replay running, only finished weeks are shown: `finished_through` is the end (exclusive) of the
newest week whose metrics are all final, and everything later is hidden. Without a replay there is no limit.
"""

from datetime import date, timedelta

import psycopg

NO_LIMIT = date(9999, 12, 31)
NOTHING_YET = date(1970, 1, 1)


def finished_through(conn) -> date:
    """`conn` is any DB-API connection (psycopg, or a SQLAlchemy raw_connection)."""
    try:
        return _finished_through(conn.cursor())
    finally:
        conn.rollback()  # end the read transaction so a long-lived connection sees fresh data next time


def _finished_through(cur) -> date:
    try:
        cur.execute("select status, updated_at < now() - interval '30 seconds' from replay_state where id = 1")
        state = cur.fetchone()
    except psycopg.errors.UndefinedTable:  # no replay_state table yet: nothing is replaying
        return NO_LIMIT
    if state is None:
        return NO_LIMIT
    if state[0] == "caught_up" and state[1]:
        return NO_LIMIT  # nothing more is coming, so the last (unfinalizable) week is as complete as it gets
    cur.execute(
        "select max(week_start) from (select week_start from repo_week_metrics group by 1 having bool_and(status = 'final')) t"
    )
    newest = cur.fetchone()[0]
    return NOTHING_YET if newest is None else newest + timedelta(days=7)


def demo_cutoff(start: date) -> date:
    """Where the batch prep stops and the stream takes over for a demo that starts at `start`: the Monday on or before
    it. Weeks are Monday to Monday, so the stream's first week is whole and every week before the cutoff is final."""
    return start - timedelta(days=start.weekday())


def first_full_week(first_raw_day: date) -> date:
    """The first Monday on or after the first raw day. Events dated earlier (old timestamps carried inside newer
    events, and a partial first week) are left out of the lifetime aggregates."""
    return first_raw_day + timedelta(days=-first_raw_day.weekday() % 7)
