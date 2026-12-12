"""The finished-weeks rule, against a stand-in DB-API cursor."""

from datetime import date

import psycopg

from src.common.through import NO_LIMIT, NOTHING_YET, demo_cutoff, finished_through


class FakeConn:
    def __init__(self, state, newest=None, missing_table=False):
        self.state, self.newest, self.missing_table = state, newest, missing_table
        self.rollbacks, self._last = 0, None

    def cursor(self):
        return self

    def execute(self, sql):
        if "replay_state" in sql:
            if self.missing_table:
                raise psycopg.errors.UndefinedTable("relation does not exist")
            self._last = self.state
        else:
            self._last = (self.newest,)

    def fetchone(self):
        return self._last

    def rollback(self):
        self.rollbacks += 1


def test_no_replay_means_no_limit():
    assert finished_through(FakeConn(None)) == NO_LIMIT
    assert finished_through(FakeConn(None, missing_table=True)) == NO_LIMIT


def test_caught_up_replay_shows_everything():
    assert finished_through(FakeConn(("caught_up", True))) == NO_LIMIT


def test_running_replay_ends_after_the_newest_final_week():
    conn = FakeConn(("running", False), newest=date(2023, 10, 30))
    assert finished_through(conn) == date(2023, 11, 6)
    assert conn.rollbacks == 1


def test_running_replay_without_a_final_week_shows_nothing():
    assert finished_through(FakeConn(("catching_up", False), newest=None)) == NOTHING_YET


def test_demo_cutoff_is_the_monday_on_or_before_the_start():
    assert demo_cutoff(date(2023, 10, 23)) == date(2023, 10, 23)  # a Monday
    assert demo_cutoff(date(2023, 10, 26)) == date(2023, 10, 23)  # mid-week
    assert demo_cutoff(date(2023, 10, 29)) == date(2023, 10, 23)  # Sunday


def test_first_full_week_skips_a_partial_first_week():
    from src.common.through import first_full_week

    assert first_full_week(date(2023, 1, 1)) == date(2023, 1, 2)  # a Sunday: the week before is mostly missing
    assert first_full_week(date(2023, 10, 16)) == date(2023, 10, 16)  # already a Monday
