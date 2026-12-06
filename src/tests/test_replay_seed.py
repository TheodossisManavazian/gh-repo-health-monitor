"""Where the seeded replay resumes."""

from datetime import UTC, date, datetime

from src.replay.seed import seed_hour


def test_seed_hour_is_the_hour_before_the_cutoff_monday():
    assert seed_hour(date(2023, 10, 26)) == datetime(2023, 10, 22, 23, tzinfo=UTC)
    assert seed_hour(date(2023, 10, 23)) == datetime(2023, 10, 22, 23, tzinfo=UTC)
