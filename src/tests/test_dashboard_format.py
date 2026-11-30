import math
from datetime import date

from src.dashboard.format import (
    flags,
    fmt_duration,
    fmt_pct,
    github_url,
    share_note,
    week_label,
)


def test_fmt_duration_picks_a_readable_unit():
    assert fmt_duration(45) == "45s"
    assert fmt_duration(600) == "10 min"
    assert fmt_duration(3 * 3600) == "3.0 h"
    assert fmt_duration(3 * 86400) == "3.0 d"
    assert fmt_duration(None) == "n/a"
    assert fmt_duration(math.nan) == "n/a"


def test_fmt_pct():
    assert fmt_pct(0.5) == "50%"
    assert fmt_pct(0.1874, 1) == "18.7%"
    assert fmt_pct(None) == "unavailable"
    assert fmt_pct(math.nan) == "unavailable"


def test_share_note_explains_when_the_share_is_not_a_signal():
    assert "no activity" in share_note(0, None)
    assert "by construction" in share_note(3, 1.0)
    assert "by construction" in share_note(1, 1.0)
    assert share_note(40, 0.2) == "40 contributors"


def test_flags_label_data_quality():
    assert flags("final", False, 50) == []
    assert flags("provisional", False, 50) == ["Provisional"]
    assert flags("provisional", True, 4) == ["Low Volume", "Provisional"]
    assert flags("final", True, 0) == ["No Activity"]  # zero activity is not just "low volume"


def test_week_label_and_links():
    assert week_label(date(2023, 10, 30)) == "Oct 30"
    assert github_url("a/b") == "https://github.com/a/b"
    assert github_url("a/b", 12) == "https://github.com/a/b/issues/12"
    assert github_url("a/b", math.nan) == "https://github.com/a/b"
