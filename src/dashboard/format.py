"""Pure display helpers for the dashboard (no Streamlit or pandas imports, so they are easy to test)."""

import math

UNAVAILABLE = "unavailable"


def _missing(value) -> bool:
    return value is None or (isinstance(value, float) and math.isnan(value))


def fmt_duration(seconds) -> str:
    """Seconds -> a short human duration: '45s', '12 min', '5.3 h', '3.1 d'. Missing -> 'n/a'."""
    if _missing(seconds):
        return "n/a"
    s = float(seconds)
    if s < 90:
        return f"{s:.0f}s"
    if s < 5400:
        return f"{s / 60:.0f} min"
    if s < 36 * 3600:
        return f"{s / 3600:.1f} h"
    return f"{s / 86400:.1f} d"


def fmt_pct(value, digits: int = 0) -> str:
    """Fraction -> percent text. Missing -> 'unavailable'."""
    if _missing(value):
        return UNAVAILABLE
    return f"{float(value) * 100:.{digits}f}%"


def share_note(contributors, share) -> str:
    """Why a top-3 share should or should not be read as concentration (plan section 2, indicator 2)."""
    if _missing(share):
        return "no activity this week"
    if contributors is not None and int(contributors) <= 3:
        return "3 or fewer contributors, so 100% by construction. Not a concentration signal"
    return f"{int(contributors)} contributors"


def week_label(day) -> str:
    return f"{day:%b} {day.day}"


def flags(status: str, low_volume: bool, total_actions: int | None = None) -> list[str]:
    """Data-quality labels shown next to a repo-week."""
    out = []
    if total_actions is not None and int(total_actions) == 0:
        out.append("no activity")
    elif low_volume:
        out.append("low volume")
    if status == "provisional":
        out.append("provisional")
    return out


def github_url(repo_name: str, item_number=None) -> str:
    """Link to a repo, or to an issue/PR (GitHub redirects /issues/N to the pull request when N is a PR)."""
    base = f"https://github.com/{repo_name}"
    return base if _missing(item_number) else f"{base}/issues/{int(item_number)}"
