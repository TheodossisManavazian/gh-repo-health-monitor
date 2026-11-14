"""Plotly figures for the repo page. Colors are the validated palette (docs: dataviz skill, light and dark each checked
against their own surface). One axis per chart, thin marks, hairline grid, legend only when there are 2+ series."""

# ruff: noqa: C408  (dict(key=value) is the idiom Plotly documents for nested layout and marker options)

import pandas as pd
import plotly.graph_objects as go

from src.dashboard.format import fmt_duration, fmt_pct, week_label

# categorical slots 1 and 2 (validated adjacent pair, both modes), neutral gray for "not yet eligible"
PALETTE = {
    "light": {
        "blue": "#2a78d6", "orange": "#eb6834", "gray": "#b3b2aa",
        "surface": "#fcfcfb", "ink": "#0b0b0b", "ink2": "#52514e", "muted": "#898781",
        "grid": "#e1e0d9", "axis": "#c3c2b7",
    },
    "dark": {
        "blue": "#3987e5", "orange": "#d95926", "gray": "#5d5c57",
        "surface": "#1a1a19", "ink": "#f0efec", "ink2": "#c3c2b7", "muted": "#898781",
        "grid": "#2c2c2a", "axis": "#383835",
    },
}
BAR_DAYS = 3.5  # a bar is about half a week wide, so it stays thin whatever the number of weeks


def _x_range(weeks: pd.Series) -> list[pd.Timestamp]:
    """Pad the date axis so a handful of weeks still draws thin bars (never a block that fills the plot)."""
    lo, hi = weeks.min() - pd.Timedelta(days=4), weeks.max() + pd.Timedelta(days=11)
    if (hi - lo).days < 56:
        hi = lo + pd.Timedelta(days=56)
    return [lo, hi]


def _style(fig: go.Figure, c: dict, weeks: pd.Series, height: int = 260, yfmt: str | None = None) -> go.Figure:
    fig.update_layout(
        height=height,
        margin=dict(l=8, r=8, t=8, b=8),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family="system-ui, -apple-system, 'Segoe UI', sans-serif", size=12, color=c["ink2"]),
        hoverlabel=dict(bgcolor=c["surface"], font=dict(color=c["ink"]), bordercolor=c["axis"]),
        showlegend=False,
        bargap=0,
        xaxis=dict(
            type="date", range=[x.isoformat() for x in _x_range(weeks)], tickformat="%b %-d", dtick=7 * 86400000 * (
                1 if weeks.nunique() <= 10 else 4),
            showgrid=False, linecolor=c["axis"], ticks="outside", tickcolor=c["axis"], tickfont=dict(color=c["muted"]),
            automargin=True,
        ),
        yaxis=dict(
            gridcolor=c["grid"], gridwidth=1, zeroline=False, showline=False, tickfont=dict(color=c["muted"]),
            tickformat=yfmt, rangemode="tozero", automargin=True,
        ),
    )
    return fig


def _bars(x, y, color, hover, c, name="", pattern=None, offset=None, **kw) -> go.Bar:
    pattern = pattern or [""] * len(x)
    return go.Bar(
        x=x, y=y, name=name, width=BAR_DAYS * 86400000, marker=dict(
            color=color, cornerradius=4,
            # hatch lines in the surface color over a solid series-colored background (provisional weeks)
            pattern=dict(shape=pattern, size=6, solidity=0.35, fgcolor=c["surface"], bgcolor=color),
        ),
        hovertemplate=hover + "<extra></extra>", **kw,
    )


def contributors_chart(df: pd.DataFrame, mode: str) -> go.Figure:
    c = PALETTE[mode]
    centers = df["week_start"] + pd.Timedelta(days=3.5)
    status = df["status"].tolist()
    hover = [
        f"Week of {week_label(w)}<br><b>{n}</b> active contributors<br>{t} actions · {s}"
        for w, n, t, s in zip(df["week_start"], df["active_contributors"], df["total_actions"], status, strict=True)
    ]
    fig = go.Figure(
        _bars(centers, df["active_contributors"], c["blue"], "%{customdata}", c,
              pattern=["/" if s == "provisional" else "" for s in status], customdata=hover)
    )
    return _style(fig, c, df["week_start"])


def share_chart(df: pd.DataFrame, mode: str) -> go.Figure:
    """Top-3 share. A hollow marker means 3 or fewer contributors (100% by construction, not a signal)."""
    c = PALETTE[mode]
    centers = df["week_start"] + pd.Timedelta(days=3.5)
    shaky = (df["active_contributors"] <= 3) & df["top3_share"].notna()
    hover = []
    for w, sh, n, t in zip(df["week_start"], df["top3_share"], df["active_contributors"], df["total_actions"], strict=True):
        if pd.isna(sh):
            hover.append(f"Week of {week_label(w)}<br>top-3 share unavailable (no activity)")
        else:
            note = "<br>3 or fewer contributors: 100% by construction" if n <= 3 else ""
            hover.append(f"Week of {week_label(w)}<br><b>{fmt_pct(sh)}</b> from the top 3<br>{t} actions · {n} contributors{note}")
    fig = go.Figure(
        go.Scatter(
            x=centers, y=df["top3_share"], mode="lines+markers", connectgaps=False,
            line=dict(color=c["blue"], width=2, shape="linear"),
            marker=dict(
                size=9, color=[c["surface"] if s else c["blue"] for s in shaky],
                line=dict(color=c["blue"], width=2),
            ),
            customdata=hover, hovertemplate="%{customdata}<extra></extra>",
        )
    )
    _style(fig, c, df["week_start"], yfmt=".0%")
    fig.update_yaxes(range=[0, 1.05], rangemode="normal")
    return fig


def response_status_chart(df: pd.DataFrame, mode: str) -> go.Figure:
    """Items opened per week, split into answered / unanswered (7+ days) / not yet eligible. Stacked, 2px gaps."""
    c = PALETTE[mode]
    centers = df["week_start"] + pd.Timedelta(days=3.5)
    parts = [("answered", "Answered", c["blue"]), ("unanswered", "Unanswered (7+ days)", c["orange"]),
             ("not_yet_eligible", "Not yet 7 days old", c["gray"])]
    fig = go.Figure()
    for col, label, color in parts:
        fig.add_trace(
            go.Bar(
                x=centers, y=df[col], name=label, width=BAR_DAYS * 86400000,
                marker=dict(color=color, cornerradius=4, line=dict(color=c["surface"], width=2)),
                hovertemplate=f"Week of %{{customdata}}<br><b>%{{y}}</b> {label.lower()}<extra></extra>",
                customdata=[week_label(w) for w in df["week_start"]],
            )
        )
    _style(fig, c, df["week_start"])
    fig.update_layout(barmode="stack", showlegend=True,
                      legend=dict(orientation="h", y=1.14, x=0, font=dict(color=c["ink2"]), bgcolor="rgba(0,0,0,0)"),
                      margin=dict(l=8, r=8, t=34, b=8))
    return fig


def median_response_chart(df: pd.DataFrame, mode: str) -> go.Figure:
    """Median time to first human response, in hours (one axis, one series). Weeks with no answers are left empty."""
    c = PALETTE[mode]
    centers = df["week_start"] + pd.Timedelta(days=3.5)
    hours = df["median_response_seconds"] / 3600
    hover = [
        f"Week of {week_label(w)}<br>median <b>{fmt_duration(s)}</b> to first response<br>{a} of {n} items answered"
        for w, s, a, n in zip(df["week_start"], df["median_response_seconds"], df["answered"], df["items_opened"], strict=True)
    ]
    fig = go.Figure(_bars(centers, hours, c["blue"], "%{customdata}", c, customdata=hover))
    _style(fig, c, df["week_start"])
    fig.update_yaxes(ticksuffix=" h")
    return fig
