"""Plotly figures for the repo page. Colors are the validated palette (docs: dataviz skill, light and dark each checked
against their own surface). One axis per chart, thin marks, hairline grid, legend only when there are 2+ series."""

# ruff: noqa: C408  (dict(key=value) is the idiom Plotly documents for nested layout and marker options)

import pandas as pd
import plotly.graph_objects as go

from src.dashboard.format import fmt_pct, ordinal, week_label, week_range_label

# categorical slots 1 and 2 (validated adjacent pair, both modes), neutral gray for "not yet eligible"
PALETTE = {
    "light": {
        "blue": "#1f6b4e", "orange": "#e0661a", "gray": "#b4b9a8",
        "surface": "#f8f9f3", "ink": "#14231b", "ink2": "#3f4d45", "muted": "#5c685f",
        "grid": "#dadfd0", "axis": "#b3baa6",
    },
    "dark": {
        "blue": "#4fae86", "orange": "#e0773a", "gray": "#5d5c57",
        "surface": "#1a1a19", "ink": "#f0efec", "ink2": "#c3c2b7", "muted": "#898781",
        "grid": "#2c2c2a", "axis": "#383835",
    },
}
MAX_WEEK_LABELS = 6  # a half-width card fits about this many "Oct 30–Nov 5" labels side by side
BAR_DAYS = 3.5  # a bar is about half a week wide, so it stays thin whatever the number of weeks


def _x_range(weeks: pd.Series) -> list[pd.Timestamp]:
    """Pad the date axis so a handful of weeks still draws thin bars (never a block that fills the plot)."""
    lo, hi = weeks.min() - pd.Timedelta(days=4), weeks.max() + pd.Timedelta(days=11)
    if (hi - lo).days < 56:
        hi = lo + pd.Timedelta(days=56)
    return [lo, hi]


def _week_ticks(weeks: pd.Series) -> dict:
    """One tick per week, centered under its bar or marker and labeled with the week's Monday to Sunday. With more weeks
    than fit, every nth week is labeled, counted back from the newest so the latest week always has its label."""
    starts = sorted(pd.to_datetime(weeks).unique())
    step = -(-len(starts) // MAX_WEEK_LABELS)
    shown = starts[::-1][::step][::-1]
    return dict(
        tickmode="array",
        tickvals=[(pd.Timestamp(w) + pd.Timedelta(days=3.5)).isoformat() for w in shown],
        ticktext=[week_range_label(pd.Timestamp(w)) for w in shown],
        tickangle=-45,  # slants up to the right, ending at its tick
    )


def _style(
    fig: go.Figure, c: dict, weeks: pd.Series, height: int = 260, yfmt: str | None = None, ytitle: str | None = None,
) -> go.Figure:
    fig.update_layout(
        height=height,
        margin=dict(l=8, r=8, t=8, b=8),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family="Barlow, system-ui, -apple-system, 'Segoe UI', sans-serif", size=12, color=c["ink2"]),
        hoverlabel=dict(bgcolor=c["surface"], font=dict(color=c["ink"]), bordercolor=c["axis"]),
        showlegend=False,
        bargap=0,
        xaxis=dict(
            type="date", range=[x.isoformat() for x in _x_range(weeks)], **_week_ticks(weeks),
            showgrid=False, linecolor=c["axis"], ticks="outside", tickcolor=c["axis"], tickfont=dict(color=c["muted"]),
            automargin=True,
        ),
        yaxis=dict(
            gridcolor=c["grid"], gridwidth=1, zeroline=False, showline=False, tickfont=dict(color=c["muted"]),
            tickformat=yfmt, rangemode="tozero", automargin=True,
            title=dict(text=ytitle, font=dict(size=11, color=c["muted"]), standoff=6) if ytitle else None,
        ),
    )
    return fig


def _bars(x, y, color, hover, c, name="", pattern=None, offset=None, **kw) -> go.Bar:
    pattern = pattern or [""] * len(x)
    return go.Bar(
        x=x, y=y, name=name, width=BAR_DAYS * 86400000, marker=dict(
            color=color, cornerradius=2,
            # hatch lines in the surface color over a solid series-colored background
            pattern=dict(shape=pattern, size=6, solidity=0.35, fgcolor=c["surface"], bgcolor=color),
        ),
        hovertemplate=hover + "<extra></extra>", **kw,
    )


def _rgba(hex_color: str, alpha: float) -> str:
    h = hex_color.lstrip("#")
    return f"rgba({int(h[0:2], 16)},{int(h[2:4], 16)},{int(h[4:6], 16)},{alpha})"


def _area(centers, y, hover, c) -> go.Scatter:
    """Line with a soft fill and a marker per week."""
    return go.Scatter(
        x=centers, y=y, mode="lines+markers", customdata=hover, hovertemplate="%{customdata}<extra></extra>",
        fill="tozeroy", fillcolor=_rgba(c["blue"], 0.14), line=dict(color=c["blue"], width=2),
        marker=dict(size=9, color=c["blue"],
                    line=dict(color=c["blue"], width=2)),
    )


def _plain_layout(fig: go.Figure, c: dict, height: int, xtitle: str | None, ytitle: str | None) -> go.Figure:
    """Layout for charts whose x axis is not a date axis (scatter, heatmap, curve)."""
    def axis_title(t):
        return dict(text=t, font=dict(size=11, color=c["muted"]), standoff=6) if t else None

    fig.update_layout(
        height=height, margin=dict(l=8, r=8, t=8, b=8), paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family="Barlow, system-ui, -apple-system, 'Segoe UI', sans-serif", size=12, color=c["ink2"]),
        hoverlabel=dict(bgcolor=c["surface"], font=dict(color=c["ink"]), bordercolor=c["axis"]),
        showlegend=False,
        xaxis=dict(gridcolor=c["grid"], zeroline=False, linecolor=c["axis"], tickfont=dict(color=c["muted"]),
                   title=axis_title(xtitle), automargin=True),
        yaxis=dict(gridcolor=c["grid"], zeroline=False, tickfont=dict(color=c["muted"]),
                   title=axis_title(ytitle), automargin=True),
    )
    return fig


def _seq_scale(c: dict) -> list:
    """One-hue sequential scale: the grid color (nothing) up to the series blue (most)."""
    return [[0, c["grid"]], [1, c["blue"]]]


def contributors_chart(df: pd.DataFrame, mode: str) -> go.Figure:
    c = PALETTE[mode]
    centers = df["week_start"] + pd.Timedelta(days=3.5)
    hover = [
        f"Week of {week_label(w)}<br><b>{n}</b> Active Contributors<br>{t} Actions"
        for w, n, t in zip(df["week_start"], df["active_contributors"], df["total_actions"], strict=True)
    ]
    fig = go.Figure(_area(centers, df["active_contributors"], hover, c))
    return _style(fig, c, df["week_start"], ytitle="Contributors")


def share_chart(df: pd.DataFrame, mode: str) -> go.Figure:
    """Top-3 share. A hollow marker means 3 or fewer contributors (100% by construction, not a signal)."""
    c = PALETTE[mode]
    centers = df["week_start"] + pd.Timedelta(days=3.5)
    shaky = (df["active_contributors"] <= 3) & df["top3_share"].notna()
    hover = []
    for w, sh, n, t in zip(df["week_start"], df["top3_share"], df["active_contributors"], df["total_actions"], strict=True):
        if pd.isna(sh):
            hover.append(f"Week of {week_label(w)}<br>Top-3 Share Unavailable (No Activity)")
        else:
            note = "<br>3 or Fewer Contributors: 100% by Construction" if n <= 3 else ""
            hover.append(f"Week of {week_label(w)}<br><b>{fmt_pct(sh)}</b> From the Top 3<br>{t} Actions · {n} Contributors{note}")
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
    _style(fig, c, df["week_start"], yfmt=".0%", ytitle="Share of Actions")
    fig.update_yaxes(range=[0, 1.05], rangemode="normal")
    return fig


def response_status_chart(df: pd.DataFrame, mode: str) -> go.Figure:
    """Items opened per week, split into answered / unanswered (7+ days) / not yet eligible. Stacked, 2px gaps."""
    c = PALETTE[mode]
    centers = df["week_start"] + pd.Timedelta(days=3.5)
    parts = [("answered", "Answered", c["blue"]), ("unanswered", "Unanswered (7+ Days)", c["orange"]),
             ("not_yet_eligible", "Not Yet 7 Days Old", c["gray"])]
    fig = go.Figure()
    for col, label, color in parts:
        fig.add_trace(
            go.Bar(
                x=centers, y=df[col], name=label, width=7 * 86400000,  # Monday to Monday, between the ticks
                marker=dict(color=color, cornerradius=2, line=dict(color=c["surface"], width=2)),
                hovertemplate=f"Week of %{{customdata}}<br><b>%{{y}}</b> {label}<extra></extra>",
                customdata=[week_label(w) for w in df["week_start"]],
            )
        )
    _style(fig, c, df["week_start"], ytitle="Items")
    fig.update_layout(barmode="stack", showlegend=True,
                      legend=dict(orientation="h", x=0, y=1.02, yanchor="bottom", font=dict(color=c["ink2"]), bgcolor="rgba(0,0,0,0)"),
                      margin=dict(l=8, r=8, t=58, b=8))
    return fig


def response_box_chart(times: pd.DataFrame, mode: str) -> go.Figure:
    """Time to first human response per week as a box plot: box = middle half of items, line = median.

    Whiskers stop at the furthest item within 1.5 x the box height. Items beyond that are drawn as dots when they
    fit the axis, which is scaled to the whiskers (not to the slowest item). Linear scale, from zero.
    """
    c = PALETTE[mode]
    hours = times.assign(h=times["seconds"] / 3600)
    boxes, outliers = [], []
    for week, g in hours.groupby("week_start"):
        q1, med, q3 = g["h"].quantile([0.25, 0.5, 0.75])
        reach = 1.5 * (q3 - q1)
        inside = g[(g["h"] >= q1 - reach) & (g["h"] <= q3 + reach)]["h"]
        out = g[(g["h"] < q1 - reach) | (g["h"] > q3 + reach)]["h"]
        boxes.append(dict(week=week + pd.Timedelta(days=3.5), n=len(g), q1=q1, med=med, q3=q3,
                          lo=inside.min(), hi=inside.max(), out=out.tolist()))
        outliers += [(week + pd.Timedelta(days=3.5), v) for v in out]
    b = pd.DataFrame(boxes)
    fig = go.Figure()
    if len(b):
        top = float(b["hi"].max()) * 1.15 or 1.0
        hover = [
            f"Week of {week_label((w - pd.Timedelta(days=3.5)).date())}<br>{n} Items Answered<br>Median <b>{m:.1f} h</b>"
            f"<br>Middle Half {a:.1f} to {z:.1f} h<br>Fastest {lo:.1f} h · Slowest in Range {hi:.1f} h"
            + (f"<br>{sum(1 for v in o if v > top)} Slower Outlier{'s' if sum(1 for v in o if v > top) > 1 else ''} off the Chart"
               if any(v > top for v in o) else "")
            for w, n, m, a, z, lo, hi, o in zip(b["week"], b["n"], b["med"], b["q1"], b["q3"], b["lo"], b["hi"], b["out"], strict=True)
        ]
        fig.add_trace(
            go.Box(
                x=b["week"], q1=b["q1"], median=b["med"], q3=b["q3"], lowerfence=b["lo"], upperfence=b["hi"],
                width=BAR_DAYS * 86400000 * 0.8, fillcolor=_rgba(c["blue"], 0.18), line=dict(color=c["blue"], width=2),
                hoverinfo="skip",
            )
        )
        # Plotly lists every box statistic separately (lowercase). One tooltip per week from invisible hover points.
        spots = [
            (w, y, h)
            for w, a, z, lo, hi, h in zip(b["week"], b["q1"], b["q3"], b["lo"], b["hi"], hover, strict=True)
            for y in (lo, a, (a + z) / 2, z, hi)
        ]
        fig.add_trace(
            go.Scatter(
                x=[w for w, _, _ in spots], y=[y for _, y, _ in spots], mode="markers", customdata=[h for _, _, h in spots],
                hovertemplate="%{customdata}<extra></extra>", marker=dict(size=28, color="rgba(0,0,0,0)"),
            )
        )
        shown = [(w, v) for w, v in outliers if v <= top]
        if shown:
            fig.add_trace(
                go.Scatter(
                    x=[w for w, _ in shown], y=[v for _, v in shown], mode="markers", hovertemplate="%{y:.1f} h<extra></extra>",
                    marker=dict(size=6, color=_rgba(c["blue"], 0.6)),
                )
            )
    weeks = b["week"] - pd.Timedelta(days=3.5) if len(b) else pd.Series([pd.Timestamp.today().normalize()])
    _style(fig, c, weeks, ytitle="Hours")
    fig.update_xaxes(range=[(weeks.min() - pd.Timedelta(days=4)).isoformat(), (weeks.max() + pd.Timedelta(days=11)).isoformat()])
    fig.update_yaxes(ticksuffix=" h", rangemode="tozero")
    if len(b):
        fig.update_yaxes(range=[0, top])
    return fig


def cohort_trend_chart(weeks_df: pd.DataFrame, mode: str) -> go.Figure:
    """Human actions per week across the whole cohort."""
    c = PALETTE[mode]
    df = weeks_df.sort_values("week_start").copy()
    df["week_start"] = pd.to_datetime(df["week_start"])
    centers = df["week_start"] + pd.Timedelta(days=3.5)
    hover = [
        f"Week of {week_label(w)}<br><b>{int(t):,}</b> Actions<br>{int(a)} Active Repos"
        for w, t, a in zip(df["week_start"], df["total_actions"], df["active_repos"], strict=True)
    ]
    fig = go.Figure(_area(centers, df["total_actions"], hover, c))
    _style(fig, c, df["week_start"], height=300, ytitle="Actions")
    fig.update_xaxes(range=[(df["week_start"].min() - pd.Timedelta(days=4)).isoformat(),
                            (df["week_start"].max() + pd.Timedelta(days=11)).isoformat()])
    return fig


def top_repos_chart(ov: pd.DataFrame, mode: str, n: int = 8) -> go.Figure:
    """Horizontal bars: the busiest repositories this week."""
    c = PALETTE[mode]
    top = ov[ov["total_actions"] > 0].nlargest(n, "total_actions").iloc[::-1]
    names = [r.split("/", 1)[-1] for r in top["repo_name"]]
    hover = [
        f"<b>{r}</b><br>{int(t)} Actions · {int(a)} Contributors"
        for r, t, a in zip(top["repo_name"], top["total_actions"], top["active_contributors"], strict=True)
    ]
    fig = go.Figure(
        go.Bar(
            x=top["total_actions"], y=names, orientation="h", customdata=hover,
            hovertemplate="%{customdata}<extra></extra>",
            marker=dict(color=c["blue"], cornerradius=2), width=0.55,
        )
    )
    fig.update_layout(
        height=300, margin=dict(l=8, r=8, t=8, b=34), paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family="Barlow, system-ui, -apple-system, 'Segoe UI', sans-serif", size=12, color=c["ink2"]),
        hoverlabel=dict(bgcolor=c["surface"], font=dict(color=c["ink"]), bordercolor=c["axis"]),
        xaxis=dict(gridcolor=c["grid"], zeroline=False, automargin=True, tickfont=dict(color=c["muted"]),
                   title=dict(text="Actions", font=dict(size=11, color=c["muted"]), standoff=6)),
        yaxis=dict(showgrid=False, linecolor=c["axis"], tickfont=dict(color=c["ink2"]), automargin=True),
    )
    return fig


def concentration_scatter(ov: pd.DataFrame, mode: str) -> go.Figure:
    """Breadth against concentration per repo: contributors (x), top-3 share (y), bubble area = actions."""
    c = PALETTE[mode]
    d = ov[(ov["total_actions"] > 0) & ov["top3_share"].notna()]
    hover = [
        f"<b>{r}</b><br>{int(n)} Contributors · {fmt_pct(sh)} From the Top 3<br>{int(t)} Actions"
        for r, n, sh, t in zip(d["repo_name"], d["active_contributors"], d["top3_share"], d["total_actions"], strict=True)
    ]
    biggest = max(float(d["total_actions"].max()), 1.0) if len(d) else 1.0
    fig = go.Figure(
        go.Scatter(
            x=d["active_contributors"], y=d["top3_share"], mode="markers+text",
            text=[r.split("/", 1)[-1] if t >= d["total_actions"].nlargest(5).min() else "" for r, t in zip(d["repo_name"], d["total_actions"], strict=True)],
            textposition="top center",
            textfont=dict(size=11, color=c["ink2"]), customdata=hover, hovertemplate="%{customdata}<extra></extra>",
            marker=dict(
                size=d["total_actions"], sizemode="area", sizeref=2 * biggest / (46**2), sizemin=8,
                color=_rgba(c["blue"], 0.55), line=dict(color=c["blue"], width=1.5),
            ),
        )
    )
    _plain_layout(fig, c, 340, "Active Contributors", "Top-3 Share")
    fig.update_yaxes(range=[0, 1.12], tickformat=".0%")
    fig.update_xaxes(rangemode="tozero")
    return fig


HEATMAP_TOP_N = 10


def cohort_heatmap(matrix: pd.DataFrame, mode: str, top_n: int = HEATMAP_TOP_N) -> go.Figure:
    """The `top_n` busiest repositories by week, colored by human actions (one-hue sequential, square-root scale so
    quieter weeks stay visible next to the busiest ones)."""
    c = PALETTE[mode]
    pivot = matrix.pivot_table(index="repo_name", columns="week_start", values="total_actions", aggfunc="sum").fillna(0)
    top = pivot.sum(axis=1).nlargest(top_n).sort_values()  # ascending: the busiest repo is drawn at the top
    pivot = pivot.loc[top.index]
    weeks = [week_label(w) for w in pivot.columns]
    short = [r.split("/", 1)[-1] for r in pivot.index]
    names = short if len(set(short)) == len(short) else list(pivot.index)
    actions = pivot.to_numpy()
    # Plotly has no sqrt color axis: color by sqrt(actions) and label the color bar with the real numbers.
    peak = float(actions.max()) if actions.size else 0.0
    ticks = [v for v in (0, 10, 100, 500, 1000, 2500, 5000, 10000, 25000) if v <= peak]
    fig = go.Figure(
        go.Heatmap(
            z=actions**0.5, text=actions.astype(int), x=weeks, y=names, xgap=2, ygap=2,
            colorscale=_seq_scale(c), zmin=0, zmax=max(peak, 1.0) ** 0.5,
            colorbar=dict(
                thickness=8, len=0.9, outlinewidth=0, tickfont=dict(color=c["muted"]),
                tickvals=[v**0.5 for v in ticks], ticktext=[f"{v:,}" for v in ticks],
            ),
            hovertemplate="%{y}<br>Week of %{x}<br><b>%{text}</b> Actions<extra></extra>",
            **(dict(texttemplate="%{text}", textfont=dict(size=11)) if len(weeks) <= 8 else {}),
        )
    )
    _plain_layout(fig, c, 340, None, None)
    fig.update_xaxes(type="category", showgrid=False)
    fig.update_yaxes(showgrid=False, tickfont=dict(color=c["ink2"]))
    return fig


def hour_heatmap(counts: pd.DataFrame, mode: str) -> go.Figure:
    """When a repository is active: weekday by UTC hour, colored by human actions."""
    c = PALETTE[mode]
    z = [[0] * 24 for _ in range(7)]
    for dow, hr, n in zip(counts["dow"], counts["hr"], counts["n"], strict=True):
        z[int(dow) - 1][int(hr)] = int(n)
    days = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
    fig = go.Figure(
        go.Heatmap(
            z=z, x=[f"{h:02d}" for h in range(24)], y=days, xgap=2, ygap=2, colorscale=_seq_scale(c), zmin=0,
            colorbar=dict(thickness=8, len=0.9, outlinewidth=0, tickfont=dict(color=c["muted"])),
            hovertemplate="%{y} %{x}:00 UTC<br><b>%{z}</b> Actions<extra></extra>",
        )
    )
    _plain_layout(fig, c, 260, "Hour (UTC)", None)
    fig.update_xaxes(type="category", showgrid=False, dtick=3)
    fig.update_yaxes(showgrid=False, autorange="reversed", tickfont=dict(color=c["ink2"]))
    return fig


def contribution_curve(actors: pd.DataFrame, mode: str) -> go.Figure:
    """Cumulative share of the week's actions as contributors are added, most active first. Marks the top 3."""
    c = PALETTE[mode]
    n = actors["n"].tolist()
    total = sum(n) or 1
    cum = [0.0]
    for v in n:
        cum.append(cum[-1] + v / total)
    ranks = list(range(len(cum)))
    hover = ["Start"] + [
        f"Top {k} Contributor{'s' if k > 1 else ''}<br><b>{fmt_pct(cum[k])}</b> of Actions<br>Last Added: {a}"
        for k, a in zip(ranks[1:], actors["actor_login"], strict=True)
    ]
    fig = go.Figure(
        go.Scatter(
            x=ranks, y=cum, mode="lines", line=dict(color=c["blue"], width=2, shape="hv"),
            fill="tozeroy", fillcolor=_rgba(c["blue"], 0.12), customdata=hover, hovertemplate="%{customdata}<extra></extra>",
        )
    )
    if len(cum) > 3:
        fig.add_trace(
            go.Scatter(
                x=[3], y=[cum[3]], mode="markers+text", text=[f"Top 3: {fmt_pct(cum[3])}"], textposition="middle right",
                textfont=dict(color=c["ink"], size=12), hoverinfo="skip",
                marker=dict(size=11, color=c["blue"], line=dict(color=c["surface"], width=2)),
            )
        )
    _plain_layout(fig, c, 260, "Contributors (Most Active First)", "Cumulative Share of Actions")
    fig.update_yaxes(range=[0, 1.02], tickformat=".0%")
    fig.update_xaxes(rangemode="tozero", dtick=max(1, len(n) // 8))
    return fig


def history_actions_chart(history: pd.DataFrame, mode: str) -> go.Figure:
    """Running total of human actions across the cohort, one point per week."""
    c = PALETTE[mode]
    centers = history["week_start"] + pd.Timedelta(days=3.5)
    hover = [
        f"Through week of {week_label(w)}<br><b>{int(t):,}</b> Actions in Total<br>{int(a):,} This Week"
        for w, t, a in zip(history["week_start"], history["cumulative_actions"], history["actions"], strict=True)
    ]
    fig = go.Figure(_area(centers, history["cumulative_actions"], hover, c))
    _style(fig, c, history["week_start"], height=300, ytitle="Actions")
    return fig


def history_contributors_chart(history: pd.DataFrame, mode: str) -> go.Figure:
    """Unique human contributors and active repositories per week across the cohort."""
    c = PALETTE[mode]
    centers = history["week_start"] + pd.Timedelta(days=3.5)
    hover = [
        f"Week of {week_label(w)}<br><b>{int(n):,}</b> Contributors<br>{int(r):,} Active Repos"
        for w, n, r in zip(history["week_start"], history["contributors"], history["active_repos"], strict=True)
    ]
    fig = go.Figure(_area(centers, history["contributors"], hover, c))
    _style(fig, c, history["week_start"], height=300, ytitle="Contributors")
    return fig


def cumulative_contributors_chart(df: pd.DataFrame, mode: str) -> go.Figure:
    """Running count of distinct humans who have acted in one repo, one point per active week."""
    c = PALETTE[mode]
    centers = df["week_start"] + pd.Timedelta(days=3.5)
    hover = [
        f"Through week of {week_label(w)}<br><b>{int(t):,}</b> Contributors in Total<br>{int(n):,} First-Time This Week"
        for w, t, n in zip(df["week_start"], df["cumulative_contributors"], df["new_contributors"], strict=True)
    ]
    fig = go.Figure(_area(centers, df["cumulative_contributors"], hover, c))
    return _style(fig, c, df["week_start"], height=300, ytitle="Contributors")


def day_chart(days: pd.DataFrame, column: str, label: str, mode: str) -> go.Figure:
    """One bar per UTC day of the selected week (Monday to Sunday). `column` is actions or contributors."""
    c = PALETTE[mode]
    hover = [
        f"{d:%A}, {week_label(d)}<br><b>{int(v):,}</b> {label}" for d, v in zip(days["day"], days[column], strict=True)
    ]
    fig = go.Figure(
        go.Bar(
            x=[f"{d:%a} {ordinal(d.day)}" for d in days["day"]], y=days[column], customdata=hover,
            hovertemplate="%{customdata}<extra></extra>", marker=dict(color=c["blue"], cornerradius=2),
        )
    )
    _plain_layout(fig, c, 260, None, label)
    fig.update_xaxes(type="category", showgrid=False, linecolor=c["axis"])
    fig.update_yaxes(rangemode="tozero")
    return fig


RESPONSE_BUCKETS = [
    (0, 1, "Under 1 Hour"), (1, 4, "1–4 Hours"), (4, 24, "4–24 Hours"),
    (24, 72, "1–3 Days"), (72, 168, "3–7 Days"), (168, float("inf"), "7+ Days"),
]


def response_buckets_chart(seconds: pd.Series, mode: str) -> go.Figure:
    """How long the answered items of one week waited for their first human response, in time buckets."""
    c = PALETTE[mode]
    hours = seconds / 3600
    counts = [int(((hours >= lo) & (hours < hi)).sum()) for lo, hi, _ in RESPONSE_BUCKETS]
    labels = [label for _, _, label in RESPONSE_BUCKETS]
    fig = go.Figure(
        go.Bar(
            x=labels, y=counts, marker=dict(color=c["blue"], cornerradius=2),
            hovertemplate="%{x}<br><b>%{y}</b> Items<extra></extra>",
        )
    )
    _plain_layout(fig, c, 260, None, "Items")
    fig.update_xaxes(type="category", showgrid=False, linecolor=c["axis"])
    fig.update_yaxes(rangemode="tozero")
    return fig
