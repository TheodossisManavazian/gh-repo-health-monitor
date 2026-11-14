"""Streamlit dashboard: how actively maintained are the repos in the cohort?

Reads Postgres only. Indicators support dependency review, they do not prove a repo is unsafe or abandoned.
"""

import pandas as pd
import streamlit as st
from sqlalchemy.exc import SQLAlchemyError

from src.dashboard import charts, data
from src.dashboard.format import (
    flags,
    fmt_duration,
    fmt_pct,
    github_url,
    share_note,
    week_label,
)

st.set_page_config(page_title="OSS Health Monitor", page_icon=None, layout="wide")


def theme_mode() -> str:
    try:
        return "dark" if st.context.theme.type == "dark" else "light"
    except (AttributeError, KeyError):
        return "light"


def chart(fig) -> None:
    st.plotly_chart(fig, use_container_width=True, theme=None, config={"displayModeBar": False})


# ---------------------------------------------------------------- data availability
try:
    weeks_df = data.weeks()
except SQLAlchemyError as exc:
    st.error(f"Cannot reach the database: {exc}")
    st.stop()

st.title("Open-source project health")
st.caption(
    "Three signals of how actively a repository is maintained. They support dependency review, "
    "they do not prove a repository is unsafe or abandoned: a quiet, mature project can be perfectly healthy."
)

if weeks_df.empty:
    st.info("No metrics yet. Run `make ingest` and then `make batch` to load data.")
    st.stop()

cov = data.coverage()
span = (
    f"{pd.Timestamp(cov['first_event']):%b %-d, %Y} to {pd.Timestamp(cov['last_event']):%b %-d, %Y}"
    if cov["events"]
    else "no events"
)

# ---------------------------------------------------------------- sidebar
mode = theme_mode()
with st.sidebar:
    st.header("View")
    view = st.radio("Page", ["Overview", "Repository"], key="view", label_visibility="collapsed")
    week_options = weeks_df["week_start"].tolist()
    week = st.selectbox(
        "Week (Monday, UTC)", week_options, key="week",
        format_func=lambda d: f"{week_label(d)}, {d.year}" + (" (provisional)" if not weeks_df.set_index("week_start").loc[d, "all_final"] else ""),
    )
    st.divider()
    st.caption(f"Data covers {span} ({int(cov['days'])} day{'s' if int(cov['days']) != 1 else ''}, {int(cov['events']):,} events).")
    if len(week_options) == 1:
        st.warning("Only one week of data so far, so there are no trends yet. More days can be ingested at any time.")
    st.caption("Replay of historical GH Archive data (simulated streaming), not live.")

# ---------------------------------------------------------------- overview
ov = data.overview(week)
options = data.repo_options(week)
name_by_id = dict(zip(options["repo_id"], options["repo_name"], strict=True))
if "repo_choice" not in st.session_state or st.session_state["repo_choice"] not in name_by_id:
    st.session_state["repo_choice"] = int(options["repo_id"].iloc[0])


def _open_repo_from_table() -> None:
    picked = st.session_state["overview_table"].selection.rows
    if picked:
        st.session_state["repo_choice"] = int(st.session_state["_overview_ids"][picked[0]])
        st.session_state["view"] = "Repository"


if view == "Overview":
    active = ov[ov["total_actions"] > 0]
    c1, c2, c3 = st.columns(3)
    c1.metric("Repos in the cohort", f"{len(ov):,}", border=True)
    c2.metric("Repos with activity this week", f"{len(active):,}", border=True)
    c3.metric("Human actions this week", f"{int(ov['total_actions'].sum()):,}", border=True,
              help="Opened PRs and issues, comments, reviews and inline review comments. Bots are excluded.")

    f1, f2 = st.columns([2, 1])
    query = f1.text_input("Find a repo", placeholder="owner/name", label_visibility="collapsed")
    only_active = f2.toggle("Only repos with activity", value=True)

    table = ov[ov["total_actions"] > 0] if only_active else ov
    if query:
        table = table[table["repo_name"].str.contains(query, case=False, regex=False)]
    st.caption(f"{len(table):,} repos shown, busiest first. Click a row to open the repository.")

    shown = pd.DataFrame(
        {
            "Repository": table["repo_name"].to_numpy(),
            "Active contributors": table["active_contributors"].to_numpy(),
            "Actions": table["total_actions"].to_numpy(),
            "Top-3 share": (table["top3_share"] * 100).to_numpy(),
            "First PR response (median)": [fmt_duration(v) if pd.notna(v) else "" for v in table["pr_median"]],
            "First issue response (median)": [fmt_duration(v) if pd.notna(v) else "" for v in table["issue_median"]],
            "Notes": [
                ", ".join(flags(s, lv, t))
                for s, lv, t in zip(table["status"], table["low_volume"], table["total_actions"], strict=True)
            ],
        }
    )
    st.session_state["_overview_ids"] = table["repo_id"].tolist()
    st.dataframe(
        shown, hide_index=True, use_container_width=True, height=560, key="overview_table",
        on_select=_open_repo_from_table, selection_mode="single-row",
        column_config={
            "Top-3 share": st.column_config.NumberColumn(format="%.0f%%", help="Share of actions by the 3 most active people. 100% with 3 or fewer contributors is by construction, not a signal."),
            "Active contributors": st.column_config.NumberColumn(help="Distinct non-bot accounts that took a qualifying action."),
        },
    )
    st.caption(
        "Blank response cells mean no item opened this week has been answered yet. "
        "Read response times next to the notes: a provisional week can still change."
    )

# ---------------------------------------------------------------- repository
else:
    repo_id = st.selectbox(
        "Repository", options["repo_id"].tolist(), key="repo_choice",
        format_func=lambda i: f"{name_by_id[i]}" + (f"  ·  {int(options.set_index('repo_id').loc[i, 'total_actions'])} actions this week" if options.set_index("repo_id").loc[i, "total_actions"] else ""),
    )
    repo_name = name_by_id[repo_id]
    st.subheader(repo_name)
    st.markdown(f"[Open on GitHub]({github_url(repo_name)})")

    wk = data.repo_weeks(repo_id)
    resp = data.repo_responses(repo_id)
    row = wk[wk["week_start"].dt.date == week]
    if row.empty:
        st.info("No data for this repository in the selected week.")
        st.stop()
    row = row.iloc[0]

    labels = flags(row["status"], bool(row["low_volume"]), int(row["total_actions"]))
    if labels:
        st.markdown(" ".join(f":orange-badge[{label}]" for label in labels))

    pr = resp[(resp["week_start"].dt.date == week) & (resp["item_type"] == "pr")]
    issue = resp[(resp["week_start"].dt.date == week) & (resp["item_type"] == "issue")]
    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Active contributors", int(row["active_contributors"]), border=True,
              help="Distinct non-bot accounts with a qualifying action this week.")
    k2.metric("Actions", int(row["total_actions"]), border=True)
    k3.metric("Top-3 share", fmt_pct(row["top3_share"]), border=True,
              help="Share of this week's actions taken by the 3 most active accounts.")
    k4.metric("First PR response", fmt_duration(pr["median_response_seconds"].iloc[0]) if len(pr) else "n/a", border=True,
              help="Median time from a PR opening to the first comment or review from someone other than its author and not a bot.")
    k5.metric("First issue response", fmt_duration(issue["median_response_seconds"].iloc[0]) if len(issue) else "n/a", border=True,
              help="Median time from an issue opening to the first reply from someone other than its author and not a bot.")
    st.caption(f"Top-3 share: {share_note(int(row['active_contributors']), row['top3_share'])}.")

    if wk["week_start"].nunique() == 1:
        st.info("Only one week of data, so the charts below show a single point. Trends appear as more days are ingested.")

    st.markdown("#### Who is taking part")
    a, b = st.columns(2)
    with a:
        st.markdown("**Active contributors per week**")
        st.caption("Hatched bars are provisional weeks that the data does not fully cover yet.")
        chart(charts.contributors_chart(wk, mode))
    with b:
        st.markdown("**Share of actions by the top 3 contributors**")
        st.caption("A hollow dot means 3 or fewer contributors, so 100% says nothing about concentration.")
        chart(charts.share_chart(wk, mode))

    st.markdown("#### How quickly people respond")
    kind = st.radio("Items", ["Pull requests", "Issues"], horizontal=True, label_visibility="collapsed")
    sub = resp[resp["item_type"] == ("pr" if kind == "Pull requests" else "issue")]
    if sub.empty:
        st.info(f"No {kind.lower()} were opened in the data for this repository.")
    else:
        c, d = st.columns(2)
        with c:
            st.markdown("**What happened to items opened each week**")
            st.caption("Not yet 7 days old = no reply so far but too recent to call unanswered.")
            chart(charts.response_status_chart(sub, mode))
        with d:
            st.markdown("**Median time to first human response**")
            st.caption("First reply from someone other than the author, not a bot. Only items that were answered.")
            chart(charts.median_response_chart(sub, mode))
        elig = sub[sub["answered_within_7d_frac"].notna()]
        if not elig.empty:
            last = elig.iloc[-1]
            st.caption(f"Answered within 7 days: {fmt_pct(last['answered_within_7d_frac'])} of items old enough to tell (week of {week_label(last['week_start'].date())}).")

    st.markdown("#### The activity behind these numbers")
    ev = data.repo_events(repo_id)
    if ev.empty:
        st.caption("No events stored for this repository.")
    else:
        ev_view = pd.DataFrame(
            {
                "When (UTC)": ev["action_at"],
                "What": ev["event_type"].str.replace("Event", "", regex=False),
                "Who": [f"{a} (bot)" if bot else a for a, bot in zip(ev["actor_login"], ev["is_bot"], strict=True)],
                "Item": [github_url(n, num) for n, num in zip(ev["repo_name"], ev["item_number"], strict=True)],
            }
        )
        st.dataframe(
            ev_view, hide_index=True, use_container_width=True, height=360,
            column_config={"Item": st.column_config.LinkColumn(display_text=r"https://github\.com/.*/issues/(\d+)")},
        )
        st.caption("Newest 300 events. Bot activity is shown here but never counted in the indicators.")
