"""Repository page: one repo's indicators, charts and recent events. The repo is the `repo` URL parameter."""

import pandas as pd
import streamlit as st

from src.dashboard import charts, data
from src.dashboard.format import flags, fmt_duration, fmt_pct, github_url
from src.dashboard.ui import card, ruler, section, theme_mode

mode = theme_mode()

week = st.session_state["week"]
options = data.repo_options(week)
names = options["repo_name"].tolist()

if st.session_state.get("repo") not in names:
    wanted = st.query_params.get("repo")
    st.session_state["repo"] = wanted if wanted in names else names[0]

sel, link = st.columns([4, 1], vertical_alignment="bottom")
repo_name = sel.selectbox("Repository", names, key="repo", label_visibility="collapsed")
link.link_button("Open on GitHub", github_url(repo_name), use_container_width=True)
st.query_params["repo"] = repo_name
repo_id = int(options.loc[options["repo_name"] == repo_name, "repo_id"].iloc[0])

view = st.session_state.get("repo_view") or "Week"  # drawn by app.py, above the week picker
wk = data.repo_weeks(repo_id)
resp = data.repo_responses(repo_id)
row = wk[wk["week_start"].dt.date == week]
st.markdown(f'<div class="repo-title">{repo_name}</div>', unsafe_allow_html=True)

if view == "Lifetime":
    life = data.repo_lifetime_row(repo_id)
    if life is None:
        st.info("No Data Yet")
        st.stop()
    life_weeks = data.repo_lifetime_weeks(repo_id)
    actors = data.repo_lifetime_actors(repo_id)

    labels = []
    if life["top3_share"] == life["top3_share"] and int(life["contributors"]) <= 3:
        labels.append("3 or Fewer Contributors")
    if labels:
        st.markdown(" ".join(f":orange-badge[{label}]" for label in labels))
    st.markdown(ruler(life["top3_share"], life["contributors"], "All Time"), unsafe_allow_html=True)

    k1, k2, k3, k4, k5, k6 = st.columns(6)
    k1.metric("Contributors", f"{int(life['contributors']):,}")
    k2.metric("Actions", f"{int(life['actions']):,}")
    k3.metric("Active Weeks", int(life["active_weeks"]))
    k4.metric("Top-3 Share", fmt_pct(life["top3_share"]))
    k5.metric("PR Response", fmt_duration(life["pr_median"]) if pd.notna(life["pr_median"]) else "n/a")
    k6.metric("Issue Response", fmt_duration(life["issue_median"]) if pd.notna(life["issue_median"]) else "n/a")

    section("Growth Over Time")
    a, b = st.columns(2)
    with a:
        card("Cumulative Human Actions", charts.history_actions_chart(life_weeks, mode))
    with b:
        card("Cumulative Unique Contributors", charts.cumulative_contributors_chart(life_weeks, mode))

    section("Who Carries the Repository")
    c, d = st.columns(2)
    with c:
        card("Cumulative Share by Contributor Rank", charts.contribution_curve(actors, mode))
    with d:
        total = max(int(actors["n"].sum()), 1)
        st.dataframe(
            pd.DataFrame(
                {
                    "Contributor": actors["actor_login"].to_numpy(),
                    "Actions": actors["n"].to_numpy(),
                    "Share": (actors["n"] / total * 100).to_numpy(),
                    "Active Weeks": actors["weeks"].to_numpy(),
                    "First Week": pd.to_datetime(actors["first_week"]).dt.strftime("%b %-d, %Y").to_numpy(),
                    "Last Week": pd.to_datetime(actors["last_week"]).dt.strftime("%b %-d, %Y").to_numpy(),
                }
            ),
            hide_index=True, use_container_width=True, height=330,
            column_config={"Share": st.column_config.NumberColumn(format="%.1f%%")},
        )
    st.stop()

if row.empty:
    st.info("No data for this week.")
    st.stop()
row = row.iloc[0]

labels = flags(bool(row["low_volume"]), int(row["total_actions"]))
if row["top3_share"] == row["top3_share"] and int(row["active_contributors"]) <= 3:
    labels.append("3 or Fewer Contributors")
if labels:
    st.markdown(" ".join(f":orange-badge[{label}]" for label in labels))

st.markdown(ruler(row["top3_share"], row["active_contributors"]), unsafe_allow_html=True)

pr = resp[(resp["week_start"].dt.date == week) & (resp["item_type"] == "pr")]
issue = resp[(resp["week_start"].dt.date == week) & (resp["item_type"] == "issue")]
k1, k2, k3, k4, k5 = st.columns(5)
k1.metric("Contributors", int(row["active_contributors"]))
k2.metric("Actions", int(row["total_actions"]))
k3.metric("Top-3 Share", fmt_pct(row["top3_share"]))
k4.metric("PR Response", fmt_duration(pr["median_response_seconds"].iloc[0]) if len(pr) else "n/a")
k5.metric("Issue Response", fmt_duration(issue["median_response_seconds"].iloc[0]) if len(issue) else "n/a")

section("Day by Day")
days = data.repo_days(repo_id, week)
g, h = st.columns(2)
with g:
    card("Human Actions per Day", charts.day_chart(days, "actions", "Actions", mode))
with h:
    card("Active Contributors per Day", charts.day_chart(days, "contributors", "Contributors", mode))

section("How Quickly People Respond")
kind = st.segmented_control("Items", ["Pull Requests", "Issues"], default="Pull Requests", label_visibility="collapsed") or "Pull Requests"
item_type = "pr" if kind == "Pull Requests" else "issue"
this = pr if item_type == "pr" else issue
if this.empty:
    st.info(f"No {kind} Opened")
else:
    this = this.iloc[0]
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Opened", int(this["items_opened"]))
    m2.metric("Answered", int(this["answered"]))
    m3.metric("Unanswered (7+ Days)", int(this["unanswered"]))
    m4.metric("Not Yet 7 Days Old", int(this["not_yet_eligible"]))
    times = data.repo_response_times(repo_id)
    times = times[(times["item_type"] == item_type) & (times["week_start"].dt.date == week)]
    card("Time to First Human Response", charts.response_buckets_chart(times["seconds"], mode))

section("Activity Patterns")
e, f = st.columns(2)
with e:
    card("When Activity Happens", charts.hour_heatmap(data.repo_hour_counts(repo_id, week), mode))
with f:
    card("Cumulative Share by Contributor Rank", charts.contribution_curve(data.repo_actor_counts(repo_id, week), mode))

section("Recent Activity")
types = data.repo_event_types(repo_id, week)
f1, f2 = st.columns(2)
picked = f1.multiselect("Event Type", types, key="event_types", placeholder="All Event Types", label_visibility="collapsed")
who = f2.text_input("Contributor", key="event_actor", placeholder="Search Contributor", label_visibility="collapsed")
ev = data.repo_events(repo_id, week, tuple(f"{t}Event" for t in picked), who.strip())
if ev.empty:
    st.info("No Matching Events")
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
