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

wk = data.repo_weeks(repo_id)
resp = data.repo_responses(repo_id)
row = wk[wk["week_start"].dt.date == week]
st.markdown(f'<div class="repo-title">{repo_name}</div>', unsafe_allow_html=True)
if row.empty:
    st.info("No data for this week.")
    st.stop()
row = row.iloc[0]

labels = flags(row["status"], bool(row["low_volume"]), int(row["total_actions"]))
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

section("Who Is Taking Part")
a, b = st.columns(2)
with a:
    card("Active Contributors per Week", charts.contributors_chart(wk, mode))
with b:
    card("Share of Actions by the Top 3 Contributors", charts.share_chart(wk, mode))

section("How Quickly People Respond")
kind = st.segmented_control("Items", ["Pull Requests", "Issues"], default="Pull Requests", label_visibility="collapsed") or "Pull Requests"
sub = resp[resp["item_type"] == ("pr" if kind == "Pull Requests" else "issue")]
if sub.empty:
    st.info(f"No {kind.lower()} opened.")
else:
    c, d = st.columns(2)
    with c:
        card("What Happened to Items Opened Each Week", charts.response_status_chart(sub, mode))
    with d:
        times = data.repo_response_times(repo_id)
        times = times[times["item_type"] == ("pr" if kind == "Pull Requests" else "issue")]
        card("Median Time to First Human Response", charts.response_box_chart(times, mode))

section("Activity Patterns")
e, f = st.columns(2)
with e:
    card("When Activity Happens", charts.hour_heatmap(data.repo_hour_counts(repo_id), mode))
with f:
    card("Cumulative Share by Contributor Rank", charts.contribution_curve(data.repo_actor_counts(repo_id, week), mode))

section("Recent Activity")
ev = data.repo_events(repo_id)
if ev.empty:
    st.info("No events stored.")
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
