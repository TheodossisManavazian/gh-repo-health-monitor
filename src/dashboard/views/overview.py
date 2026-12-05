"""Overview page: cohort totals, trend, busiest repos and the repository table. Clicking a row opens the repo page."""

import pandas as pd
import streamlit as st

from src.dashboard import charts, data
from src.dashboard.format import flags, fmt_duration
from src.dashboard.ui import card, section, theme_mode

mode = theme_mode()
week = st.session_state["week"]
weeks_df = data.weeks()
ov = data.overview(week)

active = ov[ov["total_actions"] > 0]
c1, c2, c3, c4 = st.columns(4)
c1.metric("Repositories", f"{len(ov):,}")
c2.metric("Active This Week", f"{len(active):,}")
c3.metric("Human Actions", f"{int(ov['total_actions'].sum()):,}")
c4.metric("Low Volume", f"{int(ov['low_volume'].sum()):,}")

section("Cohort Activity")
left, right = st.columns([3, 2])
with left:
    card("Human Actions per Week", charts.cohort_trend_chart(weeks_df, mode))
with right:
    card("Busiest Repositories", charts.top_repos_chart(ov, mode))

section("Cohort Comparison")
left, right = st.columns(2)
with left:
    card("Breadth Versus Concentration", charts.concentration_scatter(ov, mode))
with right:
    card(f"Busiest {charts.HEATMAP_TOP_N} Repositories by Week", charts.cohort_heatmap(data.cohort_matrix(), mode))

section("All Repositories")
f1, f2 = st.columns([3, 1], vertical_alignment="center")
query = f1.text_input("Find a repo", placeholder="Search owner/name", label_visibility="collapsed")
only_active = f2.toggle("Only Active", value=True)

table = ov[ov["total_actions"] > 0] if only_active else ov
if query:
    table = table[table["repo_name"].str.contains(query, case=False, regex=False)]

shown = pd.DataFrame(
    {
        "Repository": table["repo_name"].to_numpy(),
        "Contributors": table["active_contributors"].to_numpy(),
        "Actions": table["total_actions"].to_numpy(),
        "Top-3 Share": (table["top3_share"] * 100).to_numpy(),
        "PR Response": [fmt_duration(v) if pd.notna(v) else "" for v in table["pr_median"]],
        "Issue Response": [fmt_duration(v) if pd.notna(v) else "" for v in table["issue_median"]],
        "Notes": [
            ", ".join(flags(s, lv, t))
            for s, lv, t in zip(table["status"], table["low_volume"], table["total_actions"], strict=True)
        ],
    }
)
event = st.dataframe(
    shown, hide_index=True, use_container_width=True, height=min(560, 40 + 35 * max(len(shown), 1)),
    key="overview_table", on_select="rerun", selection_mode="single-cell",
    column_config={
        "Actions": st.column_config.ProgressColumn(
            format="%d", min_value=0, max_value=int(max(ov["total_actions"].max(), 1))
        ),
        "Top-3 Share": st.column_config.NumberColumn(format="%.0f%%"),
    },
)
if event.selection.cells:
    st.session_state["repo"] = table["repo_name"].iloc[event.selection.cells[0][0]]
    st.switch_page("views/repository.py")
