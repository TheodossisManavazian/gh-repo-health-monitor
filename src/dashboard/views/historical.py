"""Historical page: the whole lifespan of the cohort so far. Grows by itself as the pipeline adds weeks."""

import pandas as pd
import streamlit as st

from src.dashboard import charts, data
from src.dashboard.format import fmt_duration
from src.dashboard.ui import card, section, theme_mode

mode = theme_mode()
history = data.cohort_history()
if history.empty:
    st.info("No Data Yet")
    st.stop()

totals = data.lifetime_totals()
c1, c2, c3, c4 = st.columns(4)
c1.metric("Weeks Covered", f"{int(totals['weeks']):,}")
c2.metric("Human Actions", f"{int(totals['actions']):,}")
c3.metric("Unique Contributors", f"{int(totals['contributors']):,}")
c4.metric("Repositories Active", f"{int(totals['repos']):,}")

section("Cohort Lifespan")
left, right = st.columns(2)
with left:
    card("Cumulative Human Actions", charts.history_actions_chart(history, mode))
with right:
    card("Unique Contributors per Week", charts.history_contributors_chart(history, mode))

section("All Repositories, All Time")
lifetime = data.repo_lifetime()
query = st.text_input("Find a repo", placeholder="Search owner/name", label_visibility="collapsed", key="historical_query")
if query:
    lifetime = lifetime[lifetime["repo_name"].str.contains(query, case=False, regex=False)]
shown = pd.DataFrame(
    {
        "Repository": lifetime["repo_name"].to_numpy(),
        "Active Weeks": lifetime["active_weeks"].to_numpy(),
        "Actions": lifetime["actions"].to_numpy(),
        "Contributors": lifetime["contributors"].to_numpy(),
        "Peak Weekly Contributors": lifetime["peak"].to_numpy(),
        "Top-3 Share": (lifetime["top3_share"] * 100).to_numpy(),
        "PR Response": [fmt_duration(v) if pd.notna(v) else "" for v in lifetime["pr_median"]],
        "Issue Response": [fmt_duration(v) if pd.notna(v) else "" for v in lifetime["issue_median"]],
    }
)
event = st.dataframe(
    shown, hide_index=True, use_container_width=True, height=min(560, 40 + 35 * max(len(shown), 1)),
    key="historical_table", on_select="rerun", selection_mode="single-cell",
    column_config={
        "Actions": st.column_config.ProgressColumn(format="%d", min_value=0, max_value=int(max(lifetime["actions"].max(), 1))),
        "Top-3 Share": st.column_config.NumberColumn(format="%.0f%%"),
    },
)
if event.selection.cells:
    st.session_state["repo"] = lifetime["repo_name"].iloc[event.selection.cells[0][0]]
    st.switch_page("views/repository.py")
