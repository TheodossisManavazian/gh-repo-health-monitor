"""Streamlit dashboard entry point: page config, header, navigation and the week picker, then the chosen page.

Pages live in views/. The selected week is shared through st.session_state["week"] and the `week` URL parameter.
"""

from datetime import date

import pandas as pd
import streamlit as st
from sqlalchemy.exc import SQLAlchemyError

from src.dashboard import data
from src.dashboard.format import week_label
from src.dashboard.style import CSS

st.set_page_config(page_title="OSS Health Monitor", page_icon=None, layout="wide")
st.markdown(CSS, unsafe_allow_html=True)

overview_page = st.Page("views/overview.py", title="Overview", default=True)
repository_page = st.Page("views/repository.py", title="Repository", url_path="repository")
nav = st.navigation([overview_page, repository_page], position="hidden")

try:
    weeks_df = data.weeks()
except SQLAlchemyError as exc:
    st.error(f"Cannot reach the database: {exc}")
    st.stop()

if weeks_df.empty:
    st.title("Open-Source Project Health")
    st.info("No metrics yet.")
    st.stop()

cov = data.coverage()
days = int(cov["days"])
pills = [
    f"{pd.Timestamp(cov['first_event']):%b %-d} – {pd.Timestamp(cov['last_event']):%b %-d, %Y}" if cov["events"] else "No Events",
    f"{days} Day{'s' if days != 1 else ''}",
    f"{int(cov['events']):,} Events",
]
newest_week = weeks_df["week_start"].iloc[0]
if cov["events"] and not weeks_df["all_final"].iloc[0]:
    # The newest week is still filling in: say how far into it the data has got (events carry UTC times)
    start = pd.Timestamp(newest_week, tz="UTC")
    hour = min(168, max(1, int((pd.Timestamp(cov["last_event"]).tz_convert("UTC") - start).total_seconds() // 3600) + 1))
    pills.append(f"Week of {week_label(newest_week)}: Hour {hour} of 168")
    pills.append(f"Data Through {pd.Timestamp(cov['last_event']).tz_convert('UTC'):%b %-d, %H:%M} UTC")
st.markdown(
    '<div class="hero"><h1>Open-Source Project Health</h1><div class="pills">'
    + "".join(f'<span class="pill">{p}</span>' for p in pills)
    + '<span class="pill live">Historical Replay</span></div></div>',
    unsafe_allow_html=True,
)

# ---------------------------------------------------------------- week (URL parameter, then session, then newest)
week_options = weeks_df["week_start"].tolist()
final_by_week = weeks_df.set_index("week_start")["all_final"].to_dict()
if st.session_state.get("week") not in week_options:
    try:
        wanted = date.fromisoformat(st.query_params.get("week", ""))
    except ValueError:
        wanted = None
    st.session_state["week"] = wanted if wanted in week_options else week_options[0]

tabs, pick = st.columns([3, 2], vertical_alignment="center")
with tabs:
    a, b, _, c = st.columns([1, 1, 2, 1], vertical_alignment="center")
    a.page_link(overview_page, label="Overview", use_container_width=True)
    b.page_link(repository_page, label="Repository", use_container_width=True)
    live = c.toggle("Live", value=True, key="live", help="Re-query the database every few seconds and refresh when the pipeline wrote new data")
with pick:
    week = st.selectbox(
        "Week", week_options, key="week", label_visibility="collapsed",
        format_func=lambda d: f"Week of {week_label(d)}, {d.year}" + ("" if final_by_week[d] else "  ·  Provisional"),
    )
st.query_params["week"] = week.isoformat()



@st.fragment(run_every="5s" if live else None)
def watch_for_new_data() -> None:
    """Polls a tiny uncached query. When the pipeline has written something new, drop the cache and rerun the page."""
    now = data.version()
    seen = st.session_state.get("data_version")
    st.session_state["data_version"] = now
    if seen is not None and seen != now:
        st.cache_data.clear()
        st.rerun()


watch_for_new_data()
nav.run()
