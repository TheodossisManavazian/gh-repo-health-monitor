"""Streamlit dashboard entry point: page config, header, navigation and the week picker, then the chosen page (Historical first).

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

historical_page = st.Page("views/historical.py", title="Historical", default=True)
weekly_page = st.Page("views/overview.py", title="Weekly", url_path="weekly")
repository_page = st.Page("views/repository.py", title="Repository", url_path="repository")
nav = st.navigation([historical_page, weekly_page, repository_page], position="hidden")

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
pills = [f"{int(cov['events']):,} Events"]
if nav.title != "Historical":
    pills = [
        f"{pd.Timestamp(cov['first_event']):%b %-d} – {pd.Timestamp(cov['last_event']):%b %-d, %Y}" if cov["events"] else "No Events",
        f"{days} Day{'s' if days != 1 else ''}",
        *pills,
    ]
newest_week = weeks_df["week_start"].iloc[0]
replay = data.replay_state()
through = data._through()
if replay and through != data.NO_LIMIT:
    # Finished weeks only: the page redraws when the next week completes
    pills.append(f"Data Through {pd.Timestamp(through) - pd.Timedelta(minutes=1):%b %-d, %Y, %H:%M} UTC")
elif cov["events"] and not weeks_df["all_final"].iloc[0]:
    # The newest week is still filling in: say how far into it the data has got (events carry UTC times)
    start = pd.Timestamp(newest_week, tz="UTC")
    hour = min(168, max(1, int((pd.Timestamp(cov["last_event"]).tz_convert("UTC") - start).total_seconds() // 3600) + 1))
    if nav.title != "Historical":
        pills.append(f"Week of {week_label(newest_week)}: Hour {hour} of 168")
    pills.append(f"Data Through {pd.Timestamp(cov['last_event']).tz_convert('UTC'):%b %-d, %Y, %H:%M} UTC")
status_pill = {"catching_up": "Catching Up", "running": "Replaying", "caught_up": "Caught Up"}.get(
    replay["status"] if replay else "", "Historical Replay"
)
st.markdown(
    '<div class="hero"><h1>Open-Source Project Health</h1><div class="pills">'
    + "".join(f'<span class="pill">{p}</span>' for p in pills)
    + f'<span class="pill live">{status_pill}</span></div></div>',
    unsafe_allow_html=True,
)

# ---------------------------------------------------------------- week (URL parameter, then session, then newest)
week_options = weeks_df["week_start"].tolist()
final_by_week = weeks_df.set_index("week_start")["all_final"].to_dict()
# Streamlit forgets a widget's state while the widget is not drawn (the Historical page has no week picker): keep a copy
if "week" not in st.session_state and st.session_state.get("_week") in week_options:
    st.session_state["week"] = st.session_state["_week"]
if st.session_state.get("week") not in week_options:
    try:
        wanted = date.fromisoformat(st.query_params.get("week", ""))
    except ValueError:
        wanted = None
    st.session_state["week"] = wanted if wanted in week_options else week_options[0]

tabs, pick = st.columns([3, 2], vertical_alignment="center")
with tabs:
    a, b, h, _, c = st.columns([1, 1, 1, 1, 1], vertical_alignment="center")
    a.page_link(historical_page, label="Historical", use_container_width=True)
    b.page_link(weekly_page, label="Weekly", use_container_width=True)
    h.page_link(repository_page, label="Repository", use_container_width=True)
    live = c.toggle("Live", value=True, key="live", help="Re-query the database every few seconds and refresh when the pipeline wrote new data")
if nav.title != "Historical":
    with pick:
        week = st.selectbox(
            "Week", week_options, key="week", label_visibility="collapsed",
            format_func=lambda d: f"Week of {week_label(d)}, {d.year}" + ("" if final_by_week[d] else "  ·  Provisional"),
        )
    st.session_state["_week"] = week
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
