"""Small UI helpers shared by the dashboard pages."""

import streamlit as st


def theme_mode() -> str:
    """The dashboard theme is pinned to light (docker-compose), so charts always use the light palette."""
    return "light"


def chart(fig) -> None:
    st.plotly_chart(fig, use_container_width=True, theme=None, config={"displayModeBar": False})


def section(title: str) -> None:
    st.markdown(f'<div class="section">{title}</div>', unsafe_allow_html=True)


def card(title: str, fig) -> None:
    with st.container(border=True):
        st.markdown(f'<div class="card-title">{title}</div>', unsafe_allow_html=True)
        chart(fig)


def ruler(share, contributors, period: str = "This Week") -> str:
    """Top-3 share as a tape-measure ruler: 40 ticks, filled to the share. Orange at 80% and above."""
    if share is None or share != share:
        return '<div class="gauge"><div class="gauge-head"><span>Top-3 Share</span><b>n/a</b></div></div>'
    on = round(float(share) * 40)
    hot = share >= 0.8 and int(contributors) > 3
    ticks = "".join('<i class="on"></i>' if k < on else "<i></i>" for k in range(40))
    note = "3 or fewer contributors, so 100% by construction" if int(contributors) <= 3 else f"{int(contributors)} Contributors {period}"
    return (
        f'<div class="gauge"><div class="gauge-head"><span>Top-3 Share</span><b class="{"hot" if hot else ""}">{share * 100:.0f}%</b></div>'
        f'<div class="gauge-bar {"hot" if hot else ""}">{ticks}</div><div class="gauge-note">{note}</div></div>'
    )
