"""Page-level CSS for the dashboard: forest survey plot sheet. Spruce shell, lichen ground, survey-orange for flags,
tape-measure rulers as the one signature move. Light only (the theme is pinned in docker-compose)."""

CSS = """
<style>
@import url('https://fonts.googleapis.com/css2?family=Barlow:wght@400;500;600&family=Barlow+Semi+Condensed:wght@500;600;700&display=swap');

:root {
  --spruce: #12382b; --spruce-2: #1f5e45; --moss: #1f6b4e; --lichen: #eef0e8; --sheet: #f8f9f3;
  --ink: #14231b; --ink-2: #3f4d45; --muted: #5c685f; --line: #c4cab8; --flag: #e0661a; --flag-ink: #a8470a;
  --display: 'Barlow Semi Condensed', 'Barlow', system-ui, sans-serif;
  --tape: repeating-linear-gradient(90deg, currentColor 0 1px, transparent 1px 8px) bottom / 100% 5px no-repeat,
          repeating-linear-gradient(90deg, currentColor 0 1px, transparent 1px 40px) bottom / 100% 10px no-repeat,
          linear-gradient(currentColor, currentColor) bottom / 100% 1px no-repeat;
}

html, body, [class*="css"], .stApp { font-family: 'Barlow', system-ui, -apple-system, 'Segoe UI', sans-serif; font-variant-numeric: tabular-nums; }
.stApp { background: var(--lichen); color: var(--ink); }
[data-testid="stMain"], [data-testid="stAppViewContainer"] { overflow-x: hidden; }
#MainMenu, footer, [data-testid="stToolbar"], [data-testid="stDecoration"] { display: none !important; }
header[data-testid="stHeader"] { background: transparent; height: 0; }
.block-container { padding-top: 0; padding-bottom: 4rem; max-width: 1280px; }

::selection { background: var(--moss); color: var(--lichen); }
* { scrollbar-width: thin; scrollbar-color: #9aa58f transparent; }
input, textarea { caret-color: var(--flag); }
:focus-visible { outline: 2px solid var(--flag) !important; outline-offset: 2px; }
a { text-underline-offset: .2em; }

/* ---------------------------------------------------------------- survey header band */
.hero {
  position: relative; color: var(--lichen); background: var(--spruce);
  width: 100vw; margin: 0 0 1.6rem calc(50% - 50vw); padding: 2.4rem max(5rem, calc(50vw - 640px + 5rem)) 2.1rem;
  display: flex; flex-wrap: wrap; align-items: flex-end; justify-content: space-between; gap: 1.1rem 2rem;
}
.hero::after { content: ""; position: absolute; left: 0; right: 0; bottom: 0; height: 10px; color: rgba(238,240,232,.38); background: var(--tape); }
.hero h1 {
  font-family: var(--display); font-size: clamp(2rem, 4.2vw, 3.1rem); font-weight: 600; letter-spacing: -0.01em;
  line-height: 1; margin: 0; padding: 0; color: var(--lichen); text-wrap: balance;
}
.pills { display: flex; flex-wrap: wrap; gap: .5rem; padding-bottom: .55rem; }
.pill {
  font-family: var(--display); font-size: .86rem; font-weight: 600; letter-spacing: .04em; text-transform: uppercase;
  padding: .22rem .7rem; border-radius: 2px; border: 1px solid rgba(238,240,232,.4); color: var(--lichen);
}
.pill.live { background: var(--flag); border-color: var(--flag); color: #1b0d03; }

/* ---------------------------------------------------------------- navigation and week pick */
[data-testid="stPageLink-NavLink"] {
  border-radius: 2px; border: 1px solid var(--spruce); justify-content: center; background: transparent; color: var(--spruce);
  font-family: var(--display); font-weight: 600; letter-spacing: .06em; text-transform: uppercase; transition: background .18s cubic-bezier(.16,1,.3,1), color .18s;
}
[data-testid="stPageLink-NavLink"]:hover { background: rgba(18,56,43,.1); }
[data-testid="stPageLink-NavLink"][aria-current="page"] { background: var(--spruce); color: var(--lichen); }
[data-testid="stPageLink-NavLink"] p { font-family: inherit; }

/* ---------------------------------------------------------------- headings */
h2, h3, h4 { font-family: var(--display); letter-spacing: 0; font-weight: 600; }
.section {
  font-family: var(--display); font-size: 1.15rem; font-weight: 600; letter-spacing: .08em; text-transform: uppercase;
  color: var(--spruce); margin: 2.6rem 0 1rem 0; padding-bottom: 1rem; position: relative;
}
.section::after { content: ""; position: absolute; left: 0; right: 0; bottom: 0; height: 10px; color: var(--spruce); background: var(--tape); }
.card-title { font-family: var(--display); font-size: 1rem; font-weight: 600; letter-spacing: .03em; text-transform: uppercase; color: var(--ink-2); margin: 0 0 .25rem 0; }
.repo-title { font-family: var(--display); font-size: clamp(1.8rem, 3.4vw, 2.6rem); font-weight: 600; letter-spacing: -0.01em; line-height: 1.05; margin: 1.2rem 0 .5rem 0; color: var(--spruce); }

/* ---------------------------------------------------------------- readings (metrics) */
[data-testid="stMetric"] {
  border-radius: 0; padding: .8rem 1rem .9rem 0; background: transparent; border: 0; border-top: 3px solid var(--spruce);
}
[data-testid="stMetricLabel"] p { font-family: var(--display); font-size: .92rem; font-weight: 600; letter-spacing: .06em; text-transform: uppercase; color: var(--muted); }
[data-testid="stMetricValue"] { font-family: var(--display); font-size: 2.6rem; font-weight: 600; letter-spacing: -0.01em; color: var(--ink); line-height: 1.1; }

/* ---------------------------------------------------------------- plots (cards), tables, inputs */
[data-testid="stVerticalBlockBorderWrapper"]:has(> div > [data-testid="stVerticalBlock"] .card-title) {
  border-radius: 3px; border: 1px solid var(--line); background: var(--sheet); box-shadow: 0 1px 0 rgba(18,56,43,.06), 0 8px 18px -14px rgba(18,56,43,.35);
}
[data-testid="stDataFrame"] { border-radius: 3px; overflow: hidden; border: 1px solid var(--line); background: var(--sheet); }
[data-baseweb="select"] > div, [data-testid="stTextInput"] input { border-radius: 2px; background: var(--sheet); border-color: var(--line); }
[data-testid="stSegmentedControl"] button { border-radius: 2px; font-family: var(--display); font-weight: 600; letter-spacing: .05em; text-transform: uppercase; }
[data-testid="stAlert"] { border-radius: 3px; }
.st-key-repo_view [data-testid="stSegmentedControl"] { width: 100%; }
.st-key-repo_view [data-testid="stSegmentedControl"] button {
  flex: 1; min-height: 3rem; font-size: 1.05rem; letter-spacing: .08em; border: 1px solid var(--spruce); color: var(--spruce); background: transparent;
}
.st-key-repo_view [data-testid="stSegmentedControl"] button:hover { background: rgba(18,56,43,.1); }
.st-key-repo_view [data-testid="stSegmentedControl"] button[data-testid="stBaseButton-segmented_controlActive"] { background: var(--spruce); color: var(--lichen); }

/* ---------------------------------------------------------------- top-3 share ruler (signature) */
.gauge { margin: .2rem 0 .4rem; max-width: 560px; }
.gauge-head { display: flex; justify-content: space-between; align-items: baseline; font-family: var(--display); text-transform: uppercase; letter-spacing: .06em; font-weight: 600; font-size: .92rem; color: var(--muted); }
.gauge-head b { font-size: 1.6rem; letter-spacing: 0; color: var(--ink); }
.gauge-head b.hot { color: var(--flag-ink); }
.gauge-bar { display: grid; grid-template-columns: repeat(40, 1fr); gap: 2px; height: 26px; align-items: end; margin-top: .25rem; }
.gauge-bar i { display: block; height: 55%; background: #cfd5c3; }
.gauge-bar i:nth-child(5n+1) { height: 100%; }
.gauge-bar i.on { background: var(--moss); }
.gauge-bar.hot i.on { background: var(--flag); }
.gauge-note { font-size: .86rem; color: var(--muted); margin-top: .25rem; }

[data-testid="stLinkButton"] a { display: flex; align-items: center; justify-content: center; border-radius: 2px; font-family: var(--display); font-weight: 600; letter-spacing: .05em; text-transform: uppercase; border-color: var(--spruce); color: var(--spruce); }
[data-testid="stLinkButton"] a:hover { background: var(--spruce); color: var(--lichen); border-color: var(--spruce); }
[data-testid="stLinkButton"] a > div { width: auto; flex: 0 1 auto; }
[data-testid="stLinkButton"] a::before {
  content: ""; display: inline-block; width: 1.1em; height: 1.1em; margin-right: .5rem; background: currentColor;
  -webkit-mask: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 16 16'%3E%3Cpath d='M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.013 8.013 0 0016 8c0-4.42-3.58-8-8-8z'/%3E%3C/svg%3E") center / contain no-repeat;
  mask: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 16 16'%3E%3Cpath d='M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.013 8.013 0 0016 8c0-4.42-3.58-8-8-8z'/%3E%3C/svg%3E") center / contain no-repeat;
}

@media (max-width: 900px) {
  .hero { padding: 1.6rem 1rem 1.5rem; }
}
</style>
"""
