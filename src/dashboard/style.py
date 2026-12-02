"""Page-level CSS for the dashboard. Neutral translucent surfaces so it works in both light and dark themes."""

CSS = """
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap');

html, body, [class*="css"], .stApp { font-family: 'Inter', system-ui, -apple-system, 'Segoe UI', sans-serif; }
#MainMenu, footer, [data-testid="stToolbar"], [data-testid="stDecoration"] { display: none !important; }
header[data-testid="stHeader"] { background: transparent; height: 0; }
.block-container { padding-top: 2.2rem; padding-bottom: 4rem; max-width: 1280px; }

.hero { margin-bottom: 1.1rem; }
.hero h1 { font-size: 2rem; font-weight: 700; letter-spacing: -0.02em; margin: 0 0 .55rem 0; padding: 0; line-height: 1.15; }
.pills { display: flex; flex-wrap: wrap; gap: .45rem; }
.pill {
  font-size: .78rem; font-weight: 500; padding: .18rem .65rem; border-radius: 999px;
  border: 1px solid rgba(128,128,128,.28); background: rgba(128,128,128,.07); opacity: .9;
}
.pill.live { border-color: rgba(42,120,214,.45); background: rgba(42,120,214,.10); }

h2, h3, h4 { letter-spacing: -0.01em; font-weight: 600; }
.section {
  font-size: .8rem; font-weight: 600; letter-spacing: .08em; text-transform: uppercase;
  opacity: .6; margin: 2rem 0 .7rem 0;
}
.card-title { font-size: .95rem; font-weight: 600; margin: 0 0 .15rem 0; }
.repo-title { font-size: 1.6rem; font-weight: 700; letter-spacing: -0.02em; margin: .4rem 0 .2rem 0; }

[data-testid="stMetric"] {
  border-radius: 14px; padding: .95rem 1.1rem;
  border: 1px solid rgba(128,128,128,.25); background: rgba(128,128,128,.05);
}
[data-testid="stMetricLabel"] p { font-size: .8rem; font-weight: 500; opacity: .7; }
[data-testid="stMetricValue"] { font-size: 1.85rem; font-weight: 700; letter-spacing: -0.02em; }

[data-testid="stVerticalBlockBorderWrapper"]:has(> div > [data-testid="stVerticalBlock"] .card-title) {
  border-radius: 14px; border-color: rgba(128,128,128,.25); background: rgba(128,128,128,.04);
}
[data-testid="stDataFrame"] { border-radius: 12px; overflow: hidden; border: 1px solid rgba(128,128,128,.25); }
[data-baseweb="select"] > div, [data-testid="stTextInput"] input { border-radius: 10px; }
[data-testid="stSegmentedControl"] button { border-radius: 10px; font-weight: 500; }

[data-testid="stLinkButton"] a { display: flex; align-items: center; justify-content: center; border-radius: 10px; font-weight: 500; }
[data-testid="stLinkButton"] a > div { width: auto; flex: 0 1 auto; }
[data-testid="stLinkButton"] a::before {
  content: ""; display: inline-block; width: 1.1em; height: 1.1em; margin-right: .5rem; background: currentColor;
  -webkit-mask: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 16 16'%3E%3Cpath d='M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.013 8.013 0 0016 8c0-4.42-3.58-8-8-8z'/%3E%3C/svg%3E") center / contain no-repeat;
  mask: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 16 16'%3E%3Cpath d='M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.013 8.013 0 0016 8c0-4.42-3.58-8-8-8z'/%3E%3C/svg%3E") center / contain no-repeat;
}
[data-testid="stPageLink-NavLink"] { border-radius: 10px; border: 1px solid rgba(128,128,128,.3); justify-content: center; font-weight: 500; }
</style>
"""
