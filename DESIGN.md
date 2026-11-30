---
name: GH Repo Health Monitor
description: A forest survey plot sheet for reading repository activity, with tape-measure rulers as the one signature.
colors:
  spruce: "#12382b"
  spruce-mid: "#1f5e45"
  moss: "#1f6b4e"
  lichen: "#eef0e8"
  lichen-deep: "#e2e6da"
  sheet: "#f8f9f3"
  ink: "#14231b"
  ink-soft: "#3f4d45"
  muted: "#5c685f"
  hairline: "#c4cab8"
  tick-off: "#cfd5c3"
  chart-grid: "#dadfd0"
  chart-axis: "#b3baa6"
  not-yet-gray: "#b4b9a8"
  survey-orange: "#e0661a"
  survey-orange-ink: "#a8470a"
typography:
  display:
    fontFamily: "Barlow Semi Condensed, Barlow, system-ui, sans-serif"
    fontSize: "clamp(2rem, 4.2vw, 3.1rem)"
    fontWeight: 600
    lineHeight: 1
    letterSpacing: "-0.01em"
  headline:
    fontFamily: "Barlow Semi Condensed, Barlow, system-ui, sans-serif"
    fontSize: "clamp(1.8rem, 3.4vw, 2.6rem)"
    fontWeight: 600
    lineHeight: 1.05
    letterSpacing: "-0.01em"
  reading:
    fontFamily: "Barlow Semi Condensed, Barlow, system-ui, sans-serif"
    fontSize: "2.6rem"
    fontWeight: 600
    lineHeight: 1.1
    letterSpacing: "-0.01em"
  title:
    fontFamily: "Barlow Semi Condensed, Barlow, system-ui, sans-serif"
    fontSize: "1.15rem"
    fontWeight: 600
    letterSpacing: "0.08em"
  label:
    fontFamily: "Barlow Semi Condensed, Barlow, system-ui, sans-serif"
    fontSize: "0.92rem"
    fontWeight: 600
    letterSpacing: "0.06em"
  body:
    fontFamily: "Barlow, system-ui, -apple-system, Segoe UI, sans-serif"
    fontSize: "1rem"
    fontWeight: 400
rounded:
  sm: "2px"
  md: "3px"
spacing:
  xs: ".5rem"
  sm: "1rem"
  md: "1.6rem"
  lg: "2.6rem"
components:
  header-band:
    backgroundColor: "{colors.spruce}"
    textColor: "{colors.lichen}"
    padding: "2.4rem 5rem 2.1rem"
  pill:
    textColor: "{colors.lichen}"
    rounded: "{rounded.sm}"
    padding: ".22rem .7rem"
  pill-replay:
    backgroundColor: "{colors.survey-orange}"
    textColor: "#1b0d03"
    rounded: "{rounded.sm}"
  nav-tab:
    textColor: "{colors.spruce}"
    rounded: "{rounded.sm}"
  nav-tab-current:
    backgroundColor: "{colors.spruce}"
    textColor: "{colors.lichen}"
  plot-card:
    backgroundColor: "{colors.sheet}"
    rounded: "{rounded.md}"
  reading:
    textColor: "{colors.ink}"
    typography: "{typography.reading}"
    padding: ".8rem 1rem .9rem 0"
  input:
    backgroundColor: "{colors.sheet}"
    rounded: "{rounded.sm}"
---

# Design System: GH Repo Health Monitor

## Overview

**Creative North Star: "The Forest Survey Plot Sheet"**

The dashboard reads like a field form: measured readings recorded on a sheet, under a spruce header band. It is a light-only Streamlit app pinned to a lichen ground, with sheet-white plots, moss-green series, and survey orange held back for flags and unanswered items. It rejects the neutral-card, single-blue dashboard default.

Density is calm and ruled rather than boxed. Readings sit on a heavy top rule instead of in cards; only charts and tables get a plot border. The one signature is the tape-measure ruler: ticks along the header edge, under every section title, and as the Top-3 Share gauge.

**Key Characteristics:**
- Spruce header band, full bleed, with a tick ruler on its lower edge.
- Uppercase condensed labels and numerals over a humanist body, tabular figures everywhere.
- Square corners (2px to 3px) and hairline borders; no pill shapes.
- Orange means a flag or an unanswered item, never decoration.
- Data-quality signals (provisional, low volume, 3 or fewer contributors) appear as terse labels beside the numbers.

## Colors

A green-grey field palette: dark spruce and pale lichen carry the structure, moss carries data, one orange carries attention.

### Primary
- **Deep Spruce** (`{colors.spruce}`): header band, section titles and rules, heavy top rule on readings, current nav tab, link-button outline.
- **Moss Series Green** (`{colors.moss}`): the default chart series and filled ruler ticks. Streamlit's primary (`{colors.spruce-mid}`, the Spruce Mid) is set through the theme env vars in docker-compose.

### Secondary
- **Survey Orange** (`{colors.survey-orange}`): the Historical Replay pill, unanswered items in the response chart, a filled ruler when Top-3 Share is 80% or more with more than 3 contributors, focus outline and text caret. Its text-safe sibling `{colors.survey-orange-ink}` colors the hot percentage figure.

### Neutral
- **Pale Lichen** (`{colors.lichen}`): page ground and text on spruce. Raised secondary ground is `{colors.lichen-deep}`.
- **Sheet White** (`{colors.sheet}`): plots, tables, inputs, chart surface.
- **Field Ink** (`{colors.ink}`): primary text; `{colors.ink-soft}` for card titles and legends; `{colors.muted}` for labels, axis ticks and notes.
- **Hairline Sage** (`{colors.hairline}`): all borders. Chart grid is `{colors.chart-grid}`, axis `{colors.chart-axis}`, unlit ruler ticks `{colors.tick-off}`, "not yet eligible" `{colors.not-yet-gray}`.

### Named Rules
**The Flag-Only Orange Rule.** Orange appears only where something needs attention or is unanswered. If a screen has orange with no flag, remove it.

**The Moss Is Data Rule.** Series, fills and filled ticks are moss. Spruce is structure, never a data series.

## Typography

**Display Font:** Barlow Semi Condensed (with Barlow, system-ui)
**Body Font:** Barlow (with system-ui, -apple-system, Segoe UI)

**Character:** Condensed uppercase labels and numerals read like stamped survey forms; the humanist body keeps prose and table cells easy. Tabular figures are on globally so columns of numbers align.

### Hierarchy
- **Display** (600, clamp(2rem, 4.2vw, 3.1rem), 1): the page title in the header band.
- **Headline** (600, clamp(1.8rem, 3.4vw, 2.6rem), 1.05): the repository title on the Repository page, in spruce.
- **Reading** (600, 2.6rem, 1.1): metric values.
- **Title** (600, 1.15rem, 0.08em tracking, uppercase): section titles above a ruler. Card titles are the smaller form (1rem, 0.03em).
- **Label** (600, 0.92rem, 0.06em, uppercase, muted): metric labels, gauge heads, nav tabs, segmented controls, link buttons.
- **Body** (400, 1rem): prose and table cells. Gauge notes and chart axis titles run smaller (0.86rem and 11px).

### Named Rules
**The Stamped Label Rule.** Anything that names a reading or a control is condensed, uppercase and tracked. Sentences are never uppercase.

## Layout

A single full-width spruce band breaks out of a centered content column (max 1280px, no top padding). Below it: nav tabs and the week select, ruled readings in a row, then sections separated by ruler rules (2.6rem above, 1rem below). Chart cards sit in a grid inside the column. Below 900px the band's side padding collapses to 1rem; readings and cards stack through Streamlit's column behavior. Vertical rhythm steps through .5rem, 1rem, 1.6rem and 2.6rem.

## Elevation & Depth

Mostly flat and tonal: depth comes from lichen ground, sheet-white plots and hairline borders. Plot cards alone carry a faint ambient shadow, a 1px sage underline plus a soft low lift.

### Shadow Vocabulary
- **Plot Lift** (`box-shadow: 0 1px 0 rgba(18,56,43,.06), 0 8px 18px -14px rgba(18,56,43,.35)`): resting plot cards only. No hard offset shadows.

### Named Rules
**The Flat Readings Rule.** Readings, buttons, tabs and inputs have no shadow; hierarchy comes from rules and type.

## Shapes

Square and measured: 2px corners on pills, tabs, inputs, buttons and segmented controls; 3px on plot cards, tables and alerts; 0 on readings. Borders are 1px hairline sage; the one heavy stroke is the 3px spruce top rule on a reading. Chart bars carry a 2px corner radius with 2px surface-colored gaps. The tape-measure ruler is the recurring geometry: ticks every 8px (5px tall), every 40px (10px tall), over a 1px baseline, drawn in `currentColor`.

## Components

### Header Band
Spruce, full viewport width, title left and coverage pills right, ruler along the bottom edge in lichen at 38% opacity.

### Pills
Uppercase condensed labels in a 1px lichen-40% outline, 2px corners. The Historical Replay pill is filled survey orange with near-black text.

### Navigation Tabs
Outlined spruce, uppercase, 2px corners, transparent at rest, a 10% spruce wash on hover, solid spruce with lichen text for the current page. Focus is a 2px orange outline offset 2px.

### Readings
No card: transparent block on a 3px spruce top rule, muted uppercase label above a 2.6rem condensed numeral.

### Plot Cards
Bordered container (3px corners, sheet white, hairline) with an uppercase card title and a Plotly chart. Charts use the Barlow stack, transparent backgrounds, vertical grid off, y-grid in chart grid color, hover labels on sheet white.

### Inputs and Controls
Select and text input: sheet white, hairline border, 2px corners. Segmented control: uppercase condensed. Link button: spruce outline, fills spruce on hover, with an inline GitHub mask icon.

### Top-3 Share Ruler (Signature)
A 40-tick gauge (every fifth tick full height), filled moss to the share, orange at 80% or more with more than 3 contributors. A condensed head row carries the label and a 1.6rem percentage; a small muted note carries the contributor count or the 100%-by-construction caveat.

## Do's and Don'ts

### Do:
- **Do** end every section title with the ruler rule (spruce, 10px).
- **Do** keep orange for flags and unanswered items only, and keep Historical Replay as the one filled orange pill.
- **Do** use moss for every data series and `{colors.not-yet-gray}` for not-yet-eligible values.
- **Do** keep data-quality labels terse and adjacent to the number they qualify.
- **Do** use 2px or 3px corners and 1px hairline borders.

### Don't:
- **Don't** wrap readings in cards or give them shadows; they sit on the spruce top rule.
- **Don't** use a blue series or a neutral grey card grid.
- **Don't** put a hard offset shadow on anything.
- **Don't** add composite scores or verdict colors; orange flags a condition, it does not grade a repository.
