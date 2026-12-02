---
version: 1
slug: "src-dashboard-app-py"
primary_target: "src/dashboard/app.py"
related_targets: ["src/dashboard/views/overview.py","src/dashboard/views/repository.py"]
---

# Dashboard Surface Brief

Mode: Operate. Surface: Streamlit dashboard (Overview and Repository pages). Audience: dependency reviewers and course evaluators. Task: read a repo's activity, contributor concentration and responsiveness and see how each is defined.

## Direction contract

THESIS: The dashboard is a forest survey plot sheet: measured readings on a field form, not a generic grey metrics page. It refuses the neutral-card, single-blue dashboard default.

OWN-WORLD: Deep spruce (#12382b) header band, pale lichen ground (#eef0e8), sheet-white plots (#f8f9f3), moss green series (#1f6b4e), survey orange (#e0661a) only for flags and unanswered items. Barlow Semi Condensed uppercase labels and numerals over Barlow body, tabular figures. Square 2-3px corners, hairline borders, tape-measure tick rulers.

STORY: A reviewer sees the cohort at a glance, opens one repo, reads three indicators, and trusts them because the definitions and data-quality flags sit next to the numbers.

FIRST VIEWPORT: Full-width spruce band with the title left and coverage pills right (Historical Replay in orange), a tick ruler along its lower edge; below it outlined nav tabs and the week select, then ruled readings (repositories, active, actions, low volume), then the first section with its ruler rule. Repository page adds the Top-3 Share ruler under the repo title.

FORM: Forest survey plot sheet, assigned by the roll (candidate 6 of my grounded list), seed:643dc952c8feb351. Signature move: tape-measure rulers as section rules, header edge and the Top-3 Share gauge.

FINISH: unreviewed and undocumented is unfinished; this build ends with the finish review, the verdict, DESIGN.md, and every shipping raster carrying its provenance

## Unresolved

Finish review not yet run. Top-3 Share appears twice on the Repository page (ruler and reading).
