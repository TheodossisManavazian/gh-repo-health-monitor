# Metrics and Processing Rules

Fixed definitions. Source of scope: `big_data_project_proposal.pdf` (same folder).

## 1. The Three Indicators

Qualifying actions = opened PRs, submitted PR reviews, newly created issue/PR comments.
Excluded: stars, forks, watches, pushes, any passive activity. Bots excluded.

| # | Indicator | Definition | Edge Rules |
|---|-----------|------------|------------|
| 1 | Weekly active contributors | Distinct non-bot accounts with a qualifying action in a UTC week | Measures participation, not code authorship |
| 2 | Top-3 contributor share | Actions by the 3 most active non-bot accounts / all qualifying actions that week | Show total actions + contributor count next to the share. Zero activity = `unavailable`. 3 or fewer contributors = 100% by construction, so never raise a risk flag from this alone |
| 3 | Time to first human response | Open time to first comment or review by a non-author, non-bot | Issues and PRs reported **separately**. Show median of answered items, % answered within 7 days (only items with 7 days of follow-up), plus **unanswered** and **not-yet-eligible** counts separately |

Label low-volume or low-coverage results. Withhold automated review flags when evidence is thin.

## 2. Data Rules (Apply Everywhere)

- Timestamps: normalize to UTC. Weeks are UTC weeks starting Monday.
- Dedupe on GH Archive event `id`.
- **Response time uses payload timestamps**, not the event's top-level `created_at`: compare `payload.comment.created_at` (or review time) against `payload.issue.created_at` / `payload.pull_request.created_at`. Checked on 2023-11-01 data, where top-level `created_at` is within 0-2 s with rare large outliers. A June 2025 sample showed a ~34 min gap, so re-check if the range moves to 2025. Details in `docs/data_model.md` section 5.
- Join issue/PR items on `(repo_id, item_number)`, not on `issue.id` / `pull_request.id` (they differ between PR events and comment events).
- Top-3 ties are sorted alphabetically by login. The share is the same either way, this only affects displayed names.
- Keep a **manifest** of expected hours: download status, size, checksum. Missing hours are recorded, never silently skipped.
- Bot filter: logins ending in `[bot]` plus a reviewed exclusion list in `src/common/bots.txt`. Some automation will slip through. Document that.
- Preserve source references (archive file + line) on events.
- A repo's first observed event is **not** its creation date.
- Coverage gate: if archive gaps or event-count anomalies are bad, fall back to an earlier validated period.

## 3. Processing Contract

- Replay is **simulated streaming** from historical files. Label it that way everywhere, and preserve source timestamps.
- **Replay pacing is for the proof of concept only.** The whole range sits in `raw/` up front, and the producer publishes one simulated hour per `replay.seconds_per_hour`. In production, new hourly files would be ingested as GH Archive publishes them and Spark would process each as it arrives, with no artificial pacing.
- Summaries are **provisional** until their window closes. Late events and long response durations are fixed by batch reconciliation.
- The **60s** latency target applies to provisional updates, not finalized weekly windows.
- Response-time tracking is stateful, using `transformWithStateInPandas` with a bounded response horizon. The state key is `(repo_id, week the items were opened, item type)` and holds a map `item_number -> (opened, author, first response)`, so each micro-batch writes the full weekly aggregate without an item-level table.
- Spark's default 7-day windows start on Thursday. An explicit 4-day `startTime` offset makes weeks start Monday, in streaming and batch alike.
- Watermarks bound lateness (`streaming.lateness` in `config/config.yaml`).
- **No exactly-once claim for external writes.** Postgres writes are replay-safe instead:
  - Keys are stable `(repo_id, week_start[, item_type])`, see `db/init.sql`.
  - Write the full aggregate, never deltas, via `INSERT ... ON CONFLICT DO UPDATE`.
  - Write inside a transaction from `foreachBatch`.
- Test partial failure between the Postgres writes (metrics, events) and the commits Parquet write once that table exists.

