# Data Model (draft v1)

Shared contract between ingest, Spark, Postgres and the dashboard.
Field paths marked **(verify)** were not confirmed against real events yet. Check them in the feasibility study.

## 1. Raw layer (S3 `raw/`)

- Format: gzipped JSON Lines, same as GH Archive. For the 30-day pilot, only cohort repos and the 5 qualifying event types **plus `PushEvent`** (for the commits table) are kept.
- `manifest` (one row per expected hour, covers **all** hours, filtered or not):
  `hour_utc, url, http_status, original_bytes, sha256, kept_events, downloaded_at`
- Known gap: 2025-06-12 hours 17 and 18 (HTTP 404). Recorded, not skipped silently.
- **Written by `make ingest`.** Events: `raw/year=YYYY/month=MM/day=DD/hour=HH.json.gz` (lines are exactly as GH Archive wrote them, only cohort repos, every event type). Manifest: `raw/_manifest/year=YYYY/month=MM/day=DD/hour=HH.json`, one small object per hour with `hour_utc, url, http_status, original_bytes, original_sha256, total_events, kept_events, kept_bytes, s3_key, cohort_size, downloaded_at, seconds`. A 404 hour has a manifest record with `http_status` 404 and no events object. Cohort = `sample/repos.csv` (5,000 repos).
- Validated on 2023-11-01: 45,067 events, identical event ids to Simon's `events/year=2023/month=11` Parquet for that day.

## 2. Clean event schema (Spark DataFrame, and the Postgres `events` table)

One row per qualifying event after parse, filter, bot flag and dedupe. This is the shape Spark produces in memory from raw JSON. It is **not** written to Parquet (dropped, stretch goal). The same rows are written to the Postgres `events` table (section 3) so the dashboard can show supporting evidence.

| Column | Type | Source |
|---|---|---|
| `event_id` | string | top-level `id` (dedupe key) |
| `event_type` | string | top-level `type` |
| `repo_id` | long | `repo.id` (stable, join on this, not the name) |
| `repo_name` | string | `repo.name` |
| `actor_id` | long | `actor.id` |
| `actor_login` | string | `actor.login` |
| `is_bot` | boolean | login ends with `[bot]` or is in `src/common/bots.txt` |
| `action` | string | `payload.action` |
| `item_type` | string | `issue` or `pr` (for comments: PR if `payload.issue.pull_request` exists, verified: 60% of issue-comment events are on PRs) |
| `item_number` | long | `issue.number` / `pull_request.number` |
| `item_author_login` | string | `issue.user.login` / `pull_request.user.login` |
| `item_opened_at` | timestamp (UTC) | `issue.created_at` / `pull_request.created_at` |
| `action_at` | timestamp (UTC) | the real action time (see below) |
| `event_created_at` | timestamp (UTC) | top-level `created_at`, kept for reference only |
| `source_file` | string | archive hour file name |
| `source_line` | long | line number in that file |
| `event_date` | date | derived from `action_at` |

**Item key is `(repo_id, item_number)`.** Do **not** use `issue.id` or `pull_request.id` for joining. A PR has a separate id in PR events and in comment events, but the number is shared. Verified on 2023-11-01: all 3,707 PRs seen in both event kinds had different ids.

**`action_at` (payload time, not the event's top-level time):**
- opened PR: `pull_request.created_at`
- opened issue: `issue.created_at`
- issue/PR comment: `comment.created_at`
- submitted PR review: `review.submitted_at` (verified present)
- inline review comment: `comment.created_at` (verified)

## 3. Serving layer (PostgreSQL)

All writes are upserts of the **full** value, so reruns are safe.

**`repos`**: `repo_id` PK, `repo_name`, `in_cohort` bool

**`repo_week_metrics`**: PK `(repo_id, week_start)`. `week_start` is a Monday, UTC.
- `active_contributors` int
- `total_actions` int
- `top3_actions` int
- `top3_share` numeric, **null** when `total_actions = 0`
- `low_volume` bool (below the threshold set in `src/common/settings.py`)
- `status` text: `provisional` or `final`
- `updated_at` timestamptz

**`repo_response_metrics`**: PK `(repo_id, week_start, item_type)`. `week_start` is the week the items were opened. `item_type` is `issue` or `pr`.
- `items_opened` int
- `answered` int
- `unanswered` int (7+ days of follow-up and no response)
- `not_yet_eligible` int (less than 7 days of follow-up)
- `median_response_seconds` numeric, among answered items, null if none
- `answered_within_7d_frac` numeric, over eligible items only, null if none eligible
- `status`, `updated_at` as above

**`events`**: the clean event rows from section 2, for qualifying events from cohort repos only. PK `event_id`. Indexed on `(repo_id, action_at)`. The dashboard uses it to show the comments and PRs behind a metric. Skip bulky fields such as comment bodies, keep a link to the GitHub item instead.

**`coverage_hours`**: one row per expected hour from the manifest: `hour_utc`, `http_status`, `original_bytes`, `sha256`. The dashboard uses it for data-quality labels.

## 3b. Commits table (Parquet on S3, `commits/`, partitioned by `repo_id`)

One row per commit, produced by exploding each `PushEvent`'s `payload.commits` array. Streamlit reads only the selected repo's partition. It is a drill-down view, **not** an input to any metric.

| Column | Type | Source |
|---|---|---|
| `repo_id` | long | `repo.id` (partition column) |
| `repo_name` | string | `repo.name` |
| `sha` | string | commit `sha` (dedupe key together with `repo_id`) |
| `author_name` | string | commit `author.name` |
| `pusher_login` | string | `actor.login` of the push (who pushed, **not** necessarily who wrote the commit). Commit objects only carry the git author name and email, no GitHub login |
| `message_first_line` | string | first line of commit `message`, truncated |
| `pushed_at` | timestamp (UTC) | the push event's `created_at`. **Verified: commit objects have no commit date**, so label the column "pushed at" |
| `is_distinct` | boolean | commit's `distinct` flag (false = commit was already in the repo via another ref) |
| `is_bot` | boolean | same bot rule as events |
| `push_event_id` | string | top-level `id` of the push |
| `commits_in_push` | int | `payload.size` (total commits in the push). Do **not** use `distinct_size`, it differs from the listed count in ~10% of pushes |
| `commits_listed` | int | length of the `commits` array (max 20). If less than `commits_in_push`, show "N more not listed" |

Verified on two full hours (2025-06-10-15 and 2025-06-11-15, ~87k and ~94k pushes): commit objects have exactly `sha`, `author {name, email}`, `message`, `distinct`, `url`. Max 20 commits listed per push (about 1% of pushes hit the cap, `size` up to 10,000). About 1-2% of pushes list zero commits (e.g. branch or tag operations).

Rules: dedupe on `(repo_id, sha)`, keep the earliest push. Drop author emails. Same commit can appear in several pushes (merges, force pushes). Only commits seen in the pilot window, not full repo history.

## 4. Rules that apply to every layer

- All timestamps are UTC. Weeks start Monday.
- Bots are flagged, not dropped, in the clean layer, so exclusions can be audited. Metrics filter `is_bot = false`.
- Ties for top-3 are sorted by `actor_login`. The share value does not depend on the tie-break.
- A response counts only if the responder is not the item author and not a bot.

## 5. Verified against real events (raw data, 2023-11-01, 45,067 events)

- **Event time vs action time.** The top-level `created_at` is within 0-2 s of the payload time (median 1 s, p95 2 s) for all five event types. Rare outliers exist (an `IssuesEvent` opened 14 h off the issue's `created_at`, a `PullRequestReviewEvent` 22 days off `submitted_at`), so always use the payload timestamps from section 2. A June 2025 sample looked different (a ~34 min gap), so re-check if the pilot range moves to 2025.
- **Actions.** `PullRequestEvent`: opened / closed / reopened. `IssuesEvent`: opened / closed / reopened. `PullRequestReviewEvent`, `IssueCommentEvent`, `PullRequestReviewCommentEvent`: only `created`. Qualifying actions use `opened` and `created` only.
- **Reviews.** `review.state` values: commented 2,670, approved 2,194, changes_requested 300, dismissed 90 (1.7%). **Open decision:** count every review event, or exclude `dismissed`? Default until decided: count all.
- **Comments on PRs.** `payload.issue.pull_request` is present for PR comments (5,484 of 9,183 issue-comment events).
- **`author_association`** (OWNER, MEMBER, COLLABORATOR, CONTRIBUTOR, NONE...) exists on comments and reviews. Not used by the three indicators, but it lets us separate maintainer responses from community responses later, which the proposal lists as a limitation.

## 6. How the batch job applies these rules (src/batch)

- **Window:** metrics only count actions whose own time (`action_at`) falls inside the ingested UTC days. Events stored in `events` may fall outside it (an action recorded in hour 0 that happened the day before), they just are not counted. Effect on 2023-11-01: 32 of 19,275 human actions. It only matters at the edges of the ingested range.
- **Weeks:** `date_trunc('week')`, so Monday UTC. Every cohort repo gets a row for every week in the range, zeros included (`top3_share` NULL = unavailable).
- **`status`:** weekly activity is `final` only when the ingested range covers the whole week. Response metrics are `final` only when every item of the week has had its 7 days of follow-up after the week ended. Otherwise `provisional`. With one day of data everything is `provisional`.
- **Response buckets:** `answered + unanswered + not_yet_eligible = items_opened`. Follow-up time is measured to the end of the ingested range. `answered_within_7d_frac` is over items with at least 7 days of follow-up, NULL if none. The first response must come from someone who is neither the item's author (compared case-insensitively) nor a bot, and not before the item was opened.
- **`low_volume`:** a repo-week with fewer than `LOW_VOLUME_MIN_ACTIONS` (default 10) human actions.
- **Validation (2023-11-01):** weekly activity matches an independent pandas calculation on the `events/` Parquet for 1,680 of 1,698 repos exactly, and the 32-action total difference is fully explained by the window rule above.
