# Open-Source Project Health Monitor: Plan and Agent Context

> Developer reference. Read this first. Source of truth for scope: `big_data_project_proposal.pdf`.
> If this file and the proposal disagree, the proposal wins. Flag the conflict.
> How to run the stack: `README.md`. Data definitions: `docs/data_model.md`.

## 1. What We're Building

A big data pipeline that turns public GitHub activity (GH Archive) into three explainable health indicators per repository, shown on a dashboard.

- **Pilot:** 100 repos (more welcome), 30 consecutive days (cohort chosen after a 7-day feasibility study).
- **Users:** engineering managers and platform teams reviewing dependency risk.
- **Rule:** indicators support review. They never prove a repo is unsafe or abandoned.
- **Data Is Not Live:** it is a replay of historical GH Archive files (simulated streaming). The pipeline is the main deliverable, the dashboard is the visible proof it works.

## 2. The Three Indicators

Qualifying actions = opened PRs, submitted PR reviews, newly created issue/PR comments.
Excluded: stars, forks, watches, pushes, any passive activity. Bots excluded.

| # | Indicator | Definition | Edge Rules |
|---|-----------|------------|------------|
| 1 | Weekly active contributors | Distinct non-bot accounts with a qualifying action in a UTC week | Measures participation, not code authorship |
| 2 | Top-3 contributor share | Actions by the 3 most active non-bot accounts / all qualifying actions that week | Show total actions + contributor count next to the share. Zero activity = `unavailable`. 3 or fewer contributors = 100% by construction, so never raise a risk flag from this alone |
| 3 | Time to first human response | Open time to first comment or review by a non-author, non-bot | Issues and PRs reported **separately**. Show median of answered items, % answered within 7 days (only items with 7 days of follow-up), plus **unanswered** and **not-yet-eligible** counts separately |

Label low-volume or low-coverage results. Withhold automated review flags when evidence is thin.

## 3. Architecture

```
GH Archive -> S3 raw/ -> replay producer -> Kafka -> Spark Structured Streaming -> PostgreSQL -> Streamlit
                    '-> Spark batch job (history + answer key) -> PostgreSQL
                    '-> Spark lifetime job (Historical page aggregates, once per finished week) -> PostgreSQL
                    '-> Parquet commits table on S3 (drill-down, not built yet)
```

The streaming job can also read `raw/` files directly (`--source files`). The batch job recomputes the same metrics for the correctness comparison.

| Layer | Tech | Why |
|-------|------|-----|
| Source | GH Archive hourly files | Free, public, hourly `.json.gz` of GitHub events |
| Object Store | AWS S3 | Durable raw files, optional Spark checkpoints, and the planned commits Parquet table. Bucket `bigdata-gh-health-c54ygc`, `us-east-1` |
| Broker | Apache Kafka (single-node KRaft) | Offset-based recovery, buffering between producer and Spark. Key = repo ID, ordering holds per partition only. Not required at this data size, kept to show the architecture a real streaming system would use |
| Processing | Spark (PySpark 4.3.0): batch job and Structured Streaming | Parsing, validation, event-time windows, stateful response tracking |
| Commits Table | Parquet on S3 (`commits/`), partitioned by `repo_id` | Planned. One row per commit from `PushEvent`s, read only for the selected repo. Parquet is used only for this table |
| Serving | PostgreSQL | Small indexed summary tables, idempotent upserts |
| UI | Streamlit + Plotly | Fast to build, easy to demo. Polls Postgres every 5 s and reruns when new data arrives |
| Packaging | Docker Compose | Everything runs in Docker on a laptop, only S3 is on AWS |

## 4. Stack, APIs, Packages

Every version is pinned in `requirements-spark.txt`, `requirements-dashboard.txt`, `requirements-dev.txt` and `docker/`. Don't use `latest`.

**Language:** Python 3.12 (both images)

**External Data**
- GH Archive: plain HTTP file downloads, **not a REST API**. URL pattern: `https://data.gharchive.org/YYYY-MM-DD-H.json.gz` (hour is `0`-`23`, no zero padding).
- GitHub REST API: used **only** for manually validating sampled issue/PR timelines. Needs a personal token, rate limited, never used for bulk collection.

**Event Types We Parse** (GH Archive `type` field)
- `PullRequestEvent` (action `opened`)
- `PullRequestReviewEvent` (action is `created`, not `submitted`)
- `IssuesEvent` (action `opened`)
- `IssueCommentEvent` (action `created`; covers issue and PR conversation comments)
- `PullRequestReviewCommentEvent` (action `created`; inline review comments)
- `PushEvent` (**not a metric**; only for the planned commits drill-down. The ingest filter keeps it for cohort repos. June 2025 payloads include `commits`, dropped by Nov 2025. Commit objects have `sha`, `author {name, email}`, `message`, `distinct`, `url`, and no commit date. A push lists at most 20 commits, so use `payload.size` for the total. See `docs/data_model.md` section 3b)

Confirm this list and each action value in the feasibility study. Record results in `docs/data_model.md`.

**Spark Image** (`docker/spark/Dockerfile`): `python:3.12-slim-bookworm` + Java 17 + `pyspark==4.3.0` from PyPI. The official `apache/spark` image is not used because it ships Python 3.10, while pyspark 4.3.0 and current pyarrow need 3.11+. Jars are pinned together (change them together or S3 access breaks): `hadoop-aws` 3.5.0 (must match the Hadoop bundled in pyspark 4.3.0), AWS SDK v2 `bundle` 2.35.4, `analyticsaccelerator-s3` 1.3.1, Postgres JDBC 42.7.14, plus the `spark-sql-kafka-0-10_2.13` 4.3.0 jar.

**Python Packages**

| Purpose | Package |
|---------|---------|
| Stream/batch processing | `pyspark==4.3.0`. `transformWithStateInPandas` for stateful metrics |
| Spark pandas APIs, Parquet | `pandas`, `pyarrow`, plus `grpcio`, `grpcio-status`, `googleapis-common-protos`, `protobuf` (pinned in `requirements-spark.txt`) |
| Config | `pyyaml`, one file: `config/config.yaml` |
| Postgres | `psycopg[binary]` (jobs), `sqlalchemy` (dashboard) |
| Dashboard | `streamlit`, `plotly` |
| Ingest and Replay | `requests`, `boto3`, `confluent-kafka`. Run in the Spark image |
| Tests / Lint | `pytest`, `ruff` |
| Benchmarks (later) | `psutil`, `docker stats` output, plain CSV results |

**Containers (Docker Compose):** `postgres`, `kafka`, `spark-master`, `spark-worker` (scalable 1/2/4), `spark-app` (one-off job runner), `dashboard`. All published ports bind to `127.0.0.1`. Postgres and Kafka are not published, and the Spark master port 7077 is not published (it accepts job submissions without auth).

## 5. Data Rules (Apply Everywhere)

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

## 6. Processing Contract

- Replay is **simulated streaming** from historical files. Label it that way everywhere, and preserve source timestamps.
- **Replay pacing is for the proof of concept only.** The whole range sits in `raw/` up front, and the producer publishes one simulated hour per `replay.seconds_per_hour`. In production, new hourly files would be ingested as GH Archive publishes them and Spark would process each as it arrives, with no artificial pacing.
- Summaries are **provisional** until their window closes. Late events and long response durations are fixed by batch reconciliation.
- The **60s** latency target applies to provisional updates, not finalized weekly windows.
- Response-time tracking is stateful, using `transformWithStateInPandas` with a bounded response horizon. The state key is `(repo_id, week the items were opened, item type)` and holds a map `item_number -> (opened, author, first response)`, so each micro-batch writes the full weekly aggregate without an item-level table.
- Spark's default 7-day windows start on Thursday. An explicit 4-day `startTime` offset makes weeks start Monday, in streaming and batch alike.
- Watermarks bound lateness (see Section 10).
- **No exactly-once claim for external writes.** Postgres writes are replay-safe instead:
  - Keys are stable `(repo_id, week_start[, item_type])`, see `db/init.sql`.
  - Write the full aggregate, never deltas, via `INSERT ... ON CONFLICT DO UPDATE`.
  - Write inside a transaction from `foreachBatch`.
- Test partial failure between the Postgres writes (metrics, events) and the commits Parquet write once that table exists.

## 7. Repo Layout

```
gh-repo-health-monitor/
  PROJECT_PLAN.md            <- this file
  README.md                  <- how to run
  Makefile                   <- up / down / logs / ps / psql / reset-db / ingest / batch / live / live-down / live-logs / live-reset / compare / test / lint
  docker-compose.yml
  big_data_project_proposal.pdf
  DESIGN.md  PRODUCT.md      <- dashboard design and product notes
  config/config.yaml         <- central configuration, every tunable value (env vars override it)
  requirements-spark.txt  requirements-dashboard.txt  requirements-dev.txt   <- pinned
  docker/spark/Dockerfile    <- Python 3.12 + Java 17 + pyspark + pinned jars
  docker/dashboard/Dockerfile
  db/init.sql                <- Postgres schema (runs once on first start; `make reset-db` to redo)
  docs/data_model.md         <- schema, event fields, aggregation rules (the data dictionary)
  data/sample/               <- generated sample data (raw hourly files + repos.csv)
  src/
    common/                  <- through.py (finished-weeks rule), settings.py, spark.py, events.py (raw JSON -> flat events, shared), pg.py (idempotent upserts), bots.txt
    ingest/                  <- gharchive.py (pure helpers) + run.py (download, filter to cohort, upload to S3 raw/, manifest)
    batch/                   <- job.py + metrics.py (the 3 indicators, reference for checking streaming), lifetime.py + compact.py (Historical page aggregates, Parquet events layer)
    replay/                  <- producer.py (raw hourly files -> Kafka, event-time order, keyed by repo ID)
    streaming/               <- job.py (entry point, sinks, --source files|kafka), processors.py (stateful processors), logic.py (pure metric math)
    compare/                 <- run.py + diff.py (streaming vs. batch answer key)
    dashboard/               <- app.py, data.py, charts.py, ui.py, style.py, format.py, views/ (overview, repository)
    devdata/                 <- generate_sample.py (sample data and fault injection)
    smoke/                   <- connection checks: Postgres, Spark->Postgres, Spark->S3
    tests/                   <- pytest unit tests
```

## 8. Phases and Tasks

Legend: `[ ]` todo, `[~]` in progress, `[x]` done. Update as you go.

### Phase 1: Profile and Specify
- [x] GitHub repo, AWS S3 bucket, IAM user, ingest pipeline (`make ingest`) validated on 2023-11-01: 45,067 events, 100% identical to the reference Parquet for that day
- [ ] Run the ingest over the agreed date range (see Section 10, "Raw Data Range")
- [ ] 7-day feasibility study: event fields, source coverage, storage needs, event volume
- [ ] Choose the pilot repos (varied activity levels, some similar-purpose pairs for comparison)
- [ ] Confirm the **(verify)** field paths in `docs/data_model.md` against real events
- [ ] Set lateness allowance and response-tracking horizon from feasibility data
- [ ] Define benchmark inputs and compute resources

### Phase 2: Build

**Infrastructure**
- [x] Docker Compose stack: Postgres, Kafka, Spark master + worker, Streamlit. Smoke tests pass against the real S3 bucket and the local cluster
- [x] Postgres schema (`db/init.sql`), settings and SparkSession helper (`src/common/`)

**Batch**
- [x] Ingest: cohort filter, validation, manifest, upload to S3 `raw/`
- [x] Spark batch job (`make batch`): reads `raw/`, keeps the 5 qualifying event types, flags bots, dedupes, computes the 3 indicators per repo per Monday-week, upserts into Postgres. Unit tested against hand-computed answers. Run on 2023-11-01 (22,173 qualifying events, 5,000 repos): idempotent on rerun, and weekly activity matches an independent pandas calculation for 1,680 of 1,698 repos exactly. The 32-of-19,275 difference is events whose action time is before the ingested day, which only matters at range edges

**Streaming**
- [x] Streaming implementation of the 3 indicators: two `transformWithStateInPandas` processors in event-time mode (weekly activity, response tracking), `foreachBatch` upserts of full aggregates, supporting `events` rows, duplicates ignored inside the state, weeks finalized by timers when the watermark passes them. Metric math in `src/streaming/logic.py`, written independently of the batch code
- [x] Replay producer and Kafka: `make live` runs the producer (`--follow`, resumes from `replay_state`) and the consumer as compose services: it publishes each raw event, keyed by repo ID, in event-time order at `replay.seconds_per_hour`, and the consumer reads the topic with the same metric code and checkpoints offsets in the `checkpoints` volume. Event-time ordering fixes the earlier file-order problem
- [x] Batch vs. streaming comparison harness (`make compare`): recomputes batch in memory from the same raw files and diffs it against Postgres. Hard fields must match, cutoff-dependent fields are reported separately, exit code 0/1. On the sample data after a Kafka run: no differences
- [~] Remaining validation: run `make compare` with injected faults (duplicate, out-of-order, too-late events via `src/devdata`), run on real S3 data, restart and recovery tests, more than one partition / worker, latency and throughput measurement
- Known gaps: streaming `final` means "the week closed" while batch `final` means "7 days of follow-up", so `status` is not compared. The bot filter is still a suffix rule plus a short list (see Risks)

**Dashboard**
- [x] Streamlit, Postgres only: overview heatmap/table of repos for a chosen week (click to open), repo page with indicator tiles, weekly charts, the activity behind the numbers with links to the real issues and PRs, data-quality labels (provisional, low volume, no activity, "3 or fewer contributors"), and a Live toggle that polls every 5 s
- [ ] Repo-vs-repo comparison view, seed labels, per-day view
- [ ] Review flags (only after batch results exist and look right)

**Commits Drill-Down (Last)**
- [ ] Explode `PushEvent` commits to one row each, dedupe on `(repo_id, sha)`, write Parquet partitioned by `repo_id`, show as a table when a repo is selected. Label the time column "pushed at". Drop author emails. Show "N more not listed" when a push exceeds the cap. The dashboard container then needs read-only S3 access

### Phase 3: Benchmark and Validate

| Test | What to Do | Pass Condition |
|------|-----------|----------------|
| Scalability | Raise input and replay rate. Run with 1, 2, 4 workers where resources allow | Report throughput, backlog, memory, resource totals, speedup, max stable rate |
| Performance | 30-min steady-load run. Measure events/sec and delay from Kafka ingestion to committed summary update | p95 < 60s with stable backlog. Report source publication delay separately |
| Correctness | Batch vs. streaming on identical deduped inputs and cutoffs. Inject duplicate, out-of-order, too-late events | Counts, shares, response timestamps match. Mismatches explained |
| Recovery | Restart a worker, restart the streaming app, inject a failure between sink writes | No missing accepted events, no duplicate effects. Record recovery time |
| Metric Validity | Manually inspect 20 issue + 20 PR timelines against GitHub (include unanswered and bot/self responses) | Every mismatch investigated. Collection gaps separated from processing errors |

Scale caveat: several containers on one laptop show distributed execution, not capacity beyond one machine. Label any production-scale numbers as **projections**.

### Phase 4: Analyze and Deliver
- [ ] 3+ repo case studies with comparable windows, charts, limitations, and an action or "evidence insufficient"
- [ ] Business report (lead with findings and actions) and slides
- [ ] Live demo script: ingestion, metric update, restart recovery (`make live-reset` between runs)
- [ ] Final README, tests passing, pinned deps, config examples

**Stretch (only if time):** longer historical baseline, wider ecosystem coverage, a general cleaned-event Parquet layer.

## 9. Conventions for Agents

- **Read Before Writing.** Check `docs/data_model.md` for definitions. Don't invent metric rules.
- **Don't Change Metric Definitions** (Section 2) without team sign-off. Propose in a note instead.
- **Independent Metric Code.** Batch and streaming implement the metrics independently, each from the written definitions. That is what makes the correctness comparison meaningful. Share only plumbing (settings, parsing, bot detection, the Monday week-start helper), never the metric math.
- Keep modules small and testable. Put pure functions in `src/common/` when more than one stage needs them.
- No hardcoded config. Every tunable value lives in `config/config.yaml`, read through `src/common/settings.py`. Environment variables (`ENV_OVERRIDES` in settings.py) and job flags override it. Text lists (cohort, bots) stay in `src/common/`.
- Never commit secrets or tokens. Use `.env` and keep `.env.example` current. AWS credentials come from the AWS CLI at run time (`make` exports short-lived ones), never from files in the repo.
- Use the `make` targets. Rebuild and rerun a batch after touching Dockerfiles or jar versions. Run `make test` and `make lint` before declaring done.
- Spark jar versions are pinned together in `docker/spark/Dockerfile`. Change them together.
- Bind any new published port to `127.0.0.1`.
- Pin dependencies. Add tests with each feature.
- Log data-quality issues (missing hours, schema surprises) to `docs/feasibility.md` rather than silently working around them.
- Update the checkboxes in Section 8 when you finish something.

## 10. Decisions and Open Items

| Decision | Answer |
|----------|--------|
| 30-day window | **2025-06-01 to 2025-06-30 (UTC), provisional.** Moved to pre-drop data (GH Archive volume fell ~90% by late 2025, see Section 11). 718/720 hourly files exist, 2025-06-12 hours 17 and 18 return 404 (record as a manifest gap). ~56 GB compressed raw for the full window |
| Repo Cohort | **5,000 repos, locked for cost.** Chosen from a Nov 2023 census (10.2M repos), stratified by activity, in `sample/repos.csv` on S3. `sample/seeds.csv` has 27 hand-labeled repos (8 abandoned, 8 thriving, 7 mature-stable, 1 at-risk, 3 hard cases) used as ground truth for metric validity and case studies. Full firehose is ~570 GB downloaded for 8 months vs ~11 GB stored after filtering |
| Reference Data | Already-flattened events for 8 months (2023-11 to 2024-06, ~0.83-1.14M events/month) exist as Parquet on S3. Its schema has no per-comment timestamp and no commit sha/message, so the commits drill-down needs a different source or must change. It has `author_association`, `merged`, `release_tag` |
| Raw Data Range | **Open.** The pipeline is validated on 2023-11-01. A day takes ~5 min with 4 workers (network-bound, ~46 MB of cohort data per day in S3). Suggested: start with Nov 2023 (30 days), try `--workers 12` |
| Raw Data Filtering | **Filter on ingest.** Each hourly archive is streamed (nothing stored locally), every cohort-repo event is kept unchanged as gzipped JSONL at `raw/year=/month=/day=/hour=.json.gz`, with a manifest record per hour in `raw/_manifest/` (URL, HTTP status, size, SHA-256, event counts, S3 key). Resumable. Originals stay available from GH Archive |
| Bot Filter | **Partly done.** Suffix rule plus a reviewed list in `src/common/bots.txt`. Name heuristics for logins ending in `bot`, `-bot`, `robot` or containing `continuous-integration` are still open and change response metrics, so they need team sign-off |
| Lateness / Watermark | **1 hour, provisional.** `streaming.lateness`. Revisit with the feasibility study |
| Response Horizon | **30 days after the week ends, provisional.** `streaming.response_horizon_days`. State for a week is dropped then |
| Streaming Design | All three indicators in `transformWithStateInPandas` (event-time mode). `foreachBatch` upserts of the full aggregate, so a batch rerun reconciles streaming rows. Kafka source with offsets checkpointed in a local volume (`--checkpoint-base`, local mode). The file source (`--source files`, one hourly file per micro-batch, S3 checkpoints by default) remains available |
| Configuration | **One plain YAML file.** Hydra adds overrides and sweeps we don't need, and fights `spark-submit` and Make as entry points. `${section.key}` references compose values, env vars and job flags override. The Postgres container still reads credentials from `.env` |
| Object Store | **Real AWS S3.** Budget cap ~$15 total (team has ~$100 in credits, balance not verified). Run heavy Spark jobs in the same region as the bucket to avoid egress. Delete the bucket and close the account after the final demo. Bucket `bigdata-gh-health-c54ygc`, `us-east-1`, created 2026-11-13 (public access blocked, SSE-S3, lifecycle rule aborts incomplete multipart uploads after 2 days). Prefixes: `raw/`, `commits/`, `checkpoints/` |
| Kafka | **Built.** Single-node KRaft. Not required at this data size, included for a fuller pipeline. Everything downstream of ingest is identical either way |
| Dashboard | **Streamlit.** Python-only, one container, reads Postgres directly (plus read-only S3 for the commits table once built). No FastAPI layer unless a non-Streamlit client appears |
| Where It Runs | **Docker Compose on a laptop.** Only S3 is on AWS. Postgres is a local container |
| Orchestration | Plain scripts + Makefile |
| Parquet Usage | The compacted events layer (`events/`, input of the lifetime job) and the planned commits table. Streaming and the weekly batch job read raw JSON. Supporting events live in the Postgres `events` table |
| Spark Jobs | One streaming app does clean + metrics, plus a separate batch job that is the reference for correctness, plus the lifetime job (`src/batch/lifetime.py`) for cohort-wide aggregates that need unbounded state (lifetime distinct contributors, all-time top-3 share, lifetime medians). It reuses `src/batch/metrics.py` and runs when the set of finished weeks changes (`src/common/through.py`, the same rule the dashboard uses). It is incremental: `src/batch/compact.py` turns new raw days into a Parquet events layer (`events/`, partitioned by UTC day, a cache of `raw/`), the job reads only the events since its last cutoff, and merges them into state tables in Postgres (`lifetime_actor_weeks`: human actions per repo, person and week. `lifetime_items`: when each issue or PR was opened and first answered). It then recomputes the touched repos and weeks into `repo_lifetime` and `cohort_week_totals`. A full recompute from the events (`repo_lifetime(events)`) is the answer key the incremental path is tested against. The state is rebuilt when missing, when the cutoff moves back, or after a half-finished run (`lifetime_meta.pending_through` differs from `state_through`). The dashboard never aggregates events. Ingest is plain Python, not Spark |
| Network Exposure | `127.0.0.1` only. Postgres, Kafka and Spark master port 7077 are not published |
| Week Start | Monday, via an explicit `startTime` offset in Spark windows |
| Multi-Host Benchmark | **Open.** Which machines or cloud hosts are available |
| Demo Seed | **Open.** A `pg_dump` seed so a demo laptop can skip the pipeline |

## 11. Risks

- **GH Archive Gaps or Format Drift:** the manifest and coverage gate catch these. Have a fallback date range.
- **GH Archive Volume Drop After Mid-2025:** same-slot samples (Wed 15:00 UTC) show qualifying events of 46.9k (Jun 2024), 31.7k (Jun 2025), 22.0k (Nov 2025), 3.4k (Oct 2026). By Nov 2025 `PushEvent` payloads also lost `commits`, `size`, `distinct_size`. Cause unconfirmed, single-hour samples only. Don't move the window to late 2025 or later without re-checking volume. Fields our metrics use (`actor`, `repo`, `issue`, `comment`) are unchanged.
- **Raw Storage Size:** ~56 GB compressed for the 30-day window (~1.9 GB/day). Filter to the cohort early.
- **Response-Time State Growth:** capped by the 30-day horizon timer, which emits the final row and drops the state.
- **Replay Order:** Spark's file source replays files by modification time, so out-of-order files close weeks early and drop events (seen on the sample data, and `make ingest` uploads with concurrent workers). The Kafka path avoids this because the producer sends events in event-time order. Only relevant if `--source files` is used on S3 data.
- **Version Mismatches (Spark, Hadoop, AWS SDK, Kafka jar):** resolved for S3, Postgres and Kafka and covered by the batch and streaming runs. Re-run after any version change.
- **Bot Leakage (affects indicator 3):** the `[bot]` suffix rule misses automation accounts. On 2023-11-01 the accounts giving the most "first responses" included `k8s-ci-robot` (30 items, median 8 s), `elasticsearchmachine`, `metasmoke`, `pirate-bot`, `codecov-commenter`, `liferay-continuous-integration` and `moosebuild`. Until the reviewed list and heuristics cover these, median response times for kubernetes, rust, elasticsearch and similar repos are unreliable. Indicators 1 and 2 are inflated by the same accounts, to a lesser degree.
- **Laptop Resources:** Docker images and caches are large (the Spark image alone pulls ~1 GB of jars and packages). A full disk crashed Docker Desktop once. Keep free space above ~20 GB and plan worker counts and data sizes around available RAM. Don't promise capacity we can't show.
- **Results Live Locally:** the Postgres volume is local to one laptop. Keep a `pg_dump` seed so the demo doesn't depend on re-running the pipeline.
