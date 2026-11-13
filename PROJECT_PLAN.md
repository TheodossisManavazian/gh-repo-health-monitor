# Open-Source Project Health Monitor: Plan & Agent Context

> Read this first. Source of truth for scope: `big_data_project_proposal.pdf`.
> If this file and the proposal disagree, the proposal wins. Flag the conflict.

## 1. What We're Building

A big data pipeline that turns public GitHub activity (GH Archive) into three
explainable health indicators per repository, shown on a dashboard.

- **Pilot:** 100 repos, 30 consecutive days (cohort chosen after a 7-day feasibility study).
- **Users:** engineering managers and platform teams reviewing dependency risk.
- **Rule:** indicators support review. They never prove a repo is unsafe or abandoned.

## 2. The Three Indicators

Qualifying actions = opened PRs, submitted PR reviews, newly created issue/PR comments.
Excluded: stars, forks, watches, pushes, any passive activity. Bots excluded.

| # | Indicator | Definition | Edge rules |
|---|-----------|------------|------------|
| 1 | Weekly active contributors | Distinct non-bot accounts with a qualifying action in a UTC week | Measures participation, not code authorship |
| 2 | Top-3 contributor share | Actions by the 3 most active non-bot accounts / all qualifying actions that week | Show total actions + contributor count next to the share. Zero activity = `unavailable`. 3 or fewer contributors = 100% by construction, so never raise a risk flag from this alone |
| 3 | Time to first human response | Open time to first comment or review by a non-author, non-bot | Issues and PRs reported **separately**. Show median of answered items, % answered within 7 days (only items with 7 days of follow-up), plus **unanswered** and **not-yet-eligible** counts separately |

Label low-volume or low-coverage results. Withhold automated review flags when evidence is thin.

## 3. Architecture

```
GH Archive -> S3 raw files -> [Replay producer -> Kafka]* -> Spark (cleans + computes metrics)
                                                              '-> PostgreSQL (summaries + supporting events) -> Dashboard

* Kafka path is added last. Until then Spark reads the S3 raw files directly.
A separate Spark batch job recomputes the same metrics from raw for the correctness comparison.
Spark also writes a per-commit table (one row per commit, from PushEvents) to Parquet on S3
(`commits/`, partitioned by repo_id). Streamlit reads it for the repo drill-down view. Built after the metrics.
```

| Layer | Tech | Why |
|-------|------|-----|
| Source | GH Archive hourly files | Free, public, hourly `.json.gz` of GitHub events |
| Object store | AWS S3 (decided) | Durable raw files, cleaned history, Spark checkpoints. Estimated cost: ~$1-3/month storage for 56-100 GB, plus egress if data is pulled out of AWS |
| Broker | Apache Kafka (KRaft, no ZooKeeper), **added last** | Buffers replay bursts, offset-based recovery. Key = repo ID. Ordering holds per partition only. **Not strictly required** for this data size: included to make the project a fuller big data pipeline. Until it is added, Spark reads the S3 files directly |
| Processing | Spark Structured Streaming (PySpark) | Parsing, validation, event-time windows, stateful response tracking |
| Commits table | Parquet on S3 (`commits/`), partitioned by `repo_id` | Spark explodes each `PushEvent`'s commit list into one row per commit. Streamlit reads only the selected repo's rows (and only needed columns) when a user clicks a repo. Parquet is used **only** for this table. Metrics, supporting events and coverage stay in Postgres. Built **after** the three metrics work |
| Serving | PostgreSQL | Small indexed summary tables, idempotent upserts |
| UI | Streamlit + Plotly | Fast to build, easy to demo |
| Packaging | Docker Compose | Reproducible local demo |

## 4. Stack, APIs, Packages

Pin every version in `requirements.txt` / `docker-compose.yml`. Don't use `latest`.
Verify versions against the registries before pinning. Versions below are the intended
targets, not confirmed.

**Language:** Python 3.11+

**External data**
- GH Archive: plain HTTP file downloads, **not a REST API**.
  URL pattern: `https://data.gharchive.org/YYYY-MM-DD-H.json.gz` (hour is `0`-`23`, no zero padding).
- GitHub REST API: used **only** for manually validating sampled issue/PR timelines.
  Needs a personal token, rate limited, never used for bulk collection.

**Event types we parse** (GH Archive `type` field)
- `PullRequestEvent` (action `opened`)
- `PullRequestReviewEvent` (action `created` in the 2025-06-10-15 sample, not `submitted`; confirm in feasibility study)
- `IssuesEvent` (action `opened`)
- `IssueCommentEvent` (action `created`; covers issue and PR conversation comments)
- `PullRequestReviewCommentEvent` (action `created`; inline review comments)
- `PushEvent` (**not a metric**; only used for the commits drill-down table. The ingest filter must keep it for cohort repos. June 2025 payloads include `commits`; this field was dropped by Nov 2025. Verified on 2 sample hours: commit objects have `sha`, `author {name, email}`, `message`, `distinct`, `url`, and **no commit date**. A push lists at most 20 commits. Use `payload.size` for the total, not `distinct_size`. See `docs/data_model.md` section 3b)

Confirm this list and each action value in the feasibility study. Record it in the data dictionary.

**Python packages**
| Purpose | Package |
|---------|---------|
| Download + manifest | `httpx` or `requests`, `boto3`, `hashlib` (stdlib) |
| Kafka producer | `confluent-kafka` |
| Stream processing | `pyspark` 4.3.x (checked on PyPI 2026-11-13: 4.3.0) + `hadoop-aws` 3.5.x (match the Hadoop version bundled in the Spark image). `spark-sql-kafka-0-10_2.13` 4.3.0 only when Kafka is added. Docker image: `apache/spark:4.3.0-scala2.13-java17-python3-ubuntu`. Use Spark's `transformWithStateInPandas` for stateful metrics (Python supported) |
| Postgres writes | `psycopg[binary]` (v3) |
| Dashboard | `streamlit`, `plotly`, `pandas`, `sqlalchemy` |
| Batch reference + local analysis | `pyarrow` (read Parquet). The batch reference is a plain Spark batch job, written separately from the streaming code |
| Config | `pydantic-settings` or `python-dotenv` |
| Tests / lint | `pytest`, `ruff` |
| Benchmarks | `psutil`, `docker stats` output, plain CSV results |

**Containers (Docker Compose):** `kafka` (KRaft, **undecided, see Section 10**), `minio` (optional, offline demo only), `postgres`, `spark-master`,
`spark-worker` (scalable 1/2/4), `spark-app` (submits job), `producer`, `dashboard`.

## 5. Data Rules (apply everywhere)

- Timestamps: normalize to UTC. Weeks are UTC weeks. State the week-start convention in the data dictionary.
- Dedupe on GH Archive event `id`.
- **Response time uses payload timestamps**, not the event's top-level `created_at`: compare `payload.comment.created_at` (or review time) against `payload.issue.created_at` / `payload.pull_request.created_at`. In a sample event the top-level `created_at` was ~34 min later than the real action. Re-check across a larger sample and record the result in `docs/data_dictionary.md`.
- Top-3 ties are sorted alphabetically by login. The share value is the same either way, this only affects which names are displayed.
- Keep a **manifest** of expected hours: download status, size, checksum. Missing hours are recorded, never silently skipped.
- Bot filter: account-name rules (e.g. login ends in `[bot]`) plus a reviewed exclusion list in `config/bots.txt`. Some automation will slip through. Document that.
- Preserve source references (archive file + line) on cleaned events.
- A repo's first observed event is **not** its creation date.
- Coverage gate: if archive gaps or event-count anomalies are bad, fall back to an earlier validated period.

## 6. Processing Contract

- Replay is **simulated streaming** from historical files. Label it that way everywhere, and preserve source timestamps.
- Summaries are **provisional** until their window closes. Late events and long response durations are fixed by batch reconciliation.
- The **60s** latency target applies to provisional updates, not finalized weekly windows.
- Response-time tracking is stateful: keyed by (repo, issue/PR). Use `transformWithStateInPandas` (Spark 4.x, supports state variables, timers and TTL eviction), with a bounded response-tracking horizon set by the feasibility study.
- Use Spark watermarks. Set the lateness allowance from the feasibility study.
- **No exactly-once claim for external writes.** Make Postgres writes replay-safe instead:
  - Keys are stable `(repo_id, window_start, metric)`.
  - Write the full aggregate, never deltas, via `INSERT ... ON CONFLICT DO UPDATE`.
  - Write inside a transaction from `foreachBatch`.
- Test partial failure between the Parquet write and the Postgres write.

## 7. Repo Layout (target)

```
bigdata/
  PROJECT_PLAN.md            <- this file
  big_data_project_proposal.pdf
  README.md                  <- how to run (required deliverable)
  docker-compose.yml
  requirements.txt           <- pinned
  .env.example
  config/
    repos.txt                <- cohort of 100 repos
    bots.txt                 <- reviewed bot exclusion list
    settings.yaml            <- dates, lateness, horizon, kafka topic, etc.
  docs/
    data_dictionary.md       <- event types, actions, exclusions, aggregation rules
    feasibility.md           <- 7-day study results
    benchmarks/              <- CSVs + notes
  src/
    ingest/                  <- download GH Archive, filter cohort, write manifest, upload raw to S3
    replay/                  <- S3 -> Kafka producer (rate controlled)
    streaming/               <- Spark job: parse, validate, dedupe, windows, state
    batch/                   <- batch reference implementation (same metrics, for correctness checks)
    serving/                 <- Postgres schema + upsert logic
    dashboard/               <- Streamlit app
  tests/
  benchmarks/                <- scripts that drive scale/perf/recovery runs
  report/                    <- business report + slides
```

## 8. Phases and Tasks

Status legend: `[ ]` todo, `[~]` in progress, `[x]` done. Update this as you go.

### Phase 1: Profile and Specify
- [~] Ingestion: pull GH Archive hours, build manifest (Simon)
- [ ] 7-day feasibility study: event fields, source coverage, storage needs, event volume
- [ ] Choose 100 repos (varied activity levels, some similar-purpose pairs for comparison)
- [ ] Choose the 30-day window (must pass the coverage gate)
- [ ] Write `docs/data_dictionary.md` (event types, actions, exclusions, bot rules, aggregation rules)
- [ ] Set lateness allowance and response-tracking horizon from feasibility data
- [ ] Define benchmark inputs and compute resources

### Phase 2: Build

**Build order (decided):**
1. **Milestone 1: batch.** Ingest to S3, Spark batch job computes the 3 metrics from raw, writes Postgres, Streamlit shows real numbers. This is already a working product.
2. **Milestone 2: streaming.** Spark streaming app with state, same metrics, checked against the batch results. Streaming is the riskiest part and the first thing to scale back if time runs short (fallback: hourly batch refreshes, stated plainly in the report).
3. **Milestone 3 (last):** commits drill-down (Parquet), then Kafka in front of the streaming app.

- [ ] `docker-compose.yml` with Kafka, MinIO, Postgres, Spark
- [ ] Ingest: cohort filter, validation, upload raw to S3
- [ ] Replay producer: rate-controlled, keyed by repo ID
- [ ] Spark job: parse, validate, UTC, dedupe, bot filter, write Parquet
- [ ] **Batch reference implementation of all 3 indicators first** (Spark batch job over the Parquet history, written independently of the streaming state logic)
- [ ] Streaming implementation of the 3 indicators
- [ ] Postgres schema + idempotent upserts
- [ ] Dashboard: repo comparison, over-time view, links to supporting events, data-quality labels
- [ ] Review flags (only after batch reference results exist and agree)
- [ ] Commits drill-down (after the metrics work): explode `PushEvent` commits to one row each, dedupe on `(repo_id, sha)`, write Parquet partitioned by `repo_id`, show as a table when a repo is selected. Label the time column "pushed at" unless a real commit date exists. Drop author emails. Show "N more not listed" when a push exceeds the cap

### Phase 3: Benchmark and Validate

| Test | What to do | Pass condition |
|------|-----------|----------------|
| Scalability | Raise input and replay rate. Run with 1, 2, 4 workers where resources allow | Report throughput, backlog, memory, resource totals, speedup, max stable rate |
| Performance | 30-min steady-load run. Measure events/sec and delay from Kafka ingestion to committed summary update | p95 < 60s with stable backlog. Report source publication delay separately |
| Correctness | Batch vs. streaming on identical deduped inputs and cutoffs. Inject duplicate, out-of-order, too-late events | Counts, shares, response timestamps match. Mismatches explained |
| Recovery | Restart a worker, restart the streaming app, inject a failure between sink writes | No missing accepted events, no duplicate effects. Record recovery time |
| Metric validity | Manually inspect 20 issue + 20 PR timelines against GitHub (include unanswered and bot/self responses) | Every mismatch investigated. Collection gaps separated from processing errors |

Scale caveat: several containers on one laptop show distributed execution, not capacity beyond one machine.
Label any production-scale numbers as **projections**.

### Phase 4: Analyze and Deliver
- [ ] 3+ repo case studies with comparable windows, charts, limitations, and an action or "evidence insufficient"
- [ ] Business report (lead with findings and actions)
- [ ] Slides
- [ ] Live demo script: ingestion, metric update, restart recovery
- [ ] Final README, tests passing, pinned deps, config examples

**Stretch (only if time):** longer historical baseline, wider ecosystem coverage.

## 9. Conventions for Agents

- **Read before writing.** Check `docs/data_dictionary.md` and `config/settings.yaml` for definitions. Don't invent metric rules.
- **Don't change metric definitions** (Section 2) without team sign-off. Propose in a note instead.
- Keep modules small and testable. Pure functions for metric logic so the batch and streaming paths **share** the same definitions where possible.
- Every config value (dates, repos, topic names, thresholds) lives in `config/` or `.env`. No hardcoding.
- Never commit secrets or tokens. Use `.env` and keep `.env.example` current.
- Pin dependencies. Add tests with each feature. Run `pytest` and `ruff` before declaring done.
- Log data-quality issues (missing hours, schema surprises) to `docs/feasibility.md` rather than silently working around them.
- Update the checkboxes in Section 8 when you finish something.

## 10. Open Decisions

Resolve these in Phase 1 and record the answer here.

| Decision | Options | Answer |
|----------|---------|--------|
| 30-day window dates | Moved to pre-drop data (GH Archive volume fell ~90% by late 2025, see Section 11) | **2025-06-01 to 2025-06-30 (UTC)**, provisional. Availability check: 718/720 hourly files exist, 2025-06-12 hours 17 and 18 return 404. Record these as a manifest gap. ~56 GB compressed raw for the full window |
| Repo cohort | TBD | |
| Lateness allowance / watermark | From feasibility study | |
| Response-tracking horizon | From feasibility study | |
| Object store | MinIO vs. real S3 | **Real AWS S3 (decided).** One of the main reasons: the team has ~$100 in AWS free credits (stated by the team, balance not verified). Budget cap ~$15 total, set an AWS budget alert at ~$10. Run heavy Spark jobs in the same region as the bucket to avoid egress. Delete the bucket after the final demo. **Bucket `bigdata-gh-health-c54ygc`, region `us-east-1`, created 2026-11-13** (public access blocked, SSE-S3 encryption, lifecycle rule aborts incomplete multipart uploads after 2 days). Planned prefixes: `raw/` (cohort events + manifest), `commits/` (Parquet commit table), `checkpoints/`. Keep bucket name, region and credentials in `.env`, never in code. MinIO is optional for an offline laptop demo only, selected by config |
| Kafka | Keep (matches proposal, gives lag/p95 metrics, adds a container) vs. drop (Spark reads S3 files directly, simpler, weaker streaming story) | **Kept in the draft, built last.** Build with a Spark file source over S3 first, then add Kafka as the final piece (adds the replay/backlog/lag story and makes the project more big-data). Everything downstream of ingest is identical either way |
| Dashboard | Streamlit vs. Grafana vs. FastAPI + React | **Streamlit (decided).** Python-only, one container, reads Postgres directly (plus read-only S3 for the commits table). A custom frontend can be layered on later without touching the pipeline |
| API layer (FastAPI) | Add a REST API between Postgres and the UI, or have Streamlit query Postgres directly | **No FastAPI (decided).** Streamlit reads Postgres directly. Add FastAPI only if a non-Streamlit client appears |
| Where it runs | Hosted (EC2/EMR/RDS) vs. Docker | **Everything in Docker Compose on a laptop (decided).** Only S3 is on AWS. No hosted compute, no RDS |
| Postgres | Local container vs. AWS RDS | **Docker container (decided).** Spark computes, Postgres serves fast lookups to the dashboard. To avoid rerunning the whole pipeline on each demo laptop, keep a `pg_dump` seed file plus the cleaned Parquet in S3: `make demo-fast` loads the dump, `make demo-live` runs the pipeline on a small slice |
| Orchestration | Airflow vs. plain scripts | **Plain scripts + Makefile (decided)** |
| Data model | | Draft in `docs/data_model.md` |
| Parquet usage | Cleaned-history layer vs. commits table only vs. none | **Commits table only (decided).** No general cleaned-event Parquet layer: streaming and batch both read raw filtered JSON. Parquet holds the per-commit drill-down table because it is a real, read-on-demand use (partition by repo, read only needed columns). Supporting events stay in a Postgres `events` table. Streamlit gets read-only S3 access for this one table, so "Streamlit reads Postgres only" no longer holds |
| Spark jobs | One app vs. separate clean + metrics jobs | **One streaming app does clean + metrics (decided)**, plus a separate batch reference job for the correctness comparison. Simon's ingest script is plain Python, not Spark |
| Multi-host benchmark | Which machines or cloud hosts are available | |
| Week-start convention | Monday (ISO) | **Monday (decided).** Spark's default 7-day windows start on Thursday, so set an explicit 4-day `startTime` offset in streaming and batch alike |
| Cohort size | 100 to start | **100 is the starting size, more repos welcome** if the pipeline handles them |
| Batch reference engine | DuckDB vs. Spark batch | **Spark batch (decided).** DuckDB dropped as an extra dependency |

## 11. Risks

- **GH Archive gaps or format drift:** the manifest and coverage gate catch these. Have a fallback date range.
- **GH Archive volume dropped after mid-2025.** Same-slot samples (Wed 15:00 UTC): qualifying events 46.9k (Jun 2024), 31.7k (Jun 2025), 22.0k (Nov 2025), 3.4k (Oct 2026). By Nov 2025 `PushEvent` payloads also lost `commits`, `size`, `distinct_size`. Cause unconfirmed. Single-hour samples only. Pilot window is therefore set in June 2025. Do not move it to late 2025 or later without re-checking volume. Fields our metrics use (`actor`, `repo`, `issue`, `comment`) are unchanged.
- **Raw storage size:** ~56 GB compressed for the 30-day window (~1.9 GB/day). Filter to the cohort early. Keep full raw only if disk allows, otherwise keep raw for the cohort and the manifest for everything.
- **Response-time state grows unbounded:** cap with the horizon plus state TTL.
- **Spark + Kafka + S3 version mismatches:** pin the `--packages` coordinates and Hadoop version together. Test early.
- **Bot leakage:** manual timeline checks surface it. Keep `config/bots.txt` reviewable.
- **Laptop resource limits:** plan worker counts and data sizes around available RAM. Don't promise capacity we can't show.
