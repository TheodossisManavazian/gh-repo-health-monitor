# Open-Source Project Health Monitor: Plan & Agent Context

> Read this first. Source of truth for scope: `big_data_project_proposal.pdf`.
> If this file and the proposal disagree, the proposal wins. Flag the conflict.
> How to run the stack: `README.md`. Data definitions: `docs/data_model.md`.

## 1. What We're Building

A big data pipeline that turns public GitHub activity (GH Archive) into three
explainable health indicators per repository, shown on a dashboard.

- **Pilot:** 100 repos (more welcome), 30 consecutive days (cohort chosen after a 7-day feasibility study).
- **Users:** engineering managers and platform teams reviewing dependency risk.
- **Rule:** indicators support review. They never prove a repo is unsafe or abandoned.
- **Data is not live.** It is a replay of historical GH Archive files (simulated streaming). The pipeline is the main deliverable, the dashboard is the visible proof it works.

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
| Object store | AWS S3 (decided) | Durable raw files, Spark checkpoints, and the commits Parquet table. Estimated cost: ~$1-3/month storage for 56-100 GB, plus egress if data is pulled out of AWS |
| Broker | Apache Kafka (KRaft, no ZooKeeper), **added last** | Buffers replay bursts, offset-based recovery. Key = repo ID. Ordering holds per partition only. **Not strictly required** for this data size: included to make the project a fuller big data pipeline. Until it is added, Spark reads the S3 files directly |
| Processing | Spark (PySpark): batch job first (Milestone 1), then Structured Streaming (Milestone 2) | Parsing, validation, event-time windows, stateful response tracking |
| Commits table | Parquet on S3 (`commits/`), partitioned by `repo_id` | Spark explodes each `PushEvent`'s commit list into one row per commit. Streamlit reads only the selected repo's rows (and only needed columns) when a user clicks a repo. Parquet is used **only** for this table. Metrics, supporting events and coverage stay in Postgres. Built **after** the three metrics work |
| Serving | PostgreSQL | Small indexed summary tables, idempotent upserts |
| UI | Streamlit + Plotly | Fast to build, easy to demo |
| Packaging | Docker Compose | Reproducible local demo. Everything runs in Docker on a laptop, only S3 is on AWS |

## 4. Stack, APIs, Packages

Every version is pinned in `requirements-spark.txt`, `requirements-dashboard.txt`,
`requirements-dev.txt` and `docker/`. Don't use `latest`. Versions below were checked
against PyPI / Maven / Docker Hub on 2026-11-13.

**Language:** Python 3.12 (both images)

**External data**
- GH Archive: plain HTTP file downloads, **not a REST API**.
  URL pattern: `https://data.gharchive.org/YYYY-MM-DD-H.json.gz` (hour is `0`-`23`, no zero padding).
- GitHub REST API: used **only** for manually validating sampled issue/PR timelines.
  Needs a personal token, rate limited, never used for bulk collection.

**Event types we parse** (GH Archive `type` field)
- `PullRequestEvent` (action `opened`)
- `PullRequestReviewEvent` (action is `created`, not `submitted`; confirmed on 2023-11-01 and June 2025 samples)
- `IssuesEvent` (action `opened`)
- `IssueCommentEvent` (action `created`; covers issue and PR conversation comments)
- `PullRequestReviewCommentEvent` (action `created`; inline review comments)
- `PushEvent` (**not a metric**; only used for the commits drill-down table. The ingest filter must keep it for cohort repos. June 2025 payloads include `commits`; this field was dropped by Nov 2025. Verified on 2 sample hours: commit objects have `sha`, `author {name, email}`, `message`, `distinct`, `url`, and **no commit date**. A push lists at most 20 commits. Use `payload.size` for the total, not `distinct_size`. See `docs/data_model.md` section 3b)

Confirm this list and each action value in the feasibility study. Record results in `docs/data_model.md`.

**Spark image** (`docker/spark/Dockerfile`): built on `python:3.12-slim-bookworm` + Java 17 + `pyspark==4.3.0` from PyPI.
We do **not** use the official `apache/spark` image because it ships Python 3.10, while pyspark 4.3.0 and current pyarrow need 3.11+.
Jars are pinned together (change them together or S3 access breaks): `hadoop-aws` 3.5.0 (must match the Hadoop 3.5.0 bundled in pyspark 4.3.0),
AWS SDK v2 `bundle` 2.35.4, `analyticsaccelerator-s3` 1.3.1 (a compile dependency of hadoop-aws 3.5.0, found by the S3 smoke test), Postgres JDBC 42.7.14.

**Python packages**
| Purpose | Package |
|---------|---------|
| Stream/batch processing | `pyspark==4.3.0`. Use `transformWithStateInPandas` for stateful metrics (Python supported in Spark 4.x) |
| Spark pandas APIs, Parquet | `pandas==2.3.3`, `pyarrow==26.0.1`. `transformWithStateInPandas` also needs `grpcio`, `grpcio-status`, `googleapis-common-protos`, `protobuf` (pinned in `requirements-spark.txt`) |
| Config | `pyyaml==6.0.3`, one file: `config/config.yaml` |
| Postgres | `psycopg[binary]==3.3.9` (jobs and smoke tests), `sqlalchemy==2.1.8` (dashboard) |
| Dashboard | `streamlit==1.67.0`, `plotly==7.1.0` |
| Tests / lint | `pytest==9.2.0`, `ruff==0.17.5` |
| Ingest | `requests==2.34.2`, `boto3==1.44.3`, `hashlib` and `zlib` (stdlib). Runs in the same image as the Spark jobs |
| Kafka (Milestone 3, not added yet) | `confluent-kafka`, plus the `spark-sql-kafka-0-10_2.13` 4.3.0 jar |
| Benchmarks (later) | `psutil`, `docker stats` output, plain CSV results |

**Containers (Docker Compose), running now:** `postgres`, `spark-master`, `spark-worker` (scalable 1/2/4),
`spark-app` (one-off job runner), `dashboard`. **Later:** `kafka` and a replay `producer` (Milestone 3).
All published ports bind to `127.0.0.1`. Postgres is not published (use `make psql`), the Spark master port 7077 is not published
(it accepts job submissions without auth).

## 5. Data Rules (apply everywhere)

- Timestamps: normalize to UTC. Weeks are UTC weeks starting Monday.
- Dedupe on GH Archive event `id`.
- **Response time uses payload timestamps**, not the event's top-level `created_at`: compare `payload.comment.created_at` (or review time) against `payload.issue.created_at` / `payload.pull_request.created_at`. Checked on the 2023-11-01 raw data: the top-level `created_at` is within 0-2 s of the payload time for all five types, with rare large outliers, so payload times are the safe choice (a June 2025 sample showed a ~34 min gap, so re-check if the range moves to 2025). Details in `docs/data_model.md` section 5.
- Join issue/PR items on `(repo_id, item_number)`, not on `issue.id` / `pull_request.id` (they differ between PR events and comment events).
- Top-3 ties are sorted alphabetically by login. The share value is the same either way, this only affects which names are displayed.
- Keep a **manifest** of expected hours: download status, size, checksum. Missing hours are recorded, never silently skipped.
- Bot filter: account-name rules (login ends in `[bot]`) plus a reviewed exclusion list in `src/common/bots.txt` (not created yet). Some automation will slip through. Document that.
- Preserve source references (archive file + line) on events.
- A repo's first observed event is **not** its creation date.
- Coverage gate: if archive gaps or event-count anomalies are bad, fall back to an earlier validated period.

## 6. Processing Contract

- Replay is **simulated streaming** from historical files. Label it that way everywhere, and preserve source timestamps.
- **The replay pacing is for the proof of concept only.** The whole historical range sits in `raw/` up front, and `make replay` advances a simulated clock by taking the next `max_files_per_trigger` hourly files every `trigger_seconds`. In production, new hourly files would be ingested as GH Archive publishes them and Spark would process each as it arrives. State a real deployment would add: continuous ingest, no artificial pacing, and a source that already delivers files in time order.
- Summaries are **provisional** until their window closes. Late events and long response durations are fixed by batch reconciliation.
- The **60s** latency target applies to provisional updates, not finalized weekly windows.
- Response-time tracking is stateful. Use `transformWithStateInPandas` (Spark 4.x, supports state variables, timers and TTL eviction), with a bounded response-tracking horizon set by the feasibility study. **As built**, the state key is `(repo_id, week the items were opened, item type)` and holds a map `item_number -> (opened, author, first response)`, so each micro-batch can write the full weekly aggregate without an item-level table. An item is still identified by `(repo_id, item_number)` inside it.
- Spark's default 7-day windows start on Thursday. Set an explicit 4-day `startTime` offset so weeks start Monday, in streaming and batch alike.
- Use Spark watermarks. Set the lateness allowance from the feasibility study.
- **No exactly-once claim for external writes.** Make Postgres writes replay-safe instead:
  - Keys are stable `(repo_id, week_start[, item_type])`, see `db/init.sql`.
  - Write the full aggregate, never deltas, via `INSERT ... ON CONFLICT DO UPDATE`.
  - Write inside a transaction from `foreachBatch`.
- Test partial failure between the Postgres writes (metrics, events) and the commits Parquet write.

## 7. Repo Layout

```
gh-repo-health-monitor/
  PROJECT_PLAN.md            <- this file
  README.md                  <- how to run (required deliverable)
  Makefile                   <- make up / down / ingest / batch / smoke / test / lint / psql / reset-db
  docker-compose.yml
  big_data_project_proposal.pdf
  .env.example  .dockerignore  .gitignore
  config/
    config.yaml              <- central configuration, every tunable value (env vars override it)
  requirements-spark.txt  requirements-dashboard.txt  requirements-dev.txt   <- pinned
  docker/
    spark/Dockerfile         <- Python 3.12 + Java 17 + pyspark + pinned jars
    dashboard/Dockerfile
  db/
    init.sql                 <- Postgres schema (runs once on first start; `make reset-db` to redo)
  docs/
    data_model.md            <- schema, event fields, aggregation rules (the data dictionary)
    feasibility.md           <- 7-day study results (not written yet)
    benchmarks/              <- CSVs + notes (later)
  src/
    common/                  <- settings.py, spark.py (SparkSession builder), events.py (raw JSON -> flat events, shared by batch and streaming), pg.py (idempotent Postgres upserts). Later: bots.txt
    ingest/                  <- gharchive.py (pure helpers, tested) + run.py (download, filter to cohort, upload to S3 raw/, manifest). Plain Python, `make ingest`
    batch/                   <- job.py (entry point) + metrics.py (the 3 indicators). Milestone 1, also the reference for checking streaming
    streaming/               <- Spark Structured Streaming app. job.py (entry point, sinks), processors.py (the two stateful processors), logic.py (pure metric math, unit-tested). Milestone 2
    dashboard/               <- Streamlit app (placeholder reads Postgres row counts today)
    smoke/                   <- connection checks: Postgres, Spark->Postgres, Spark->S3
    tests/                   <- pytest unit tests
  report/                    <- business report + slides (later)
```

## 8. Phases and Tasks

Status legend: `[ ]` todo, `[~]` in progress, `[x]` done. Update this as you go.

### Phase 1: Profile and Specify
- [x] GitHub repo, AWS S3 bucket (`bigdata-gh-health-c54ygc`), IAM user for Simon, 30-day window picked (June 2025)
- [x] Ingest pipeline (`make ingest`, `src/ingest/`): streams GH Archive hours, keeps only cohort repos, uploads gzipped JSONL to `raw/`, writes a manifest record per hour. Validated on 2023-11-01: 45,067 events, 100% identical to Simon's Parquet for that day
- [ ] Run the ingest over the agreed date range (see Section 10, "Raw data range")
- [ ] 7-day feasibility study: event fields, source coverage, storage needs, event volume
- [ ] Choose 100 repos (varied activity levels, some similar-purpose pairs for comparison)
- [ ] Confirm the **(verify)** field paths in `docs/data_model.md` against real events
- [ ] Set lateness allowance and response-tracking horizon from feasibility data
- [ ] Define benchmark inputs and compute resources

### Phase 2: Build

**Build order (decided):**
1. **Milestone 1: batch.** Ingest to S3, Spark batch job computes the 3 metrics from raw, writes Postgres, Streamlit shows real numbers. This is already a working product.
2. **Milestone 2: streaming.** Spark streaming app with state, same metrics, checked against the batch results. Streaming is the riskiest part and the first thing to scale back if time runs short (fallback: hourly batch refreshes, stated plainly in the report).
3. **Milestone 3 (last):** commits drill-down (Parquet), then Kafka in front of the streaming app.

**Done**
- [x] Docker Compose stack: Postgres, Spark master + worker, Streamlit. All smoke tests pass against the real S3 bucket and the local cluster 
- [x] Postgres schema in `db/init.sql` (matches `docs/data_model.md`, draft)
- [x] Settings and SparkSession helper in `src/common/`

**Milestone 1: batch**
- [x] Ingest: cohort filter, validation, manifest, upload to S3 `raw/` (built, see Phase 1). It keeps every event type for cohort repos, so `PushEvent` is included
- [x] Spark batch job (`make batch`, `src/batch/`, parser in `src/common/events.py`, upserts in `src/common/pg.py`): reads `raw/` JSON, keeps the 5 qualifying event types, flags bots, dedupes, computes the 3 indicators per repo per Monday-week, upserts into Postgres (`repos`, `repo_week_metrics`, `repo_response_metrics`, `events`). 17 unit tests, metrics checked against hand-computed answers. Run on 2023-11-01 (22,173 qualifying events, 5,000 repos): idempotent on rerun, and weekly activity matches an independent pandas calculation on Simon's Parquet for 1,680 of 1,698 repos exactly. The totals differ by 32 of 19,275, all explained by events whose action time is before the ingested day (metrics window on the action's own time, the pandas check used the record time). Only matters at the range edges
- [x] Dashboard, first version (`src/dashboard/`, Streamlit, Postgres only): overview table of all repos for a chosen week (click a row to open it), repo page with five indicator tiles, weekly charts (contributors, top-3 share, response status, median response time), the activity behind the numbers with links to the real issues and PRs, and data-quality labels (provisional, low volume, no activity, "3 or fewer contributors"). Colors validated for light and dark (dataviz skill), checked in the browser. Not built yet: a repo-vs-repo comparison view, seed labels, per-day view
- [ ] Review flags (only after batch results exist and look right)

**Milestone 2: streaming**
- [x] Streaming implementation of the 3 indicators (`src/streaming/`, file source, run directly with spark-submit; the Makefile target was removed in favour of `make stream-kafka`): two `transformWithStateInPandas` processors in event-time mode (weekly activity, response tracking), one hourly file per micro-batch, `foreachBatch` upserts of full aggregates, supporting `events` rows, duplicate events ignored inside the state, weeks finalized by timers when the watermark passes them. Metric math is in `src/streaming/logic.py`, written independently of the batch code (8 unit tests). Lateness 1 hour, response horizon 30 days (both provisional, in `config/config.yaml`)
- [~] Batch vs. streaming comparison on identical inputs. **Done on the sample data** (12 repos, 4 weeks, 1,936 events, 630 hourly files): after the file-order fix, streaming matches batch with 0 differences on contributors, total and top-3 actions, top-3 share, low-volume flag, items opened / answered / unanswered / not-yet-eligible, median response time and the 7-day fraction (79 response rows, 41 activity rows; the 7 batch rows streaming does not emit are zero-activity weeks). Streaming only emits repo-weeks it saw events for, batch writes zero rows for the whole grid. **Harness written, not run yet (2026-11-29):** `make compare` / `make compare-local` (`src/compare/`) recompute batch in memory from the same raw files and diff it against the streaming rows in Postgres (hard fields must match, cutoff-dependent fields are reported separately, exit code 0/1); `make sample-data-faults` injects duplicate, out-of-order (inside the allowance) and too-late events and writes a manifest, and the harness leaves the too-late ones out of the batch input. 14 unit tests cover the diff rules and the injector. The match above was the earlier manual SQL diff. **Still to do:** run the harness on the sample data with and without faults, run it on real S3 data, restart and recovery tests, and a latency / throughput measurement. A replay takes about 15 to 20 minutes for 630 files at one file per micro-batch on a laptop in local mode (mostly per-batch overhead)
- Known gaps in the streaming app: bot filter is still the `[bot]` suffix rule; the replay needs files in hour order (see Milestone 3); streaming `final` means "the week closed" while batch `final` means "7 days of follow-up", so only the numbers are compared, not `status`

**Milestone 3: last**
- [ ] Commits drill-down: explode `PushEvent` commits to one row each, dedupe on `(repo_id, sha)`, write Parquet partitioned by `repo_id`, show as a table when a repo is selected. Label the time column "pushed at". Drop author emails. Show "N more not listed" when a push exceeds the cap. The dashboard container then needs read-only S3 access
- [x] **Built (2026-12-03, branch `kafka-replay`):** replay producer (`src/replay/producer.py`, `make replay`) publishes each raw event, keyed by repo ID, in event-time order at `replay.seconds_per_hour`; single-node KRaft Kafka in `docker-compose.yml`; `src/streaming/job.py --source kafka` (`make stream-kafka` / `-local`) reads the topic with the same metric code. Checked on the sample data: `make compare-local` after a Kafka run shows no differences. Not yet done: run on real S3 data, restart and recovery tests, more than one partition / worker. Original task: replay producer (rate-controlled, keyed by repo ID) and Kafka in front of the streaming app. **Must also fix replay order:** the file-stream source used today processes files by modification time, not hour. With a 1-hour watermark, out-of-order files close weeks early and drop events (seen on the sample data, whose files were written in scrambled order, and `make ingest` uploads with concurrent workers so S3 times will not be in hour order either). The producer has to send events in event-time order, partition by repo ID, and the batch-vs-streaming comparison must be rerun on that path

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
- [ ] (dropped from the Makefile for now) `demo-fast` (load a saved `pg_dump` seed, open the dashboard) and `demo-live` (run the pipeline on a small slice). Both are placeholders today
- [ ] Live demo script: ingestion, metric update, restart recovery
- [ ] Final README, tests passing, pinned deps, config examples

**Stretch (only if time):** longer historical baseline, wider ecosystem coverage, a general cleaned-event Parquet layer.

## 9. Conventions for Agents

- **Read before writing.** Check `docs/data_model.md` for definitions. Don't invent metric rules.
- **Don't change metric definitions** (Section 2) without team sign-off. Propose in a note instead.
- **Batch and streaming implement the metrics independently**, each from the written definitions in Section 2 and `docs/data_model.md`. That is what makes the correctness comparison meaningful. Share only plumbing (settings, parsing, bot detection, the Monday week-start helper), never the metric math.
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

Resolve open items in Phase 1 and record the answer here.

| Decision | Options | Answer |
|----------|---------|--------|
| 30-day window dates | Moved to pre-drop data (GH Archive volume fell ~90% by late 2025, see Section 11) | **2025-06-01 to 2025-06-30 (UTC)**, provisional. Availability check: 718/720 hourly files exist, 2025-06-12 hours 17 and 18 return 404. Record these as a manifest gap. ~56 GB compressed raw for the full window |
| Repo cohort | TBD | **100 is the starting size, more repos welcome** if the pipeline handles them. List not chosen yet |
| Data Simon uploaded (found 2026-11-14) | Different shape from this plan | `events/year=/month=/events.parquet`: already-flattened events (22 columns) for **8 months, 2023-11 to 2024-06** (~0.83-1.14M events/month), for a **5,000-repo cohort** chosen from a Nov 2023 census (`census/census-2023-11.parquet`, 10.2M repos). `sample/repos.csv` is the cohort (stratified by activity, 27 seeds), `sample/seeds.csv` has **27 hand-labeled repos** (8 abandoned, 8 thriving, 7 mature-stable, 1 at-risk, 3 hard cases) with evidence. `test/` is a one-day fixture. These seeds are ground truth for the metric-validity test and the case studies. Open: his schema has event time and item creation time but no per-comment timestamp, no commit sha/message (only hashed commit authors), so the commits drill-down needs a different source or must change. It does have `author_association` (OWNER/MEMBER/CONTRIBUTOR...), `merged`, `release_tag` |
| Raw data range | Which dates to ingest into `raw/` | **Open.** The pipeline is built and validated on 2023-11-01. A day takes ~5 min with 4 workers (network-bound, ~46 MB of cohort data per day in S3). Full 8 months is ~243 days, roughly 570 GB downloaded and ~11 GB stored, hours of runtime. Suggested: start with Nov 2023 (30 days), try `--workers 12` |
| Bot filter | `[bot]` suffix only vs. suffix + reviewed list + name heuristics | **Open, needed soon.** The suffix rule alone is not good enough (see Risks). Proposal: a reviewed `src/common/bots.txt` seeded from the accounts found in the data, plus a heuristic for logins ending in `bot`, `-bot`, `robot` or containing `continuous-integration`. Changes the response metrics, so it needs team sign-off |
| Lateness allowance / watermark | From feasibility study | **1 hour (provisional, set 2026-11-29).** `streaming.lateness` in `config/config.yaml`. Revisit with the feasibility study |
| Response-tracking horizon | From feasibility study | **30 days after the week ends (provisional, set 2026-11-29).** `streaming.response_horizon_days`. State for a week is dropped then |
| Streaming design (set 2026-11-29) | See the notes in this row | **Source:** file stream over `raw/`, one hourly file per micro-batch (`max_files_per_trigger: 1`), replayed as fast as Spark allows. **Metrics:** all three indicators in `transformWithStateInPandas` (event-time mode), written independently of the batch code. **Output:** `foreachBatch` upserts of the full aggregate into the existing tables, so a batch rerun reconciles streaming rows. **Checkpoints:** S3 `checkpoints/streaming/` by default, `--checkpoint-base` for a local volume (`make stream-local`, local mode). **Bot filter:** still the `[bot]` suffix rule, reviewed list deferred. **Checks:** a `make compare` batch-vs-streaming harness |
| Configuration | Hydra vs. plain YAML vs. env vars only | **One plain YAML file, `config/config.yaml` (decided 2026-11-29).** Hydra adds CLI overrides and sweeps we do not need, and fights `spark-submit` and Make as entry points. `pyyaml` was already pinned. `${section.key}` references compose values, env vars and job flags override. The Postgres container still reads its credentials from `.env`, since compose cannot read the YAML |
| Object store | MinIO vs. real S3 | **Real AWS S3 (decided).** One of the main reasons: the team has ~$100 in AWS free credits (stated by the team, balance not verified). Budget cap ~$15 total. Run heavy Spark jobs in the same region as the bucket to avoid egress. Delete the bucket and close the account after the final demo. **Bucket `bigdata-gh-health-c54ygc`, region `us-east-1`, created 2026-11-13** (public access blocked, SSE-S3 encryption, lifecycle rule aborts incomplete multipart uploads after 2 days). Prefixes: `raw/` (cohort events + manifest), `commits/` (Parquet commit table), `checkpoints/`. No MinIO |
| Raw data: filter on ingest or keep full raw | Filter vs. keep everything | **Filter on ingest (decided, built, validated).** `make ingest` streams each hourly archive (nothing stored locally), keeps every event for cohort repos, and uploads it unchanged as gzipped JSONL to `raw/year=/month=/day=/hour=.json.gz`. It writes a manifest record per hour to `raw/_manifest/...` (URL, HTTP status, original size and SHA-256, total and kept event counts, S3 key), so gaps (404s) are recorded, never skipped silently. Resumable: hours with a manifest are skipped. Cohort comes from `sample/repos.csv`. The original files stay available from GH Archive at no cost. **Cohort of 5,000 repos locked (2026-12-03), mainly for cost.** Full firehose for 8 months is ~570 GB downloaded (~2.3 GB/day) vs ~11 GB stored after filtering. Estimates at S3 Standard us-east-1 list prices (from memory, verify against the AWS bill): storage ~$13/month full vs well under $1 filtered; reading from a laptop over the internet costs ~$0.09/GB egress, so one full read is ~$50 (repeated on every rerun) vs ~$1 filtered. Also keeps laptop Spark workable and gives a browsable repo list with the 27 labeled seeds |
| Kafka | Keep vs. drop (Spark reads S3 files directly) | **Kept in the draft, built last** (Milestone 3). Not required at this data size, included to make the project a fuller big data pipeline. Everything downstream of ingest is identical either way |
| Dashboard | Streamlit vs. Grafana vs. FastAPI + React | **Streamlit (decided).** Python-only, one container, reads Postgres directly (plus read-only S3 for the commits table once built). A custom frontend can be layered on later without touching the pipeline |
| API layer (FastAPI) | REST API between Postgres and the UI vs. direct | **No FastAPI (decided).** Add only if a non-Streamlit client appears |
| Where it runs | Hosted (EC2/EMR/RDS) vs. Docker | **Everything in Docker Compose on a laptop (decided).** Only S3 is on AWS |
| Postgres | Local container vs. AWS RDS | **Docker container (decided).** Spark computes, Postgres serves fast lookups to the dashboard. Planned: a `pg_dump` seed so a demo laptop can skip the pipeline (`make demo-fast`) or run it on a small slice (`make demo-live`) |
| Orchestration | Airflow vs. plain scripts | **Plain scripts + Makefile (decided)** |
| Data model | | `docs/data_model.md` (draft). Postgres schema in `db/init.sql` |
| Parquet usage | General cleaned layer vs. commits table only vs. none | **Commits table only (decided).** Streaming and batch both read raw JSON. Parquet holds the per-commit drill-down table (partition by repo, read only needed columns). Supporting events live in the Postgres `events` table |
| Spark jobs | One app vs. separate clean + metrics jobs | **One streaming app does clean + metrics (decided)**, plus a separate batch job that is both Milestone 1 and the reference for the correctness comparison. Ingest is plain Python, not Spark |
| Batch reference engine | DuckDB vs. Spark batch | **Spark batch (decided).** DuckDB dropped as an extra dependency |
| Metrics code sharing | Shared metric functions vs. independent implementations | **Independent (decided).** Batch and streaming each implement the metrics from the written definitions |
| Spark image | Official `apache/spark` vs. own image | **Own image on Python 3.12 (decided).** The official image's Python 3.10 can't run pyspark 4.3.0 and current pyarrow |
| Spark cluster in Milestone 1 | Local mode vs. master + worker | **Master + worker stay in `make up`** (the smoke tests use them). Could move behind a compose profile if memory gets tight. Needed for the 1/2/4 worker benchmark |
| Network exposure | Publish to all interfaces vs. localhost only | **`127.0.0.1` only (decided).** Postgres and Spark master port 7077 are not published at all |
| Week-start convention | Monday (ISO) | **Monday (decided).** Explicit `startTime` offset in Spark windows |
| Multi-host benchmark | Which machines or cloud hosts are available | |

## 11. Risks

- **GH Archive gaps or format drift:** the manifest and coverage gate catch these. Have a fallback date range.
- **GH Archive volume dropped after mid-2025.** Same-slot samples (Wed 15:00 UTC): qualifying events 46.9k (Jun 2024), 31.7k (Jun 2025), 22.0k (Nov 2025), 3.4k (Oct 2026). By Nov 2025 `PushEvent` payloads also lost `commits`, `size`, `distinct_size`. Cause unconfirmed. Single-hour samples only. Pilot window is therefore set in June 2025. Do not move it to late 2025 or later without re-checking volume. Fields our metrics use (`actor`, `repo`, `issue`, `comment`) are unchanged.
- **Raw storage size:** ~56 GB compressed for the 30-day window (~1.9 GB/day). Filter to the cohort early (see Section 10).
- **Response-time state grows unbounded:** capped by the 30-day horizon timer, which emits the final row and drops the state.
- **Replay order (confirmed on sample data, 2026-11-29):** Spark's file source replays files by modification time. When files are not in hour order the watermark jumps ahead, weeks close early and later events are dropped, so streaming totals came out 70 to 90 percent below batch. Fixed for the sample data (the generator now writes oldest hour first). Not fixed for S3 ingests. Addressed in the Kafka milestone.
- **Spark + Hadoop + AWS SDK version mismatches:** resolved for S3 and Postgres (see Section 4 and the Dockerfile) and covered by the batch and streaming runs. Re-run it whenever a version changes. Kafka will add another pinned jar.
- **Bot leakage (confirmed, affects indicator 3):** the `[bot]` suffix rule misses automation accounts. On 2023-11-01 the accounts giving the most "first responses" were `k8s-ci-robot` (30 items, median 8 s), `elasticsearchmachine` (25, 24 s), `metasmoke` (25, 20 s), `pirate-bot`, `codecov-commenter`, `liferay-continuous-integration` (median 6 s), `moosebuild`. This makes median response times for kubernetes, rust, elasticsearch and others meaningless until a reviewed bot list exists (`src/common/bots.txt`, plus name heuristics). Indicators 1 and 2 are affected less but are inflated by the same accounts.
- **Laptop resources:** Docker images and caches are large (the Spark image alone pulls ~1 GB of jars and packages). A full disk crashed Docker Desktop once during setup. Keep free space above ~20 GB and plan worker counts and data sizes around available RAM. Don't promise capacity we can't show.
- **Data lives in the cloud, results live locally:** the Postgres volume is local to one laptop. Keep a `pg_dump` seed so the demo doesn't depend on re-running the pipeline.
