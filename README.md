# GH Repo Health Monitor

A big data pipeline that turns public GitHub activity ([GH Archive](https://www.gharchive.org/)) into three explainable health indicators per repository, shown on a live dashboard. The indicators support dependency review. They do not prove a repository is unsafe or abandoned.

| Indicator | What It Shows |
|---|---|
| Weekly Active Contributors | Distinct non-bot accounts with a qualifying action each UTC week |
| Top-3 Contributor Share | How concentrated that activity is in the three most active accounts |
| Time to First Human Response | How fast new issues and PRs get a first non-author, non-bot reply |

Historical GH Archive files are replayed through Kafka to simulate a live event stream. Spark Structured Streaming turns that stream into weekly metrics in PostgreSQL, and a separate Spark batch job recomputes the same metrics from the raw files as an answer key to verify the streaming results.

## Architecture

```
GH Archive -> S3 raw files -> replay producer -> Kafka -> Spark Structured Streaming -> PostgreSQL -> Streamlit dashboard
                    '-> Spark batch job (history + answer key) -> PostgreSQL
```

- **Ingest:** downloads GH Archive hours, keeps only the cohort repositories, and uploads them to S3 under `raw/` with a manifest.
- **Batch:** a Spark job reads `raw/`, computes the three indicators, and upserts them into Postgres. It loads history and serves as the reference for the streaming path.
- **Replay and Kafka:** a producer publishes the hourly files to a Kafka topic in event-time order, one simulated hour per configurable interval. Messages are keyed by repository ID so each repository's events stay ordered.
- **Streaming:** a Spark consumer reads the topic, computes the metrics, and upserts Postgres. A checkpoint stores the Kafka offsets, so a restart resumes where it stopped. Weeks become `final` once the watermark passes their end.
- **Lifetime:** each time a week finishes, a Spark batch job compacts the new raw days into a Parquet events layer (`events/`, one partition per UTC day), reads only the events since its last run, and adds them to a small state in Postgres (`lifetime_actor_weeks`, `lifetime_items`). From that state it updates the cohort-wide aggregates behind the Historical page (`cohort_week_totals`, `repo_lifetime`). It reuses the batch metric code, and the dashboard only reads the small output tables. The state is rebuilt from the whole Parquet layer when it is missing, the cutoff moves back, or a run died half way.
- **Demo Prep:** `make demo-prep` runs the batch and lifetime jobs over everything before a start date and tells the producer to resume there, so a demo opens with history already loaded and only the later weeks are streamed. See [Running the Live Demo](#running-the-live-demo).
- **Dashboard:** Streamlit reads Postgres and refreshes itself when the pipeline writes new data.

Everything runs in Docker on one machine. Only the S3 bucket lives on AWS. Event fields, tables, and metric rules are in [docs/data_model.md](docs/data_model.md).

## Prerequisites

- **Docker Desktop:** roughly 8 GB of memory and at least 20 GB of free disk. The Spark image downloads about 1 GB of jars and packages on first build.
- **GNU make**
- **AWS CLI v2:** logged in as your own IAM user with access to the project bucket (`bigdata-gh-health-c54ygc`, `us-east-1`). Only needed for the S3-backed workflow. The local sample demo below does not use it.

The Makefile exports short-lived credentials from the AWS CLI into each command (`aws configure export-credentials`). Nothing is written to disk or to `.env`. To use a named profile: `AWS_PROFILE=myprofile make batch ARGS=...`.

## Quick Start

```bash
git clone https://github.com/TheodossisManavazian/gh-repo-health-monitor.git
cd gh-repo-health-monitor
cp .env.example .env      # optional, the defaults work

make up                   # build images, start Postgres, Kafka, Spark master + worker, dashboard
make test                 # unit tests
make lint                 # ruff
```

| URL | Service |
|---|---|
| http://localhost:8501 | Streamlit dashboard |
| http://localhost:8080 | Spark master UI |

All published ports bind to `127.0.0.1` only. Postgres and Kafka are not published to the host. Use `make psql` to open a shell in the database. The first `make up` is slow because of the large jars, and later runs use the Docker cache.

## Running the Live Demo

`make live` runs the producer, the Spark consumer and the lifetime watcher as background services, so the backend keeps advancing without a terminal. Simulated time advances at `replay.seconds_per_hour`. The dashboard shows finished weeks only and redraws once each time a week completes, so a client who comes back later finds more weeks in the dropdown and a grown **Historical** page (cohort totals, cumulative actions, per-repository lifetime table), with the week-by-week breakdown on a separate **Weekly** tab. The header shows how far the data goes. Once the producer has published everything and been idle for 30 seconds, the dashboard shows all the data, including the last partial week.

### Demo Flow

`make demo-prep` loads all history ahead of time, so the dashboard has data the moment the demo starts. `make live` then streams only the weeks after it.

```mermaid
flowchart LR
    raw[(S3 or data/sample<br/>raw hourly files)]

    subgraph prep [make demo-prep START=...]
        batch[Batch job<br/>src/batch/job.py]
        lifetime_prep[Lifetime job<br/>src/batch/lifetime.py]
        seed[Replay seed<br/>src/replay/seed.py]
    end

    subgraph live [make live START=...]
        producer[Producer<br/>replays hourly files]
        kafka{{Kafka topic}}
        consumer[Consumer<br/>Spark Structured Streaming]
        watcher[Lifetime watcher<br/>runs once per finished week]
    end

    pg[(PostgreSQL)]
    events[(Parquet events layer)]
    dash[Streamlit dashboard]

    raw -->|weeks before the cutoff| batch --> pg
    raw --> lifetime_prep --> pg
    lifetime_prep --> events
    seed -->|replay_state: resume at the cutoff| pg
    pg -.->|producer resumes after the cutoff| producer
    raw -->|weeks from the cutoff on| producer --> kafka --> consumer --> pg
    raw --> watcher
    events <--> watcher
    watcher --> pg
    pg --> dash
```

- **Cutoff:** the Monday on or before `START`. Every week before it comes from the batch jobs, so those weeks are final and visible at once. Hours from the cutoff to `START` are published unpaced, then simulated time advances at `replay.seconds_per_hour`.
- **Producer:** reads the raw hourly files and publishes each event to Kafka in time order. It computes no metrics.
- **Consumer:** the Spark streaming job that reads Kafka, computes the weekly metrics and writes them to Postgres.
- **Lifetime Watcher:** a separate service that reads the raw files (not Kafka) and updates the Historical page tables whenever a week finishes.

### Local Sample Data

No AWS access is needed. Pick a `START` inside the sample range (2023-10-16 to 2023-11-12) with at least a week of history before it.

```bash
make up                          # build and start Postgres, Kafka, Spark and the dashboard
make live-reset                  # clear any earlier run (the seed step refuses to run over one)
make demo-prep START=2023-10-30  # load everything before the cutoff
make live START=2023-10-30       # start the producer, consumer and lifetime watcher
```

### S3 Data

Needs working AWS credentials (`aws sts get-caller-identity`). The prep and `make live` must get the same values.

```bash
export AWS_PROFILE=<profile>
export REPLAY_INPUT_BASE=s3a://<bucket>/raw/
export LIVE_COHORT=s3a://<bucket>/sample/repos.csv
make up
make live-reset
make demo-prep START=<YYYY-MM-DD>
make live START=<YYYY-MM-DD>
```

Add `END=<YYYY-MM-DD>` to both `make demo-prep` and `make live` to stop the replay after that day. `LIVE_EVENTS_BASE` (default: the `events` Docker volume) also has to match if you change it. The prep, consumer and lifetime watcher renew their own credentials from `~/.aws` (`src/common/aws_process.py`). Compaction resumes a week at a time if the prep is run again.

### During the Demo

```bash
make live SECONDS_PER_WEEK=20    # change the pace (default 60: a week of data passes in 60 real seconds)
make live-logs                   # follow the producer, consumer and lifetime watcher
make live-down                   # stop them, progress is kept and `make live` resumes
make down                        # stop everything, live services included
```

To start over, run `make live-reset`, then `make demo-prep` again. Response metrics for the last weeks before the cutoff stay as of the cutoff, because the consumer never sees those weeks' opening events. Once the producer has published everything and been idle for 30 seconds, the dashboard shows all the data, including the last partial week. Without `make demo-prep`, `make live` still works: the producer starts at the first raw file and the history loads through the stream, which takes longer.

## Verifying Streaming Against Batch

`make compare` recomputes the three indicators with the batch code from the same raw files and compares them with what the streaming app wrote to Postgres. It writes nothing. Use a database that holds streaming output only, because `make batch` writes the same tables.

```bash
make compare ARGS="--start 2023-04-03 --end 2023-04-30"   # same day range the stream replayed
```

- **Result:** exit code 0 and `PASS` when there are no differences, 1 and `FAIL` otherwise. `--report out.csv` writes every difference, and `--limit N` sets how many are printed.
- **Compared Fields:** contributors, total and top-3 actions, top-3 share, low-volume flag, items opened, items answered, and median response time. Zero-activity weeks are ignored on both sides, and `status` is not compared.
- **Cutoff Differences:** the split between unanswered and not-yet-eligible items depends on when follow-up is measured to. If everything else agrees, these are listed as `cutoff` and only fail with `--strict`.

## Configuration

All tunable values live in [`config/config.yaml`](config/config.yaml): S3 bucket and prefixes, Postgres, Spark master, ingest workers and retries, the low-volume threshold, Kafka settings, and the streaming settings (lateness, response horizon, micro-batch size, trigger interval, shuffle partitions). Values can refer to each other (`${s3.bucket}`), so composed values like the raw-data address follow the bucket.

- **Environment Overrides:** an environment variable wins over the file. The overridable names (`S3_BUCKET`, `POSTGRES_HOST`, `STREAM_LATENESS`, ...) are listed in `ENV_OVERRIDES` in `src/common/settings.py`.
- **Alternate File:** `GHH_CONFIG=/path/to/file.yaml`.
- **Postgres Container:** it reads its database name and credentials from `.env`, not from the YAML. Change them in both places.
- **Command-Line Flags:** flags on the jobs (`--workers`, `--input-base`, `--max-files-per-trigger`, ...) override the file for one run.

## Commands

Run `make help` for the full list.

| Command | What It Does |
|---|---|
| `make up` / `make down` | Start / stop the stack (keeps the database volume) |
| `make ps` / `make logs` | Container status / follow logs |
| `make psql` | Open `psql` in the database |
| `make reset-db` | Delete the database volume. `db/init.sql` runs again on the next `make up` |
| `make ingest ARGS="--start 2023-11-01 --end 2023-11-01"` | Download GH Archive hours, keep only the cohort repos, upload to `s3://<bucket>/raw/` with a manifest. Resumable. About 5 minutes per day with 4 workers (`--workers N`) |
| `make batch ARGS="--start 2023-11-01 --end 2023-11-01"` | Spark batch job: read `raw/`, compute the three indicators, upsert into Postgres. Add `--dry-run` to print without writing. Safe to rerun |
| `make lifetime ARGS="--through 2023-11-06"` | Update the Historical page tables once: compact new raw days, add the newest events (omit `--through` for all data, `--dry-run` recomputes from `raw/` without writing). `make live` does this by itself whenever a week finishes. The Parquet layer is a cache of `raw/` and safe to delete |
| `make demo-prep START=2023-10-23` | Before a demo, after `make live-reset`: load everything before the Monday on or before `START` with the batch jobs (Overview, Repository and Historical pages), and make the producer resume at that Monday. Local sample data by default; set `REPLAY_INPUT_BASE`, `LIVE_COHORT` and `LIVE_EVENTS_BASE` to `s3a://` paths for S3, and use the same values for `make live START=…`. Response metrics for the last weeks before the Monday stay as of that Monday |
| `make live START=2023-10-23` | Start the always-on producer and consumer (resumes where it stopped). Add `SECONDS_PER_WEEK=20` to change the pace |
| `make live-down` / `make live-logs` | Stop (progress kept) / follow the producer and consumer logs |
| `make live-reset` | Start the live feed over: clears Kafka, the checkpoint, the replay position and all metrics |
| `make compare ARGS="--start ... --end ..."` | Streaming results in Postgres vs. the batch answer key |
| `make test` / `make lint` | pytest / ruff, run inside the Spark image |

## Repository Layout

| Path | Contents |
|---|---|
| `config/` | `config.yaml`, the central configuration |
| `src/` | All code: `ingest/`, `batch/`, `replay/`, `streaming/`, `compare/`, `dashboard/`, `common/`, `devdata/` (sample-data generator), `tests/` |
| `docker/` | Dockerfiles for the Spark and dashboard images |
| `db/` | `init.sql`, the Postgres schema (runs once, when the volume is first created) |
| `docs/` | `metrics.md` (indicator definitions, data and processing rules), `data_model.md`, project proposal PDF |
| `Makefile`, `docker-compose.yml` | How everything runs |
| `requirements-*.txt` | Pinned Python dependencies per image |

## Notes

- **Spark Image:** built on Python 3.12 with `pyspark` from PyPI, not the official `apache/spark` image (its Python 3.10 is too old for pyspark 4.3.0). The jar versions in `docker/spark/Dockerfile` are pinned together, so change them together.
- **Secrets and Data:** never commit `.env`, credentials, or data files. `.gitignore` blocks the common cases, and the real data lives in S3.
- **Port 5432:** not a conflict, because the project's Postgres is not published to the host.
- **Docker Disk Space:** `docker system df` shows usage. A full disk crashes Docker Desktop.
- **Metric Definitions:** they are fixed and should not change without team sign-off. Scope and definitions come from `docs/big_data_project_proposal.pdf`.
