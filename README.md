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

Start the consumer and the producer in two terminals, then open the dashboard. The dashboard shows whatever is in Postgres on each load. Its **Live** toggle (off by default) polls every 5 seconds and redraws as new data arrives.

```bash
make up
make stream-kafka                                        # terminal 1: Spark consumer (leave running)
make replay ARGS="--start 2023-04-03 --end 2023-04-30"   # terminal 2: producer, reads S3 raw/
make demo-reset                                          # between runs (stop both first)
```

- **Pacing:** `replay.seconds_per_hour` in `config/config.yaml`, or `--seconds-per-hour` (0 means as fast as possible).
- **Reset:** `make demo-reset` clears the Kafka topic and checkpoint, then deletes Postgres rows from `DEMO_START` (default 2023-04-03) onward. History before that date stays as the batch baseline.

### Always-On Mode

`make live` runs the producer and the Spark consumer as background services, so the backend keeps advancing without a terminal. Everything before `START` loads at once, then simulated time advances at `replay.seconds_per_hour`. Come back later and the dashboard has more weeks in the dropdown, and the **Historical** page (cohort totals, cumulative actions, per-repository lifetime table) has grown with them. The header shows the simulated clock.

```bash
make live START=2023-10-23   # start (or resume where it stopped)
make live SECONDS_PER_HOUR=0.5   # change the pace (a week passes in about 84 seconds)
make live-logs               # follow producer and consumer
make live-down               # stop, progress is kept
make live-reset              # start over: clears Kafka, the checkpoint and all metrics
```

It reads `data/sample` by default. For S3, set `REPLAY_INPUT_BASE` and `LIVE_COHORT` (and `AWS_PROFILE`) before `make live`. The producer keeps checking for new hourly files once it has published everything available.

### Local Sample Data

The repository includes a generator for synthetic data (`src/devdata`) that writes to `data/sample/`. The producer and consumer can read it directly with no AWS access.

```bash
make stream-kafka ARGS="--cohort file:///data/sample/repos.csv"
make replay ARGS="--input-base file:///data/sample/raw/ --start 2023-10-23 --end 2023-10-29 --seconds-per-hour 5"
```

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
| `make replay` | Kafka producer: publish the hourly files to the topic in event-time order |
| `make stream-kafka` | Spark consumer: read the Kafka topic and update Postgres |
| `make kafka-reset` | Delete the Kafka topic and the consumer checkpoint so a replay starts fresh (Postgres rows stay) |
| `make demo-reset` | `kafka-reset` plus deleting Postgres rows from `DEMO_START` onward |
| `make compare ARGS="--start ... --end ..."` | Streaming results in Postgres vs. the batch answer key |
| `make test` / `make lint` | pytest / ruff, run inside the Spark image |

## Repository Layout

| Path | Contents |
|---|---|
| `config/` | `config.yaml`, the central configuration |
| `src/` | All code: `ingest/`, `batch/`, `replay/`, `streaming/`, `compare/`, `dashboard/`, `common/`, `devdata/` (sample-data generator), `smoke/`, `tests/` |
| `docker/` | Dockerfiles for the Spark and dashboard images |
| `db/` | `init.sql`, the Postgres schema (runs once, when the volume is first created) |
| `docs/` | Data model reference |
| `Makefile`, `docker-compose.yml` | How everything runs |
| `requirements-*.txt` | Pinned Python dependencies per image |

## Notes

- **Spark Image:** built on Python 3.12 with `pyspark` from PyPI, not the official `apache/spark` image (its Python 3.10 is too old for pyspark 4.3.0). The jar versions in `docker/spark/Dockerfile` are pinned together, so change them together.
- **Secrets and Data:** never commit `.env`, credentials, or data files. `.gitignore` blocks the common cases, and the real data lives in S3.
- **Port 5432:** not a conflict, because the project's Postgres is not published to the host.
- **Docker Disk Space:** `docker system df` shows usage. A full disk crashes Docker Desktop.
- **Metric Definitions:** they are fixed and should not change without team sign-off. Scope and definitions come from `big_data_project_proposal.pdf`.
