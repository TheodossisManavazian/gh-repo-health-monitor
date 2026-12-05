# GH Repo Health Monitor

A big data pipeline that turns public GitHub activity ([GH Archive](https://www.gharchive.org/)) into three explainable health indicators per repository, shown on a dashboard. The indicators support dependency review. They do not prove a repository is unsafe or abandoned.

| Indicator | What it shows |
|---|---|
| Weekly active contributors | Distinct non-bot accounts with a qualifying action each UTC week |
| Top-3 contributor share | How concentrated that activity is in the three most active accounts |
| Time to first human response | How fast new issues and PRs get a first non-author, non-bot reply |

The data is a replay of historical GH Archive files (simulated streaming), not live. Scope and definitions come from `big_data_project_proposal.pdf`.

**Status:** the Docker stack, Postgres schema, connection checks and the ingest pipeline work. The batch metric job and a first dashboard work (one day of data ingested so far). The Spark streaming app is written and under test against the batch results. Kafka is not built yet (see [Phase 2 in the plan](PROJECT_PLAN.md#phase-2-build)).

## Documents

- [PROJECT_PLAN.md](PROJECT_PLAN.md): architecture, stack, decisions, task list. Start here.
- [docs/data_model.md](docs/data_model.md): event fields, Postgres tables, metric rules.

## Architecture

```
GH Archive -> S3 raw files -> Spark (clean + compute metrics) -> PostgreSQL -> Streamlit dashboard
                                          '-> Parquet on S3 (per-commit table, drill-down view, built later)
```

A separate Spark batch job recomputes the same metrics to check the streaming results. Kafka sits in front of the streaming app (replay producer -> Kafka -> Spark). Everything runs in Docker on a laptop. Only the S3 bucket is on AWS.

## Prerequisites

- **Docker Desktop**, with roughly 8 GB of memory available and at least 20 GB of free disk. The Spark image downloads about 1 GB of jars and packages on first build.
- **GNU make**.
- **AWS CLI v2**, logged in as **your own** IAM user with access to the project bucket (`bigdata-gh-health-c54ygc`, `us-east-1`). Ask the repo owner for an IAM user. Don't share access keys.

The Makefile exports short-lived credentials from the AWS CLI into each command (`aws configure export-credentials`). Nothing is written to disk or to `.env`. To use a named profile: `AWS_PROFILE=myprofile make batch ARGS=...`.

## Quick start

```bash
git clone https://github.com/TheodossisManavazian/gh-repo-health-monitor.git
cd gh-repo-health-monitor
cp .env.example .env      # optional, the defaults work

make up                   # build images, start Postgres, Spark master + worker, dashboard
make test                 # unit tests
make lint                 # ruff
```

| URL | What |
|---|---|
| http://localhost:8501 | Streamlit dashboard |
| http://localhost:8080 | Spark master UI |

All published ports bind to `127.0.0.1` only. Postgres is not published to the host, so use `make psql` to open a shell in it.

The first `make up` is slow (large jars). Later runs use the Docker cache.

## Configuration

All tunable values live in one file, [`config/config.yaml`](config/config.yaml): S3 bucket and prefixes, Postgres, Spark master, ingest workers and retries, the low-volume threshold, and the streaming settings (lateness, response horizon, micro-batch size, trigger interval, shuffle partitions). Values can refer to each other (`${s3.bucket}`), so composed values like the raw-data address follow the bucket.

- **Overrides:** an environment variable wins over the file. The overridable names (`S3_BUCKET`, `POSTGRES_HOST`, `STREAM_LATENESS`, ...) are listed in `ENV_OVERRIDES` in `src/common/settings.py`. docker-compose passes them through only when set.
- **Another file:** `GHH_CONFIG=/path/to/file.yaml`.
- **Postgres container:** it reads its database name and credentials from `.env`, not from the YAML. Change them in both places.
- **Command-line flags** on the jobs (`--workers`, `--input-base`, `--max-files-per-trigger`, ...) override the file for one run.

## Streaming

### How the demo works (simulation only)

The full historical range is ingested into `raw/` up front. `make replay` then simulates time passing: it publishes one simulated hour of events to Kafka every `replay.seconds_per_hour` (default 5) real seconds, and `make stream-kafka` computes the metrics and upserts them into Postgres. A checkpoint records the Kafka offsets, so a restart resumes instead of starting over. The dashboard reads Postgres, so a page reload shows the new numbers (queries are cached for 30 seconds, there is no auto-refresh). History before the chosen fake "today" can be preloaded with `make batch`.

**This pacing exists only for the proof of concept.** Replaying stored files at an arbitrary speed stands in for live data. In a real deployment nothing would be replayed or paced: new GH Archive files would be ingested as they are published each hour, and the Spark job would process each one as it arrives.

### Where Kafka fits (built)

```
raw/ (S3) -> replay producer -> Kafka topic -> Spark streaming -> Postgres -> dashboard
```

- **Kafka** is a passive, ordered message log. It stores messages and does nothing until something writes to it. It does not read S3 and does not tell Spark what to do.
- **The replay producer** is a small script of ours in its own container. It reads the hourly files from `raw/`, sorts the events by event time, and publishes each GitHub event (not a "file is ready" signal) to the topic, keyed by repo ID, at the pace we choose. The pacing described above moves here.
- **Spark** pulls from the topic: every few seconds it reads whatever arrived since its last offset, computes the metrics and upserts Postgres.
- **Why it is worth having:** (1) history: Kafka keeps messages after they are read, so a crashed Spark resumes from its last offset and a run can be replayed; (2) async decoupling: the producer and Spark need not run at the same speed or at the same time, and bursts are absorbed; (3) partitions keyed by repo ID keep each repo's events in order while allowing more Spark workers for the scaling tests; (4) it fixes the replay-order problem, because the producer sends events in time order instead of Spark reading files by modification time.
- **Honest caveat:** at this data size, on one laptop, Kafka is not required. It is included to show the architecture a real streaming system would use. In production there would be no replay producer, since events would reach Kafka directly.

**Run it** (Kafka starts with `make up`; start the consumer first or second, the order does not matter):

```bash
make up
make stream-kafka                                        # terminal 1: Spark consumer (leave running)
make replay ARGS="--start 2023-04-03 --end 2023-04-30"   # terminal 2: producer, from S3 raw/ (needs AWS)
make demo-reset                                          # between runs (stop both first): clear Kafka and the replayed weeks in Postgres
```

Weeks become `final` when the watermark passes their end.

Pacing is `replay.seconds_per_hour` in `config/config.yaml` (or `--seconds-per-hour`, 0 = as fast as possible). Topic, partitions and the broker address are in the `kafka:` block. Kafka is not published to the host. The consumer runs in local mode with its checkpoint in the `checkpoints` volume. Verified on sample data earlier: replay, consume, then compare reported no differences.

## Comparing Batch and Streaming

`make compare` recomputes the three indicators with the batch code from the same raw files and compares them with what the streaming app wrote to Postgres. It writes nothing. Use a database that holds streaming output only, because `make batch` writes the same tables.

```bash
make compare ARGS="--start 2023-04-03 --end 2023-04-30"   # same day range the stream replayed
```

- **Result:** exit code 0 and `PASS` when there are no differences, 1 and `FAIL` otherwise. `--report out.csv` writes every difference, `--limit N` sets how many are printed.
- **Compared:** contributors, total and top-3 actions, top-3 share, low-volume flag, items opened, answered, median response time. Zero-activity weeks are ignored on both sides, and `status` is not compared.
- **Cutoff differences:** the split between unanswered and not-yet-eligible (and the 7-day fraction) depends on when follow-up is measured to. If everything else agrees they are listed as `cutoff` and only fail with `--strict`.

## Commands

Run `make help` for the full list.

| Command | What it does |
|---|---|
| `make up` / `make down` | Start / stop the stack (keeps the database volume) |
| `make ps` / `make logs` | Container status / follow logs |
| `make psql` | Open `psql` in the database |
| `make reset-db` | Delete the database volume. `db/init.sql` runs again on the next `make up` |
| `make ingest ARGS="--start 2023-11-01 --end 2023-11-01"` | Download GH Archive hours, keep only the cohort repos, upload to `s3://<bucket>/raw/` with a manifest. Resumable. About 5 min per day with 4 workers (`--workers N`) |
| `make batch ARGS="--start 2023-11-01 --end 2023-11-01"` | Spark batch job: read `raw/`, compute the three indicators, upsert into Postgres. Add `--dry-run` to print without writing. Safe to rerun |
| `make replay` | Kafka producer: publish the hourly files from S3 `raw/` to the topic, in event-time order, one simulated hour per `seconds_per_hour` |
| `make stream-kafka` | Spark consumer: read the Kafka topic and update Postgres |
| `make kafka-reset` | Delete the Kafka topic and the consumer checkpoint so a replay starts fresh (Postgres rows stay) |
| `make demo-reset` | `kafka-reset` plus deleting Postgres rows from `DEMO_START` (default 2023-04-03) on. Run it between demo runs, with the consumer and replay stopped |
| `make compare ARGS="--start ... --end ..."` | Streaming results in Postgres vs. the batch answer key, over S3 `raw/` |
| `make test` / `make lint` | pytest / ruff, run inside the Spark image |

## Layout

| Path | Contents |
|---|---|
| `config/` | `config.yaml`, the central configuration |
| `src/` | All code. `ingest/`, `batch/`, `streaming/`, `dashboard/`, `common/`, `devdata/` (sample-data generator), `smoke/`, `tests/` |
| `docker/` | Dockerfiles for the Spark and dashboard images |
| `db/` | `init.sql`, the Postgres schema (runs once, when the volume is first created) |
| `docs/` | Data model and, later, feasibility notes and benchmark results |
| `Makefile`, `docker-compose.yml` | How everything runs |
| `requirements-*.txt` | Pinned Python dependencies per image |

## Notes for contributors

- **Spark image:** built on Python 3.12 with `pyspark` from PyPI, not the official `apache/spark` image (its Python 3.10 is too old for pyspark 4.3.0). The jar versions in `docker/spark/Dockerfile` are pinned together. Change them together and re-run `make smoke`.
- **Never commit** `.env`, credentials or data files. `.gitignore` blocks the common cases. Data lives in S3.
- **Port 5432 busy on your machine?** Not a problem here: our Postgres isn't published to the host.
- **Docker out of space?** `docker system df` shows usage. A full disk crashes Docker Desktop.
- Metric definitions are fixed in the plan. Don't change them without team sign-off.
