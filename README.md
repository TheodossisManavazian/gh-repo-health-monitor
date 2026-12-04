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

The Makefile exports short-lived credentials from the AWS CLI into each command (`aws configure export-credentials`). Nothing is written to disk or to `.env`. To use a named profile: `AWS_PROFILE=myprofile make smoke-s3`.

## Quick start

```bash
git clone https://github.com/TheodossisManavazian/gh-repo-health-monitor.git
cd gh-repo-health-monitor
cp .env.example .env      # optional, the defaults work

make up                   # build images, start Postgres, Spark master + worker, dashboard
make smoke                # check Postgres, Spark -> Postgres, Spark -> S3
make test                 # unit tests
make lint                 # ruff
```

| URL | What |
|---|---|
| http://localhost:8501 | Streamlit dashboard |
| http://localhost:8080 | Spark master UI |

All published ports bind to `127.0.0.1` only. Postgres is not published to the host, so use `make psql` to open a shell in it.

The first `make up` is slow (large jars). Later runs use the Docker cache.

## Working without AWS (sample data)

To get a populated dashboard with no AWS access, generate fake GH Archive data and run the batch job against it:

```bash
make up
make sample-data                                              # writes data/sample/ (needs only python3 on the host)
make batch-local ARGS="--start 2023-10-16 --end 2023-11-12"   # same job as `make batch`, reads data/sample/ instead of S3
```

Then open http://localhost:8501.

- **What it generates:** 12 repos over four full weeks (2023-10-16 to 2023-11-12) with different behaviours: busy, quiet, dormant, one-person and slow to respond. It also adds bot replies, duplicate events, other event types and non-cohort repos, to exercise the filtering and dedupe. Output is deterministic (`--seed`).
- **Layout:** `data/sample/raw/year=/month=/day=/hour=HH.json.gz` plus `data/sample/repos.csv`, the same shape `make ingest` writes. `data/` is gitignored and mounted read-only into the Spark containers.
- **Date range:** pass the range the data covers. Weeks that the range doesn't fully cover show as provisional.
- **Mixing with real data:** sample repo ids are 1000000 to 1000011. Rows from `make batch-local` and `make batch` end up in the same tables. To start clean, run `make reset-db` and then `make up`.
- **Options:** `python3 -m src.devdata.generate_sample --help` (date range, seed, output directory).

## Configuration

All tunable values live in one file, [`config/config.yaml`](config/config.yaml): S3 bucket and prefixes, Postgres, Spark master, ingest workers and retries, the low-volume threshold, and the streaming settings (lateness, response horizon, micro-batch size, trigger interval, shuffle partitions). Values can refer to each other (`${s3.bucket}`), so composed values like the raw-data address follow the bucket.

- **Overrides:** an environment variable wins over the file. The overridable names (`S3_BUCKET`, `POSTGRES_HOST`, `STREAM_LATENESS`, ...) are listed in `ENV_OVERRIDES` in `src/common/settings.py`. docker-compose passes them through only when set.
- **Another file:** `GHH_CONFIG=/path/to/file.yaml`.
- **Postgres container:** it reads its database name and credentials from `.env`, not from the YAML. Change them in both places.
- **Command-line flags** on the jobs (`--workers`, `--input-base`, `--max-files-per-trigger`, ...) override the file for one run.

## Streaming

```bash
make stream-local ARGS="--once"    # sample data, local checkpoints, process every file then stop
make stream ARGS="--once"          # S3 raw/, checkpoints on S3
make stream                        # keep running and pick up new files
```

The app replays the hourly files under `raw/` one per micro-batch, in file-modification-time order, and upserts provisional values into the same tables the batch job writes. Weeks become `final` when the watermark passes their end. After a wiped database, also clear the checkpoints (`make reset-db` does both for the local volume). Files must be created in hour order: `make sample-data` does this, and an S3 ingest does not guarantee it (see the plan, Milestone 3).

### How the demo works (simulation only)

The full historical range is ingested into `raw/` up front. `make stream` then simulates time passing: every `trigger_seconds` (default 5) it takes the next `max_files_per_trigger` (default 1) hourly files, computes the metrics and upserts them into Postgres. A checkpoint records which files are done, so a restart resumes instead of starting over. The dashboard reads Postgres, so a page reload shows the new numbers (queries are cached for 30 seconds, there is no auto-refresh). History before the chosen fake "today" can be preloaded with `make batch`.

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
make stream-kafka-local              # terminal 1: Spark consumer, sample cohort (no AWS). `make stream-kafka` uses the S3 cohort
make replay-local                    # terminal 2: producer, data/sample, 5 s per simulated hour
make replay ARGS="--start 2023-11-01 --end 2023-11-07"   # same, but from S3 raw/ (needs AWS)
make kafka-reset                     # delete the topic and the consumer checkpoint to start a replay from scratch
```

Pacing is `replay.seconds_per_hour` in `config/config.yaml` (or `--seconds-per-hour`, 0 = as fast as possible). Topic, partitions and the broker address are in the `kafka:` block. Kafka is not published to the host. The consumer runs in local mode with its checkpoint in the `checkpoints` volume. It reuses the same metric code as the file-based streaming path, only the source differs (`--source kafka`). Verified on the sample data: after `make replay-local` and `make stream-kafka-local ARGS="--once"`, `make compare-local` reports no differences.

## Comparing Batch and Streaming

`make compare` recomputes the three indicators with the batch code from the same raw files and compares them with what the streaming app wrote to Postgres. It writes nothing. Use a database that holds streaming output only, because `make batch` writes the same tables.

```bash
make sample-data-faults                  # sample data plus injected faults, writes data/sample/injected.json
make reset-db && make up                 # empty tables, empty checkpoints
make stream-local ARGS="--once"
make compare-local ARGS="--start 2023-10-16 --end 2023-11-12"
```

- **Result:** exit code 0 and `PASS` when there are no differences, 1 and `FAIL` otherwise. `--report out.csv` writes every difference, `--limit N` sets how many are printed.
- **Compared:** contributors, total and top-3 actions, top-3 share, low-volume flag, items opened, answered, median response time. Zero-activity weeks are ignored on both sides, and `status` is not compared.
- **Cutoff differences:** the split between unanswered and not-yet-eligible (and the 7-day fraction) depends on when follow-up is measured to. If everything else agrees they are listed as `cutoff` and only fail with `--strict`.
- **Injected faults:** `make sample-data-faults FAULTS=25` adds that many events of each kind: duplicated across two files, out of order but inside the lateness allowance (must be counted), and too late (the streaming app must drop them, so `make compare-local` leaves them out of the batch input). The lateness comes from `streaming.lateness` in `config/config.yaml`. Running `make sample-data` again removes the faults.
- **S3:** `make compare ARGS="--start ... --end ..."`, with the same day range the stream replayed.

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
| `make sample-data` | Generate fake GH Archive data under `data/sample/`. No AWS needed |
| `make batch-local ARGS="--start 2023-10-16 --end 2023-11-12"` | Same as `make batch`, but reads `data/sample/` instead of S3. See [Working without AWS](#working-without-aws-sample-data) |
| `make stream-local ARGS="--once"` | Streaming app over `data/sample/`, local mode, checkpoints in the `checkpoints` volume |
| `make stream ARGS="--once"` | Streaming app over S3 `raw/`, checkpoints on S3. Omit `--once` to keep running |
| `make replay` / `make replay-local` | Kafka producer: publish the hourly files from S3 `raw/` (or `data/sample/`) to the topic, in event-time order, one simulated hour per `seconds_per_hour` |
| `make stream-kafka` / `make stream-kafka-local` | Spark consumer: read the Kafka topic and update Postgres (S3 cohort / sample cohort) |
| `make kafka-reset` | Delete the Kafka topic and the consumer checkpoint so a replay starts fresh |
| `make sample-data-faults` | `make sample-data` plus duplicated, out-of-order and too-late events (`FAULTS=25` of each) |
| `make compare-local ARGS="--start ... --end ..."` | Streaming results in Postgres vs. the batch answer key, over `data/sample/` |
| `make compare ARGS="--start ... --end ..."` | The same over S3 `raw/` |
| `make smoke` | All connection checks (`smoke-db`, `smoke-pg`, `smoke-s3`) |
| `make test` / `make lint` | pytest / ruff, run inside the Spark image |
| `make demo-fast` / `make demo-live` | Not built yet (placeholders) |

`smoke-s3` writes a small temporary dataset under `s3://<bucket>/_smoke/` and deletes it afterwards.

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
