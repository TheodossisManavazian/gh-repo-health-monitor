# GH Repo Health Monitor

A big data pipeline that turns public GitHub activity ([GH Archive](https://www.gharchive.org/)) into three explainable health indicators per repository, shown on a dashboard. The indicators support dependency review. They do not prove a repository is unsafe or abandoned.

| Indicator | What it shows |
|---|---|
| Weekly active contributors | Distinct non-bot accounts with a qualifying action each UTC week |
| Top-3 contributor share | How concentrated that activity is in the three most active accounts |
| Time to first human response | How fast new issues and PRs get a first non-author, non-bot reply |

The data is a replay of historical GH Archive files (simulated streaming), not live. Scope and definitions come from `big_data_project_proposal.pdf`.

**Status:** the Docker stack, Postgres schema, connection checks and the ingest pipeline work. The batch metric job and a first dashboard work (one day of data ingested so far). The streaming job is not built yet (see [Phase 2 in the plan](PROJECT_PLAN.md#phase-2-build)).

## Documents

- [PROJECT_PLAN.md](PROJECT_PLAN.md): architecture, stack, decisions, task list. Start here.
- [docs/data_model.md](docs/data_model.md): event fields, Postgres tables, metric rules.

## Architecture

```
GH Archive -> S3 raw files -> Spark (clean + compute metrics) -> PostgreSQL -> Streamlit dashboard
                                          '-> Parquet on S3 (per-commit table, drill-down view, built later)
```

A separate Spark batch job recomputes the same metrics to check the streaming results. Kafka is added last, in front of the streaming app. Everything runs in Docker on a laptop. Only the S3 bucket is on AWS.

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
| `make smoke` | All connection checks (`smoke-db`, `smoke-pg`, `smoke-s3`) |
| `make test` / `make lint` | pytest / ruff, run inside the Spark image |
| `make demo-fast` / `make demo-live` | Not built yet (placeholders) |

`smoke-s3` writes a small temporary dataset under `s3://<bucket>/_smoke/` and deletes it afterwards.

## Layout

| Path | Contents |
|---|---|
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
