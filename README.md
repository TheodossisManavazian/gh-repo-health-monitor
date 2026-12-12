# GH Repo Health Monitor

A big data pipeline that turns public GitHub activity ([GH Archive](https://www.gharchive.org/)) into three health indicators per repository, shown on a live dashboard. The indicators support dependency review. They do not prove a repository is unsafe or abandoned.

| Indicator | What It Shows |
|---|---|
| Weekly Active Contributors | Distinct non-bot accounts with a qualifying action each UTC week |
| Top-3 Contributor Share | How concentrated that activity is in the three most active accounts |
| Time to First Human Response | How fast new issues and PRs get a first non-author, non-bot reply |

Exact definitions and rules: [docs/metrics.md](docs/metrics.md). Event fields and tables: [docs/data_model.md](docs/data_model.md). Scope: [docs/big_data_project_proposal.pdf](docs/big_data_project_proposal.pdf).

## Architecture

```
GH Archive -> ingest -> S3 raw files -> replay producer -> Kafka -> Spark Structured Streaming -> PostgreSQL -> Streamlit
                              '-> Spark batch jobs (history + answer key) -> PostgreSQL
```

| Stage | Code | What It Does |
|---|---|---|
| Ingest | `src/ingest` | Downloads GH Archive hours, keeps the cohort repositories, uploads to S3 `raw/` with a manifest |
| Batch | `src/batch` | Spark job over `raw/` that computes the indicators. Loads history and serves as the answer key |
| Replay | `src/replay` | Publishes the hourly files to Kafka in event-time order, one simulated hour per `replay.seconds_per_hour` |
| Streaming | `src/streaming` | Spark consumer that computes the indicators from Kafka and upserts Postgres. A checkpoint makes restarts resume. Response time is stateful (`transformWithStateInPandas`) |
| Lifetime | `src/batch/lifetime.py` | Once per finished week, compacts new raw days to Parquet and updates the cohort-wide tables behind the Historical page |
| Compare | `src/compare` | Checks the streaming results against the batch answer key |
| Dashboard | `src/dashboard` | Streamlit, reads Postgres only |

Everything runs in Docker on one machine. Only the S3 bucket is on AWS.

## Run It

Needs Docker Desktop (about 8 GB memory, 20 GB disk) and GNU make. The local sample data needs no AWS access.

```bash
cp .env.example .env              # optional, the defaults work
python3 -m src.devdata.generate_sample   # fake GH Archive files in data/sample/ (stdlib only)
make up                           # Postgres, Kafka, Spark, dashboard at http://localhost:8501
make live-reset                   # clear any earlier run
make demo-prep START=2023-10-30   # load all history before that Monday (batch + lifetime jobs)
make live START=2023-10-30        # stream the later weeks, one simulated week per 60 seconds
```

`make help` lists every command. Other useful ones: `make live-logs`, `make live-down`, `make down`, `make psql`, `make test`, `make lint`.

**Sample data:** covers 2023-10-16 to 2023-11-12. `--inject-faults N --lateness-hours H` adds duplicate, out-of-order and too-late events for the compare check.

**S3 data:** needs AWS CLI v2 logged in with access to the bucket. Set `REPLAY_INPUT_BASE=s3a://<bucket>/raw/` and `LIVE_COHORT=s3a://<bucket>/sample/repos.csv` for both `make demo-prep` and `make live`. `make ingest ARGS="--start 2023-11-01 --end 2023-11-01"` fills `raw/`. Credentials are read from `~/.aws` and never written to disk.

**Check streaming against batch:** `make compare ARGS="--start 2023-04-03 --end 2023-04-30"`. Exit code 0 and `PASS` mean the streaming output matches the batch recomputation.

## Configuration

All tunable values are in [`config/config.yaml`](config/config.yaml). An environment variable wins over the file (names in `ENV_OVERRIDES`, `src/common/settings.py`). The Postgres container reads its credentials from `.env`, so change them there too.

## Layout

| Path | Contents |
|---|---|
| `config/` | `config.yaml` and the AWS credential-helper config |
| `src/` | All code (see Architecture), plus `common/` shared helpers, `devdata/` sample generator, `tests/` |
| `db/` | `init.sql`, the Postgres schema |
| `docker/` | Dockerfiles for the Spark and dashboard images |
| `docs/` | Metric definitions, data model, proposal |
| `Makefile`, `docker-compose.yml` | How everything runs |
| `requirements-*.txt` | Pinned dependencies per image |

The Spark image uses Python 3.12 with `pyspark` from PyPI. The jar versions in `docker/spark/Dockerfile` are pinned together, so change them together.
