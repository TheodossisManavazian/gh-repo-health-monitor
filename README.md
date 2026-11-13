# GH Repo Health Monitor

A big data pipeline that turns public GitHub activity (GH Archive) into three explainable health indicators per repository, shown on a dashboard. Indicators support dependency review, they do not prove a repo is unsafe or abandoned.

Plan and decisions: [PROJECT_PLAN.md](PROJECT_PLAN.md). Data definitions: [docs/data_model.md](docs/data_model.md). Original scope: `big_data_project_proposal.pdf`.

## Run it

Needs Docker and the AWS CLI (logged in, with access to the project bucket).

```bash
cp .env.example .env      # optional, defaults work
make up                   # Postgres, Spark master + worker, dashboard
make smoke                # checks Postgres, Spark->Postgres, Spark->S3
make help                 # all commands
```

Dashboard: http://localhost:8501 · Spark UI: http://localhost:8080

## Layout

- `src/` all code: `ingest/`, `batch/`, `streaming/`, `dashboard/`, `common/`, `smoke/`, `tests/`
- `docker/` Dockerfiles for the Spark and dashboard images
- `db/` Postgres schema (`init.sql`)
- `Makefile` the commands above
