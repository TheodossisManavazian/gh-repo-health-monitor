SHELL := /bin/bash
COMPOSE ?= docker compose

# Exports short-lived AWS credentials from the AWS CLI into this shell so containers can reach S3.
# Needs a working `aws sts get-caller-identity` on the host. Nothing is written to disk.
AWS_ENV := eval "$$(aws configure export-credentials --format env)"

# streaming.lateness from config/config.yaml, in whole hours (used to place injected late events)
LATENESS_HOURS := $(shell sed -n 's/^ *lateness: *\([0-9][0-9]*\) hour.*/\1/p' config/config.yaml)
FAULTS ?= 25

# For long-running boto3 jobs (ingest, replay): mount the host's AWS config (read-write: boto3 saves refreshed tokens under
# ~/.aws/login/cache) so boto3 inside the container uses the same login and refreshes its own short-lived credentials. Exported credentials (AWS_ENV) expire after ~15 minutes.
AWS_MOUNT := -v $(HOME)/.aws:/home/spark/.aws -e AWS_PROFILE

RUN := $(COMPOSE) run --rm spark-app
SUBMIT := /opt/spark/bin/spark-submit

.DEFAULT_GOAL := help
.PHONY: help up down logs ps psql reset-db ingest batch smoke smoke-db smoke-pg smoke-s3 batch-local stream stream-local replay replay-local stream-kafka stream-kafka-local kafka-reset sample-data sample-data-faults compare compare-local test lint demo-fast demo-live

help: ## Show this list
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-20s %s\n", $$1, $$2}'

up: ## Build and start Postgres, Kafka, Spark (master + worker) and the dashboard
	$(COMPOSE) up -d --build --wait kafka postgres spark-master spark-worker dashboard
	@echo "Dashboard: http://localhost:8501   Spark UI: http://localhost:8080"

down: ## Stop everything (keeps the database volume)
	$(COMPOSE) down

logs: ## Follow container logs
	$(COMPOSE) logs -f --tail=100

ps: ## Show container status
	$(COMPOSE) ps

psql: ## Open a psql shell in the database
	$(COMPOSE) exec postgres psql -U ghhealth ghhealth

reset-db: ## Delete the database volume (re-runs db/init.sql on next `make up`)
	$(COMPOSE) down -v

ingest: ## Download GH Archive hours, keep cohort repos, upload to S3 raw/. Usage: make ingest ARGS="--start 2023-11-01 --end 2023-11-01"
	$(COMPOSE) run --rm --no-deps $(AWS_MOUNT) spark-app python3 -m src.ingest.run $(ARGS)

batch: ## Run the Spark batch job over raw/ and write Postgres. Usage: make batch ARGS="--start 2023-11-01 --end 2023-11-01" (add --dry-run to skip writing)
	$(AWS_ENV) && $(RUN) $(SUBMIT) src/batch/job.py $(ARGS)

stream: ## Spark streaming app over S3 raw/, checkpoints on S3. Usage: make stream ARGS="--once" (omit --once to keep running)
	$(AWS_ENV) && $(RUN) $(SUBMIT) src/streaming/job.py $(ARGS)

stream-local: ## Streaming app over data/sample, local mode, checkpoints in the `checkpoints` volume. Usage: make stream-local ARGS="--once"
	$(COMPOSE) run --rm -e SPARK_MASTER_URL='local[*]' spark-app $(SUBMIT) src/streaming/job.py --input-base file:///data/sample/raw/ --cohort file:///data/sample/repos.csv --checkpoint-base file:///checkpoints/streaming/ $(ARGS)

replay: ## Kafka producer: publish S3 raw/ hours to the topic in time order. Usage: make replay ARGS="--start 2023-11-01 --end 2023-11-07 --seconds-per-hour 5"
	$(COMPOSE) run --rm --no-deps $(AWS_MOUNT) spark-app python3 -m src.replay.producer $(ARGS)

replay-local: ## Like `make replay` but reads data/sample (no AWS). Usage: make replay-local ARGS="--seconds-per-hour 0"
	$(COMPOSE) run --rm --no-deps spark-app python3 -m src.replay.producer --input-base file:///data/sample/raw/ $(ARGS)

stream-kafka: ## Spark consumer: read the Kafka topic, update Postgres. Cohort from S3, local mode, checkpoints in the `checkpoints` volume. Usage: make stream-kafka ARGS="--once"
	$(AWS_ENV) && $(COMPOSE) run --rm -e SPARK_MASTER_URL='local[*]' spark-app $(SUBMIT) src/streaming/job.py --source kafka --checkpoint-base file:///checkpoints/kafka/ $(ARGS)

stream-kafka-local: ## Like `make stream-kafka` with the data/sample cohort (no AWS). Usage: make stream-kafka-local ARGS="--once"
	$(COMPOSE) run --rm -e SPARK_MASTER_URL='local[*]' spark-app $(SUBMIT) src/streaming/job.py --source kafka --cohort file:///data/sample/repos.csv --checkpoint-base file:///checkpoints/kafka/ $(ARGS)

kafka-reset: ## Delete the Kafka topic and the consumer's checkpoint so a replay starts fresh (Postgres rows stay)
	-$(COMPOSE) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic gh-events
	$(COMPOSE) run --rm --no-deps spark-app rm -rf /checkpoints/kafka

sample-data: ## Generate fake GH Archive data under data/sample (no AWS needed)
	python3 -m src.devdata.generate_sample

sample-data-faults: ## Like sample-data, plus events that arrive duplicated, out of order and too late (data/sample/injected.json). Usage: make sample-data-faults FAULTS=25
	python3 -m src.devdata.generate_sample --inject-faults $(FAULTS) --lateness-hours $(LATENESS_HOURS) $(ARGS)

compare: ## Check streaming results in Postgres against the batch answer key (S3 raw/). Usage: make compare ARGS="--start 2023-11-01 --end 2023-11-30"
	$(AWS_ENV) && $(RUN) $(SUBMIT) src/compare/run.py $(ARGS)

compare-local: ## Like `make compare` but reads data/sample (uses data/sample/injected.json if present). Usage: make compare-local ARGS="--start 2023-10-16 --end 2023-11-12"
	$(RUN) $(SUBMIT) src/compare/run.py --input-base file:///data/sample/raw/ --cohort file:///data/sample/repos.csv $(if $(wildcard data/sample/injected.json),--injected /data/sample/injected.json) $(ARGS)

batch-local: ## Like `make batch` but reads data/sample instead of S3. Usage: make batch-local ARGS="--start 2023-10-16 --end 2023-11-12"
	$(RUN) $(SUBMIT) src/batch/job.py --input-base file:///data/sample/raw/ --cohort file:///data/sample/repos.csv $(ARGS)

smoke: smoke-db smoke-pg smoke-s3 ## Run all connection checks

smoke-db: ## Can our code reach Postgres? Does the schema exist?
	$(RUN) python3 -m src.smoke.db

smoke-pg: ## Can Spark read/write Postgres over JDBC?
	$(RUN) $(SUBMIT) src/smoke/spark_pg.py

smoke-s3: ## Can Spark (driver + workers) read/write our S3 bucket?
	$(AWS_ENV) && $(RUN) $(SUBMIT) src/smoke/s3.py

test: ## Run unit tests
	$(RUN) python3 -m pytest src/tests -q

lint: ## Lint with ruff
	$(RUN) ruff check src

demo-fast: ## (not built yet) load saved results and open the dashboard
	@echo "Not built yet. Planned: load a pg_dump seed, start the dashboard."

demo-live: ## (not built yet) run the pipeline on a small slice, then open the dashboard
	@echo "Not built yet. Planned: batch/streaming job on a small slice, then the dashboard."
