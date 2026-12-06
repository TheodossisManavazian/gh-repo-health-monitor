SHELL := /bin/bash
COMPOSE ?= docker compose

# Exports short-lived AWS credentials from the AWS CLI into this shell so containers can reach S3.
# Needs a working `aws sts get-caller-identity` on the host. Nothing is written to disk.
AWS_ENV := eval "$$(aws configure export-credentials --format env)"

# For long-running boto3 jobs (ingest, replay): mount the host's AWS config (read-write: boto3 saves refreshed tokens under
# ~/.aws/login/cache) so boto3 inside the container uses the same login and refreshes its own short-lived credentials. Exported credentials (AWS_ENV) expire after ~15 minutes.
AWS_MOUNT := -v $(HOME)/.aws:/home/spark/.aws -e AWS_PROFILE

# First day of the replayed ("live") part of the demo. `make demo-reset` removes everything from this date on.
DEMO_START ?= 2023-04-03

RUN := $(COMPOSE) run --rm spark-app
SUBMIT := /opt/spark/bin/spark-submit

.DEFAULT_GOAL := help
.PHONY: help up down logs ps psql reset-db ingest batch replay stream-kafka kafka-reset demo-reset live live-down live-logs live-reset compare test lint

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

replay: ## Kafka producer: publish S3 raw/ hours to the topic in time order. Usage: make replay ARGS="--start 2023-11-01 --end 2023-11-07 --seconds-per-hour 5"
	$(COMPOSE) run --rm --no-deps $(AWS_MOUNT) spark-app python3 -m src.replay.producer $(ARGS)

stream-kafka: ## Spark consumer: read the Kafka topic, update Postgres. Cohort from S3, local mode, checkpoints in the `checkpoints` volume. Usage: make stream-kafka ARGS="--once"
	$(AWS_ENV) && $(COMPOSE) run --rm -e SPARK_MASTER_URL='local[*]' spark-app $(SUBMIT) src/streaming/job.py --source kafka --checkpoint-base file:///checkpoints/kafka/ $(ARGS)

kafka-reset: ## Delete the Kafka topic and the consumer's checkpoint so a replay starts fresh (Postgres rows stay)
	-$(COMPOSE) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic gh-events
	$(COMPOSE) run --rm --no-deps spark-app rm -rf /checkpoints/kafka

demo-reset: kafka-reset ## Reset the live demo: clear Kafka + checkpoint and delete Postgres rows from DEMO_START (default 2023-04-03). Stop the consumer and replay first
	$(COMPOSE) exec -T postgres psql -U ghhealth ghhealth -v ON_ERROR_STOP=1 \
		-c "delete from repo_week_metrics where week_start >= '$(DEMO_START)';" \
		-c "delete from repo_response_metrics where week_start >= '$(DEMO_START)';" \
		-c "delete from events where action_at >= '$(DEMO_START)';"

# Always-on simulated live feed. START is the simulated "today": everything before it loads at once, then time advances
# at replay.seconds_per_hour. Reads data/sample by default. For S3: REPLAY_INPUT_BASE=s3a://.../raw/ LIVE_COHORT=s3a://.../repos.csv
live: ## Start the always-on producer + consumer. Usage: make live START=2023-10-23 [SECONDS_PER_HOUR=0.5] (resumes where it stopped)
	REPLAY_ANCHOR='$(START)' REPLAY_SECONDS_PER_HOUR='$(SECONDS_PER_HOUR)' $(COMPOSE) --profile live up -d --no-deps producer consumer
	@echo "Producer and consumer running. Follow with: make live-logs   Dashboard: http://localhost:8501"

live-down: ## Stop the always-on producer + consumer (progress is kept; `make live` resumes)
	$(COMPOSE) --profile live stop producer consumer

live-logs: ## Follow the producer and consumer logs
	$(COMPOSE) --profile live logs -f --tail=50 producer consumer

live-reset: live-down kafka-reset ## Start the live feed over: stop it, clear Kafka, the checkpoint, the replay position and all metrics in Postgres
	$(COMPOSE) exec -T postgres psql -U ghhealth ghhealth -v ON_ERROR_STOP=1 \
		-c "truncate events, repo_week_metrics, repo_response_metrics;" \
		-c "drop table if exists replay_state;"

compare: ## Check streaming results in Postgres against the batch answer key (S3 raw/). Usage: make compare ARGS="--start 2023-11-01 --end 2023-11-30"
	$(AWS_ENV) && $(RUN) $(SUBMIT) src/compare/run.py $(ARGS)

test: ## Run unit tests
	$(RUN) python3 -m pytest src/tests -q

lint: ## Lint with ruff
	$(RUN) ruff check src

