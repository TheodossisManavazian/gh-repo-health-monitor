SHELL := /bin/bash
COMPOSE ?= docker compose

# Exports short-lived AWS credentials from the AWS CLI into this shell so containers can reach S3.
# Needs a working `aws sts get-caller-identity` on the host. Nothing is written to disk.
AWS_ENV := eval "$$(aws configure export-credentials --format env)"

# For long-running boto3 jobs (ingest): mount the host's AWS config (read-write: boto3 saves refreshed tokens under
# ~/.aws/login/cache) so boto3 inside the container uses the same login and refreshes its own short-lived credentials. Exported credentials (AWS_ENV) expire after ~15 minutes.
AWS_MOUNT := -v $(HOME)/.aws:/home/spark/.aws -e AWS_PROFILE

RUN := $(COMPOSE) run --rm spark-app
SUBMIT := /opt/spark/bin/spark-submit

.DEFAULT_GOAL := help
.PHONY: help up down logs ps psql reset-db ingest batch lifetime demo-prep live live-down live-logs live-watch live-reset compare test lint

help: ## Show this list
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-20s %s\n", $$1, $$2}'

up: ## Build and start Postgres, Kafka, Spark (master + worker) and the dashboard
	$(COMPOSE) up -d --build --wait kafka postgres spark-master spark-worker dashboard
	@echo "Dashboard: http://localhost:8501   Spark UI: http://localhost:8080"

down: ## Stop everything, live services included (keeps the database volume)
	$(COMPOSE) --profile live down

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

lifetime: ## Update the Historical page tables once (compacts new raw days, adds the newest events). Usage: make lifetime ARGS="--through 2023-11-06" (omit for all data; --dry-run to skip writing)
	$(AWS_ENV) && $(RUN) $(SUBMIT) src/batch/lifetime.py $(ARGS)

# Same inputs as the `lifetime` watcher service in docker-compose.yml, so the prep and the watcher share one events layer.
REPLAY_INPUT_BASE ?= file:///data/sample/raw/
LIVE_COHORT ?= file:///data/sample/repos.csv
LIVE_EVENTS_BASE ?= file:///events/

# The Spark steps read S3 through the host's AWS login and renew credentials themselves (src/common/aws_process.py).
# With local paths the login is never used.
PREP_RUN = $(COMPOSE) run --rm --no-deps -e SPARK_MASTER_URL='local[*]' spark-app
PREP_SPARK = $(COMPOSE) run --rm --no-deps -v $(HOME)/.aws:/home/spark/.aws -e AWS_CONFIG_FILE=/app/config/aws-process.ini \
	-e AWS_SHARED_CREDENTIALS_FILE=/dev/null -e HOST_AWS_PROFILE="$$AWS_PROFILE" -e REPLAY_END='$(END)' -e SPARK_MASTER_URL='local[*]' spark-app

# Everything before the demo's first Monday is loaded ahead of time, so the dashboard has data at once and the stream
# only handles the weeks after it. Three steps, all in local Spark mode against the same inputs as the live services:
#   1. batch job   -> repo_week_metrics, repo_response_metrics, events (Overview and Repository pages)
#   2. lifetime job -> the Historical page tables and the shared Parquet events layer (all raw days are compacted now,
#                      so the weekly runs during the demo only add events to the state)
#   3. replay seed -> tells the producer to resume at that Monday instead of the first raw file
demo-prep: ## Load history before a demo. Usage: make demo-prep START=2023-10-23 (after live-reset, before `make live START=...`). Local sample data by default, S3 when REPLAY_INPUT_BASE etc. are s3a://
	@test -n "$(START)" || { echo "Usage: make demo-prep START=YYYY-MM-DD"; exit 2; }
	$(PREP_SPARK) $(SUBMIT) src/batch/job.py --demo-start $(START) --input-base=$(REPLAY_INPUT_BASE) --cohort=$(LIVE_COHORT)
	$(PREP_SPARK) $(SUBMIT) src/batch/lifetime.py --demo-start $(START) --compact-all --input-base=$(REPLAY_INPUT_BASE) --cohort=$(LIVE_COHORT) --events-base=$(LIVE_EVENTS_BASE)
	$(PREP_RUN) python3 -m src.replay.seed --start $(START)

# Always-on simulated live feed. START is the simulated "today": everything before it loads at once, then time advances
# at replay.seconds_per_hour. Reads data/sample by default. For S3: REPLAY_INPUT_BASE=s3a://.../raw/ LIVE_COHORT=s3a://.../repos.csv
live: ## Start the always-on producer + consumer. Usage: make live START=2023-10-23 [END=2023-04-30] [SECONDS_PER_WEEK=20] (resumes where it stopped; SECONDS_PER_HOUR also works)
	REPLAY_END='$(END)' REPLAY_ANCHOR='$(START)' REPLAY_SECONDS_PER_HOUR='$(if $(SECONDS_PER_WEEK),$(shell awk 'BEGIN{print $(SECONDS_PER_WEEK)/168}'),$(SECONDS_PER_HOUR))' $(COMPOSE) --profile live up -d --no-deps producer consumer lifetime
	@echo "Producer and consumer running. Follow with: make live-logs   Dashboard: http://localhost:8501"

live-down: ## Stop the always-on producer + consumer (progress is kept; `make live` resumes)
	$(COMPOSE) --profile live stop producer consumer lifetime

live-logs: ## Follow the producer and consumer logs
	$(COMPOSE) --profile live logs -f --tail=50 producer consumer lifetime

live-watch: ## Quiet progress view for a demo: one producer line per simulated day, and the lifetime job's week-finished lines
	$(COMPOSE) --profile live logs -f --no-log-prefix --tail=0 producer lifetime | grep --line-buffered -E '00:00 UTC|caught_up|cutoff is now|window|written|Traceback|Error'

live-reset: live-down ## Start the live feed over: stop it, clear Kafka, the checkpoint, the replay position and all metrics in Postgres
	-$(COMPOSE) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic gh-events
	$(COMPOSE) run --rm --no-deps spark-app rm -rf /checkpoints/kafka
	$(COMPOSE) exec -T postgres psql -U ghhealth ghhealth -v ON_ERROR_STOP=1 \
		-c "truncate events, repo_week_metrics, repo_response_metrics;" \
		-c "drop table if exists replay_state, cohort_week_totals, repo_lifetime, lifetime_meta, lifetime_actor_weeks, lifetime_items;"

compare: ## Check streaming results in Postgres against the batch answer key (S3 raw/). Usage: make compare ARGS="--start 2023-11-01 --end 2023-11-30"
	$(AWS_ENV) && $(RUN) $(SUBMIT) src/compare/run.py $(ARGS)

test: ## Run unit tests
	$(RUN) python3 -m pytest src/tests -q

lint: ## Lint with ruff
	$(RUN) ruff check src

