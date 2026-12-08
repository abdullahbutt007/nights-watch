# Night's Watch — common commands. Run `make help` to see them all.
PY ?= .venv/bin/python
TOOLS = docker compose --profile stream run --rm spark-tools
DBT = cd dbt && ../.venv/bin/dbt
# Production builds never touch the evaluation models (they read the answer key): see make score.
DBT_VARS = $(if $(DAY),--vars '{run_date: "$(DAY)"}' --exclude resource_type:seed tag:evaluation,--exclude tag:evaluation) $(if $(FULL),--full-refresh,)

.DEFAULT_GOAL := help
.PHONY: help setup up down reset status topics simulate demo sample bench peek test lint \
	reference build stream stream-logs stream-stop stream-reset verify test-spark \
	lake-up lake-smoke lake-explore lake-verify lake-compact lake-sql schemas demo-day2 dataset \
	batch trino-smoke trino-sql gold gold-test dbt-docs \
	airflow airflow-logs airflow-check airflow-gold airflow-backfill airflow-maintain detect alerts score console benchmark uninstall

help: ## Show this help
	@grep -E '^[a-z0-9-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

setup: ## Create .venv and install the project + dev tools
	python3 -m venv .venv
	$(PY) -m pip install --upgrade pip
	$(PY) -m pip install -e ".[dev,analytics,console]"

up: ## Start Redpanda + Console, create topics, register data contracts
	docker compose up -d
	@echo "Waiting for topics..."; docker compose wait topic-init >/dev/null 2>&1 || true
	@docker compose logs topic-init | tail -n 10
	@$(PY) -m nightswatch.tools.schemas
	@echo "Console: http://localhost:8085"

schemas: ## Register every contract version (compatibility-checked) and prove breaking changes are refused
	$(PY) -m nightswatch.tools.schemas

down: ## Stop everything (data is kept)
	docker compose --profile stream --profile batch down

reset: ## Stop everything AND delete all stored data: events, checkpoints, lakehouse tables
	docker compose --profile stream --profile batch down -v
	rm -f data/ground_truth/attacks.jsonl

status: ## Show containers and topic sizes
	docker compose ps
	docker exec nw-redpanda rpk topic list

topics: ## (Re)create topics
	docker compose run --rm topic-init

simulate: ## Live stream: 8 sim-hours at 60x (1 sim-minute per second) with random attacks
	$(PY) -m nightswatch.simulator --sink kafka --duration 8h --speed 60

demo: ## Scripted demo day: one of each attack type, streamed at 120x
	$(PY) -m nightswatch.simulator --sink kafka --scenario scenarios/demo.yaml --duration 20h --speed 120

demo-day2: ## Day 2 (8 Dec): new attacks + a firewall upgrade at noon (network contract v1 -> v2)
	$(PY) -m nightswatch.simulator --sink kafka --scenario scenarios/demo_day2.yaml --duration 20h --speed 120

dataset: ## Generate the full 9-day story into Redpanda: a clean history week, then the two attack days
	$(PY) -m nightswatch.simulator --sink kafka --scenario scenarios/history.yaml --duration 7d --speed 0
	$(PY) -m nightswatch.simulator --sink kafka --scenario scenarios/demo.yaml --duration 24h --speed 0
	$(PY) -m nightswatch.simulator --sink kafka --scenario scenarios/demo_day2.yaml --duration 24h --speed 0

sample: ## No Kafka needed: write one simulated day to data/sample/*.jsonl
	$(PY) -m nightswatch.simulator --sink jsonl --duration 24h --speed 0

bench: ## Max producer throughput into Redpanda (one sim-day, as fast as possible)
	$(PY) -m nightswatch.simulator --sink kafka --duration 24h --speed 0

uninstall: ## Remove everything this project put on your machine (images, volumes, venv, data), keep the code. Asks first
	@bash scripts/uninstall.sh

benchmark: ## Measure simulator, lake ingest, Trino queries, dbt and the console API -> docs/benchmarks.md
	$(PY) -m nightswatch.tools.benchmark

peek: ## Read records back: make peek TOPIC=nw.raw.auth N=3
	$(PY) -m nightswatch.tools.peek $(or $(TOPIC),nw.raw.auth) -n $(or $(N),3)

test: ## Run the test suite
	$(PY) -m pytest -q

lint: ## Lint + format check
	$(PY) -m ruff check src tests
	$(PY) -m ruff format --check src tests

# ---------------------------------------------------------------- Stage 2: stream processing
reference: ## Export the asset inventory + staff directory used for enrichment
	$(PY) -m nightswatch.simulator.reference

build: ## Build the Spark image (first time ~3-5 min: downloads Spark + connector jars)
	docker compose --profile stream build spark-stream

stream: reference ## Start the Spark streaming job in the background, then follow its log
	docker compose --profile stream up -d --build spark-stream
	@echo "Spark UI: http://localhost:4040  —  Ctrl+C stops following the log (the job keeps running)"
	docker compose logs -f spark-stream

stream-logs: ## Follow the streaming job's log
	docker compose logs -f spark-stream

stream-stop: ## Stop the streaming job (progress is checkpointed)
	docker compose --profile stream stop spark-stream

stream-reset: ## Stop the job, forget its progress, empty its outputs + lake tables (reprocess from scratch)
	docker compose --profile stream rm -sf spark-stream
	docker volume rm -f nights-watch_spark-checkpoints
	docker exec nw-redpanda rpk topic delete nw.events.clean nw.events.quarantine || true
	docker compose run --rm topic-init
	$(TOOLS) python3 -m nightswatch.lake.reset

verify: ## Prove Stage 2: compare every raw event with the clean output
	$(PY) -m nightswatch.tools.verify_stage2

test-spark: ## Run the full test suite (incl. Spark tests) inside the Spark container
	docker compose --profile stream run --rm --no-deps spark-stream python3 -m pytest -q -p no:cacheprovider tests

# ---------------------------------------------------------------- Stage 3: lakehouse
lake-up: ## Start the lakehouse: SeaweedFS (S3) + Iceberg REST catalog, and create the bucket
	docker compose --profile stream up -d seaweedfs lake-init iceberg-rest
	@docker compose --profile stream logs lake-init | tail -n 2
	@echo "SeaweedFS UI: http://localhost:9333"

lake-smoke: lake-up ## Prove the lakehouse works: create, write, time travel, evolve, merge, rollback
	$(TOOLS) python3 -m nightswatch.lake.smoke

lake-explore: ## Table health, time travel and a first look at what the data shows
	$(TOOLS) python3 -m nightswatch.lake.explore

lake-verify: ## Prove Stage 3: bronze, silver and quarantine match Kafka exactly
	$(TOOLS) python3 -m nightswatch.lake.verify

lake-compact: ## Compact small files, rewrite manifests, expire old snapshots
	$(TOOLS) python3 -m nightswatch.lake.maintain

lake-sql: ## Run SQL on the lakehouse: make lake-sql Q="SELECT count(*) FROM lake.silver.events"
	$(TOOLS) python3 -m nightswatch.lake.sql "$(Q)"

# ---------------------------------------------------------------- Stage 4: analytics
batch: ## Start the batch stack: lakehouse + Trino (no Spark stream; lighter on memory)
	docker compose --profile batch up -d seaweedfs lake-init iceberg-rest trino
	@echo "Trino UI: http://localhost:8090 (takes ~20 s to start)"

trino-smoke: ## Prove Trino reads exactly what Spark wrote: counts, metadata, time travel, evolution
	$(PY) -m nightswatch.analytics.trino_smoke

trino-sql: ## Run SQL through Trino: make trino-sql Q="SELECT count(*) FROM lake.silver.events"
	$(PY) -m nightswatch.analytics.sql "$(Q)"

gold: ## Build + test the gold layer. One day: make gold DAY=2026-12-08. From scratch: make gold FULL=1
	$(DBT) build --profiles-dir . $(DBT_VARS)

gold-test: ## Run the dbt tests only
	$(DBT) test --profiles-dir . --exclude tag:evaluation

# ---------------------------------------------------------------- Stage 5: detection
detect: ## Run the six detectors (+ their tests) over the days after the training window
	$(DBT) build --profiles-dir . --select path:models/detections $(if $(FULL),--full-refresh,)

alerts: ## Show the alerts, most serious first: make alerts (or DAY=2026-12-08)
	$(PY) -m nightswatch.evaluation.alerts $(DAY)

console: ## The security console on http://localhost:8600 (needs Trino: make batch or make airflow)
	@echo "Night's Watch console: http://localhost:8600   (Ctrl+C to stop)"
	$(PY) -m nightswatch.console

score: ## Mark the detectors' homework: load the answer key, build the scorecard, print it
	$(PY) -m nightswatch.evaluation.load_truth
	$(DBT) build --profiles-dir . --select tag:evaluation
	$(PY) -m nightswatch.evaluation.report

dbt-docs: ## Generate dbt docs + lineage graph and serve them on http://localhost:8580
	$(DBT) docs generate --profiles-dir . && ../.venv/bin/dbt docs serve --profiles-dir . --host 127.0.0.1 --port 8580

AIRFLOW = docker compose --profile batch exec airflow airflow

airflow: ## Start Airflow (+ the batch stack) on http://localhost:8080. First run builds the image
	docker compose --profile batch up -d --build --wait airflow
	@echo "Airflow UI: http://localhost:8080 (no login locally)"

airflow-logs: ## Follow Airflow's log (Ctrl+C stops following; Airflow keeps running)
	docker compose logs -f airflow

airflow-check: ## Parse every DAG inside Airflow and list any import errors
	$(AIRFLOW) dags list-import-errors

airflow-gold: ## Build gold for one day via Airflow: make airflow-gold DAY=2026-12-08
	@test -n "$(DAY)" || (echo "Usage: make airflow-gold DAY=YYYY-MM-DD"; exit 1)
	$(AIRFLOW) dags unpause nightswatch_gold_daily
	$(AIRFLOW) dags trigger nightswatch_gold_daily --conf '{"run_date": "$(DAY)"}'

airflow-backfill: ## Backfill a range via Airflow: make airflow-backfill FROM=2026-12-07 TO=2026-12-08
	@test -n "$(FROM)" -a -n "$(TO)" || (echo "Usage: make airflow-backfill FROM=YYYY-MM-DD TO=YYYY-MM-DD"; exit 1)
	$(AIRFLOW) dags unpause nightswatch_backfill
	$(AIRFLOW) dags trigger nightswatch_backfill --conf '{"start": "$(FROM)", "end": "$(TO)"}'

airflow-maintain: ## Run lake maintenance now (compact, expire snapshots, remove orphans, analyze)
	$(AIRFLOW) dags unpause nightswatch_lake_maintenance
	$(AIRFLOW) dags trigger nightswatch_lake_maintenance
