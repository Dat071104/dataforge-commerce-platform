.PHONY: install test lint demo up down
.PHONY: contract-check backfill replay-late-facts incident-triage
.PHONY: lakehouse-up lakehouse-down lakehouse-smoke replay-cdc-dlq slot-lag dbt-slim

PYTHON ?= python
DRY_RUN ?= 1
MAX_BYTES_BILLED ?= 1073741824
LOOKBACK_HOURS ?= 24
DBT_TARGET ?= m3_dev
PROFILES_DIR ?=
DBT_BIN ?=
SKIP_VERIFY ?=
LAKEHOUSE_COMPOSE_FILE ?= deploy/lakehouse/compose.cloud.yaml
LAKEHOUSE_PROJECT ?= dataforge-lakehouse
SLOT_LAG_STATE ?= deploy/lakehouse/_lakehouse_state/slot_lag_state.json
SLOT_LAG_ARGS ?=
CORRECTIONS ?=
SLIM_STATE_DIR ?= dbt/dataforge/target
SLIM_MODE ?= list
SLIM_TARGET ?= lakehouse_offline

install:
	python -m pip install -e ".[dev]"
test:
	pytest -q
lint:
	ruff check .
up:
	docker compose up -d --wait
down:
	docker compose down
demo:
	dataforge generate --orders 3000 --seed 42
	dataforge ingest
	dataforge db-init
	dataforge db-load
	dataforge db-build
	dataforge db-check
contract-check:
	$(PYTHON) scripts/day2_ops.py contract-check
backfill:
	$(PYTHON) scripts/day2_ops.py backfill --start "$(START)" --end "$(END)" --max-bytes-billed "$(MAX_BYTES_BILLED)" --target "$(DBT_TARGET)" $(if $(PROFILES_DIR),--profiles-dir "$(PROFILES_DIR)",) $(if $(DBT_BIN),--dbt-bin "$(DBT_BIN)",) $(if $(filter 1,$(DRY_RUN)),--dry-run,)
replay-late-facts:
	$(PYTHON) scripts/day2_ops.py replay-late-facts --dates "$(DATES)" --max-bytes-billed "$(MAX_BYTES_BILLED)" --target "$(DBT_TARGET)" $(if $(PROFILES_DIR),--profiles-dir "$(PROFILES_DIR)",) $(if $(DBT_BIN),--dbt-bin "$(DBT_BIN)",) $(if $(filter 1,$(SKIP_VERIFY)),--skip-verify,) $(if $(filter 1,$(DRY_RUN)),--dry-run,)
incident-triage:
	$(PYTHON) scripts/day2_ops.py incident-triage --lookback-hours "$(LOOKBACK_HOURS)" $(if $(filter 1,$(DRY_RUN)),--dry-run,)
lakehouse-up:
	bash scripts/lakehouse_bootstrap_vm.sh
lakehouse-down:
	docker compose --project-name "$(LAKEHOUSE_PROJECT)" -f "$(LAKEHOUSE_COMPOSE_FILE)" down
lakehouse-smoke:
	$(PYTHON) scripts/lakehouse_generate_load.py --seed 42 --orders 50 --customers 10
	docker compose --project-name "$(LAKEHOUSE_PROJECT)" -f "$(LAKEHOUSE_COMPOSE_FILE)" run --rm spark python scripts/lakehouse_cdc_run.py --once
	DBT_DATAFORGE_MAX_BYTES_BILLED="$(MAX_BYTES_BILLED)" $(if $(DBT_BIN),$(DBT_BIN),dbt) build --project-dir dbt/dataforge $(if $(PROFILES_DIR),--profiles-dir "$(PROFILES_DIR)",) --target lakehouse --select stg_lakehouse__orders stg_lakehouse__dim_customer_scd2
# Run inside the Spark runner container on the VM (or via `make replay-cdc-dlq` where PySpark is installed):
#   docker compose -f deploy/lakehouse/compose.cloud.yaml --profile runner run --rm spark python scripts/lakehouse_replay_dlq.py replay --state-dir /var/lib/lakehouse_state --corrections /var/lib/lakehouse_state/corrections.json
replay-cdc-dlq:
	$(PYTHON) scripts/lakehouse_replay_dlq.py replay --corrections "$(CORRECTIONS)"
slot-lag:
	$(PYTHON) scripts/lakehouse_slot_lag.py --state-file "$(SLOT_LAG_STATE)" $(SLOT_LAG_ARGS)
dbt-slim:
	$(PYTHON) scripts/dbt_slim_ci.py --mode "$(SLIM_MODE)" --target "$(SLIM_TARGET)" --state-dir "$(SLIM_STATE_DIR)" --max-bytes-billed "$(MAX_BYTES_BILLED)" $(if $(PROFILES_DIR),--profiles-dir "$(PROFILES_DIR)",) $(if $(DBT_BIN),--dbt-bin "$(DBT_BIN)",) $(if $(filter 1,$(DRY_RUN)),--dry-run,)
