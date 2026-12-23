.PHONY: install test lint demo up down
.PHONY: contract-check backfill replay-late-facts incident-triage

PYTHON ?= python
DRY_RUN ?= 1
MAX_BYTES_BILLED ?= 1073741824
LOOKBACK_HOURS ?= 24
DBT_TARGET ?= m3_dev
PROFILES_DIR ?=
DBT_BIN ?=
SKIP_VERIFY ?=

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
