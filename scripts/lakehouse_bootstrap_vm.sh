#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE_FILE="${REPO_ROOT}/deploy/lakehouse/compose.cloud.yaml"
PROJECT_NAME="${LAKEHOUSE_PROJECT:-dataforge-lakehouse}"
PYTHON_BIN="${PYTHON:-python3}"

mkdir -p \
  "${REPO_ROOT}/deploy/lakehouse/_lakehouse_state" \
  "${REPO_ROOT}/deploy/lakehouse/_lakehouse_ivy"

"${PYTHON_BIN}" "${REPO_ROOT}/scripts/lakehouse_bootstrap.py" --action ensure-env

docker compose \
  --project-name "${PROJECT_NAME}" \
  --file "${COMPOSE_FILE}" \
  up --detach --wait postgres kafka

"${PYTHON_BIN}" "${REPO_ROOT}/scripts/lakehouse_bootstrap.py" --action create-topics

docker compose \
  --project-name "${PROJECT_NAME}" \
  --file "${COMPOSE_FILE}" \
  up --detach --build --wait schema-registry connect

"${PYTHON_BIN}" "${REPO_ROOT}/scripts/lakehouse_bootstrap.py" --action register-connector

# Verify Postgres schema seed state and logical replication slot directly.
docker compose \
  --project-name "${PROJECT_NAME}" \
  --file "${COMPOSE_FILE}" \
  exec -T postgres \
  psql \
    --username "${POSTGRES_USER:-dataforge_lakehouse}" \
    --dbname "${POSTGRES_DB:-dataforge_operational}" \
    --no-align --tuples-only --field-separator='|' \
    --command "SELECT (SELECT COUNT(*) FROM dataforge_operational.orders), (SELECT COUNT(*) FROM dataforge_operational.customers), (SELECT COUNT(*) FROM pg_replication_slots WHERE slot_name = 'dataforge_lakehouse_slot' AND plugin = 'pgoutput');"
