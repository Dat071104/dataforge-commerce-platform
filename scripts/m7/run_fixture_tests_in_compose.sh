#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repo_root"

state_dir="labs/streaming_cdc/_state"
mkdir -p "$state_dir"
results_path="$state_dir/m7_fixture_unit_results.xml"

docker compose --project-name dataforge-w8 --file labs/streaming_cdc/compose.yaml build spark
docker compose --project-name dataforge-w8 --file labs/streaming_cdc/compose.yaml run \
  --rm --no-deps \
  --env REQUIRE_SCD2_SPARK_PARITY=1 \
  spark sh -lc 'set -e
    python -m pip install --disable-pip-version-check -r labs/streaming_cdc/requirements-dev.txt
    python -m pytest -q tests/streaming_cdc --junitxml=labs/streaming_cdc/_state/m7_fixture_unit_results.xml
  '

test -s "$results_path"
docker compose --project-name dataforge-w8 --file labs/streaming_cdc/compose.yaml pull postgres kafka schema-registry
docker compose --project-name dataforge-w8 --file labs/streaming_cdc/compose.yaml build connect spark
printf 'Fixture/unit suite passed; result: %s\n' "$results_path"
