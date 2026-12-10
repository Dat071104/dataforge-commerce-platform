#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repo_root"

venv_path="${DATAFORGE_M7_VENV_DIR:-$HOME/.venvs/dataforge-m7-py311}"
mkdir -p "$(dirname "$venv_path")"
python3 -m venv "$venv_path"
"$venv_path/bin/python" -m pip install --disable-pip-version-check -r labs/streaming_cdc/requirements-integration.txt
"$venv_path/bin/python" --version
