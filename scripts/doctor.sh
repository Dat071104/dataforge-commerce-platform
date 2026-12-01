#!/usr/bin/env bash
set +e

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
workspace_root="$(cd -- "$repo_root/.." && pwd -P)"
required_failures=0

printf '%s\n' 'tool | required | found | version | status'
add_row() {
  printf '%s | %s | %s | %s | %s\n' "$1" "$2" "$3" "$4" "$5"
}

python_exe="$repo_root/.venv/Scripts/python.exe"
if [[ -x "$python_exe" ]]; then
  python_version="$("$python_exe" -c 'import sys; print(".".join(map(str, sys.version_info[:3])))' 2>/dev/null)"
  python_exit=$?
  if [[ "$python_exit" -eq 0 && "$python_version" == 3.11.* ]]; then
    add_row 'Python (.venv)' required yes "$python_version" PASS
  else
    add_row 'Python (.venv)' required yes "${python_version:-version unavailable}" FAIL
    required_failures=$((required_failures + 1))
  fi
else
  add_row 'Python (.venv)' required no 'not found' FAIL
  required_failures=$((required_failures + 1))
fi

if command -v git >/dev/null 2>&1; then
  git_version="$(git --version 2>/dev/null | head -n 1)"
  if [[ -n "$git_version" ]]; then add_row git required yes "$git_version" PASS
  else add_row git required yes 'version unavailable' FAIL; required_failures=$((required_failures + 1)); fi
else
  add_row git required no 'not found' FAIL
  required_failures=$((required_failures + 1))
fi

if command -v docker >/dev/null 2>&1; then
  docker_client="$(docker --version 2>/dev/null | head -n 1)"
  client_exit=$?
  docker_server="$(docker version --format '{{.Server.Version}}' 2>/dev/null)"
  server_exit=$?
  if [[ "$client_exit" -eq 0 && "$server_exit" -eq 0 && -n "$docker_server" ]]; then
    add_row 'Docker client + daemon' required yes "$docker_client; server $docker_server" PASS
  else
    found='no'
    if [[ "$client_exit" -eq 0 ]]; then found='client only'; fi
    add_row 'Docker client + daemon' required "$found" 'daemon unavailable' FAIL
    required_failures=$((required_failures + 1))
  fi
else
  add_row 'Docker client + daemon' required no 'not found' FAIL
  required_failures=$((required_failures + 1))
fi

add_optional_command() {
  tool="$1"
  command_name="$2"
  shift 2
  if command -v "$command_name" >/dev/null 2>&1; then
    output="$("$command_name" "$@" 2>&1)"
    command_exit=$?
    version="$(printf '%s\n' "$output" | head -n 1)"
    if [[ "$command_exit" -eq 0 && -n "$version" ]]; then
      add_row "$tool" warn-only yes "$version" PASS
    else
      add_row "$tool" warn-only yes 'version unavailable' WARN
    fi
  else
    add_row "$tool" warn-only no 'not found' WARN
  fi
}

add_optional_command uv uv --version
add_optional_command gh gh --version
add_optional_command gcloud gcloud --version
terraform_exe="$workspace_root/_tools/terraform-1.17.1/terraform.exe"
if [[ -x "$terraform_exe" ]]; then
  terraform_output="$("$terraform_exe" version 2>&1)"
  terraform_exit=$?
  terraform_version="$(printf '%s\n' "$terraform_output" | head -n 1)"
  if [[ "$terraform_exit" -eq 0 && -n "$terraform_version" ]]; then add_row 'Terraform (_tools)' warn-only yes "$terraform_version" PASS
  else add_row 'Terraform (_tools)' warn-only yes 'version unavailable' WARN; fi
else
  add_row 'Terraform (_tools)' warn-only no 'not found' WARN
fi

dbt_exe="$workspace_root/_tools/dbtenv/Scripts/dbt.exe"
if [[ -x "$dbt_exe" ]]; then
  dbt_output="$("$dbt_exe" --version 2>&1)"
  dbt_exit=$?
  dbt_version="$(printf '%s\n' "$dbt_output" | sed -n 's/.*installed:[[:space:]]*//p' | head -n 1)"
  if [[ -z "$dbt_version" ]]; then dbt_version="$(printf '%s\n' "$dbt_output" | head -n 1)"; fi
  if [[ "$dbt_exit" -eq 0 && -n "$dbt_version" ]]; then add_row 'dbt (_tools)' warn-only yes "$dbt_version" PASS
  else add_row 'dbt (_tools)' warn-only yes 'version unavailable' WARN; fi
else
  add_row 'dbt (_tools)' warn-only no 'not found' WARN
fi

add_optional_command 'Java (Spark runs in Docker)' java -version
add_optional_command 'VS Code' code --version

if [[ "$required_failures" -gt 0 ]]; then exit 1; fi
exit 0
