#!/usr/bin/env bash
set -Eeuo pipefail

LOG_TAG="dataforge-m5-c1-build"
_CLEANUP_AUTH_DIR=""
_CLEANUP_WORK_DIR=""
_CLEANUP_REGISTRY="us-central1-docker.pkg.dev"
_CURRENT_STEP="init"
_BUILD_RECEIPT_WRITTEN=0
_BUILD_RECEIPT_URI=""
_BUILD_COMMIT_SHA=""
_BUILD_BUNDLE_URI=""
_BUILD_BUNDLE_SHA256=""
_CLEANUP_HEADER_FILE=""
_STEP_LOG=""
_PRIOR_FAIL_LOG=""

# Pinned Docker Engine + Compose v2 packages (official Docker bookworm repo, verified by GPG fingerprint)
DOCKER_APT_KEY_URL="https://download.docker.com/linux/debian/gpg"
DOCKER_APT_KEY_FINGERPRINT="9DC858229FC7DD38854AE2D88D81803C0EBFCD88"
DOCKER_APT_REPO_URL="https://download.docker.com/linux/debian"
DOCKER_APT_SUITE="bookworm"
DOCKER_APT_COMPONENT="stable"
DOCKER_CE_VERSION="5:28.5.2-1~debian.12~bookworm"
DOCKER_CE_CLI_VERSION="5:28.5.2-1~debian.12~bookworm"
CONTAINERD_IO_VERSION="1.7.29-1~debian.12~bookworm"
DOCKER_BUILDX_PLUGIN_VERSION="0.29.1-1~debian.12~bookworm"
DOCKER_COMPOSE_PLUGIN_VERSION="2.40.3-1~debian.12~bookworm"
DOCKER_APT_KEYRING="/etc/apt/keyrings/docker.gpg"
DOCKER_APT_LIST="/etc/apt/sources.list.d/docker.list"

# Worst-case wall clock if every bounded step hits its limit (minutes):
#   metadata reads ~14 x 3 x 10s = 7; base apt prereqs (when missing) 10; legacy pkg remove + key/repo setup 6;
#   docker-ce/cli/containerd/buildx/compose apt update/install 5 + 10 = 15; docker daemon cfg + restart + info 4;
#   bundle download 3 x 120s = 6; git verify/fetch 5 + 5 = 10;
#   airflow base pull (best-effort) 3 x 7 = 21; airflow build (BuildKit + single legacy fallback inside 45m budget) 45; airflow push 20;
#   weather base pull (best-effort) 3 x 3 = 9; weather build (BuildKit + single legacy fallback inside 10m budget) 10; weather push 10;
#   validate-secrets (read-only Secret Manager format check) 2;
#   in-VM Option B+ runtime self-test (throwaway PG + secrets, airflow db migrate, dags test dry_run=true, compose down + rm + fallback down) 22;
#   docker logins 2 x 1 = 2; receipt upload 3 x 120s = 6; EXIT-trap failure receipt 3 x 120s = 6
#   => ~211 min (< 3.6h), leaving >= 29 min margin under the 4h (240 min) max_run_duration STOP backstop.

metadata() {
  curl --fail --silent --show-error --max-time 10 --retry 2 \
    -H 'Metadata-Flavor: Google' \
    "http://metadata.google.internal/computeMetadata/v1/$1"
}

fetch_access_token() {
  local token_json=""
  token_json="$(metadata instance/service-accounts/default/token)" || return $?
  python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])' <<<"$token_json" || return $?
}

write_auth_header_file() {
  local dest_file="$1"
  local token=""
  token="$(fetch_access_token)" || return $?
  touch "$dest_file" || return $?
  chmod 0600 "$dest_file" || return $?
  printf 'Authorization: Bearer %s\n' "$token" > "$dest_file" || return $?
  unset token
}

clear_prior_fail_log() {
  if [[ -n "${_PRIOR_FAIL_LOG:-}" ]]; then
    rm -f -- "${_PRIOR_FAIL_LOG}"
    _PRIOR_FAIL_LOG=""
  fi
}

begin_step() {
  local step_name="$1"
  local prev_step="${_CURRENT_STEP:-}"
  _CURRENT_STEP="$step_name"
  if [[ -z "${_STEP_LOG:-}" ]]; then
    _STEP_LOG="$(mktemp)"
    chmod 0600 "$_STEP_LOG"
  fi
  if [[ "$prev_step" != "$step_name" ]]; then
    : > "$_STEP_LOG"
  fi
}

run_step_logged() {
  local step_name="$1"
  shift
  begin_step "$step_name"
  "$@" 2>&1 | tee -a "$_STEP_LOG"
}

gcs_download() {
  local gcs_uri="$1"
  local dest_file="$2"
  local api_url=""
  local header_file=""
  api_url="$(
    python3 - "$gcs_uri" <<'PY'
import sys
import urllib.parse

uri = sys.argv[1]
if not uri.startswith("gs://"):
    raise SystemExit(1)
bucket, obj = uri[5:].split("/", 1)
print(
    f"https://storage.googleapis.com/storage/v1/b/{urllib.parse.quote(bucket, safe='')}"
    f"/o/{urllib.parse.quote(obj, safe='')}?alt=media"
)
PY
  )"
  header_file="$(mktemp)"
  _CLEANUP_HEADER_FILE="$header_file"
  chmod 0600 "$header_file"
  local rc=0
  if write_auth_header_file "$header_file"; then
    curl --fail --silent --show-error --max-time 120 --retry 2 \
      -H "@${header_file}" \
      -o "$dest_file" \
      "$api_url" || rc=$?
  else
    rc=$?
  fi
  rm -f -- "$header_file"
  _CLEANUP_HEADER_FILE=""
  return "$rc"
}

gcs_upload_json() {
  local gcs_uri="$1"
  local src_file="$2"
  local api_url=""
  local header_file=""
  api_url="$(
    python3 - "$gcs_uri" <<'PY'
import sys
import urllib.parse

uri = sys.argv[1]
if not uri.startswith("gs://"):
    raise SystemExit(1)
bucket, obj = uri[5:].split("/", 1)
print(
    f"https://storage.googleapis.com/upload/storage/v1/b/{urllib.parse.quote(bucket, safe='')}"
    f"/o?uploadType=media&name={urllib.parse.quote(obj, safe='')}"
)
PY
  )"
  header_file="$(mktemp)"
  _CLEANUP_HEADER_FILE="$header_file"
  chmod 0600 "$header_file"
  local rc=0
  if write_auth_header_file "$header_file"; then
    curl --fail --silent --show-error --max-time 120 --retry 2 \
      -X POST \
      -H "@${header_file}" \
      -H "Content-Type: application/json" \
      --data-binary "@${src_file}" \
      "$api_url" >/dev/null || rc=$?
  else
    rc=$?
  fi
  rm -f -- "$header_file"
  _CLEANUP_HEADER_FILE=""
  return "$rc"
}

upload_failure_receipt_best_effort() {
  local rc="$1"
  if [[ "${_BUILD_RECEIPT_WRITTEN:-0}" -ne 0 ]] || [[ -z "${_BUILD_RECEIPT_URI:-}" ]]; then
    return 0
  fi
  if [[ ! "$_BUILD_RECEIPT_URI" =~ ^gs://[a-z0-9._-]+/build_receipts/[A-Za-z0-9._/-]+\.json$ ]]; then
    return 0
  fi
  local failed_uri="${_BUILD_RECEIPT_URI%.json}.failed.json"
  local fail_file=""
  fail_file="$(mktemp)"
  chmod 0600 "$fail_file"
  python3 - "$fail_file" \
    "$rc" "$_CURRENT_STEP" "${_BUILD_COMMIT_SHA:-}" "${_BUILD_BUNDLE_URI:-}" "${_BUILD_BUNDLE_SHA256:-}" "${_STEP_LOG:-}" "${_PRIOR_FAIL_LOG:-}" <<'PY'
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

out_path, rc_str, failed_step, commit_sha, bundle_uri, bundle_sha256, step_log_path, prior_log_path = sys.argv[1:9]

_REDACT_PATTERNS = [
    (re.compile(r"(?i)(Authorization\s*:\s*Bearer)\s+\S+"), r"\1 [REDACTED]"),
    (re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{6,}"), "Bearer [REDACTED]"),
    (re.compile(r"\bya29\.[A-Za-z0-9._-]+"), "[REDACTED_GCP_TOKEN]"),
    (re.compile(r"(?i)(oauth2accesstoken)\s*:\s*\S+"), r"\1:[REDACTED]"),
    (re.compile(r'(?i)("access_token"\s*:\s*")[^"]*(")'), r"\1[REDACTED]\2"),
    (re.compile(r"(?i)\b(access_token|token|password|secret|fernet)\b\s*([=:])\s*\S+"), r"\1\2[REDACTED]"),
]


def redact_lines(lines: list[str]) -> list[str]:
    out: list[str] = []
    for line in lines:
        clean = line
        for pat, repl in _REDACT_PATTERNS:
            clean = pat.sub(repl, clean)
        out.append(clean)
    return out


prior_lines: list[str] = []
if prior_log_path and Path(prior_log_path).is_file():
    prior_lines = Path(prior_log_path).read_text(encoding="utf-8", errors="replace").splitlines()

curr_lines: list[str] = []
if step_log_path and Path(step_log_path).is_file():
    curr_lines = Path(step_log_path).read_text(encoding="utf-8", errors="replace").splitlines()

log_tail = ""
if prior_lines:
    prior_tail = "\n".join(redact_lines(prior_lines[-70:]))
    curr_tail = "\n".join(redact_lines(curr_lines[-75:]))
    primary_name = failed_step[:-7] if failed_step.endswith("_legacy") else "prior_step"
    prior_hdr = f"=== prior step tail ({primary_name} DOCKER_BUILDKIT=1) ==="
    curr_hdr = f"=== final step tail ({failed_step}) ==="
    max_half = 16000
    if len(prior_tail) > max_half:
        prior_tail = prior_tail[-max_half:]
    if len(curr_tail) > max_half:
        curr_tail = curr_tail[-max_half:]
    parts = [prior_hdr]
    if prior_tail:
        parts.append(prior_tail)
    parts.append(curr_hdr)
    if curr_tail:
        parts.append(curr_tail)
    log_tail = "\n".join(parts)[:32768]
elif curr_lines:
    joined = "\n".join(redact_lines(curr_lines[-150:]))
    if len(joined) > 32768:
        joined = joined[-32768:]
    log_tail = joined

payload = {
    "status": "BUILD_FAILED",
    "vm_mode": "build",
    "rc": int(rc_str),
    "failed_step": failed_step,
    "commit_sha": commit_sha,
    "bundle_gcs_uri": bundle_uri,
    "bundle_sha256": bundle_sha256,
    "log_tail": log_tail,
    "failed_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
}
Path(out_path).write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
PY
  gcs_upload_json "$failed_uri" "$fail_file" || true
  rm -f -- "$fail_file"
}

cleanup_and_shutdown() {
  local rc=$?
  set +e
  if [[ -n "${_CLEANUP_HEADER_FILE:-}" ]]; then
    rm -f -- "${_CLEANUP_HEADER_FILE}"
    _CLEANUP_HEADER_FILE=""
  fi
  if [[ "$rc" -ne 0 ]]; then
    echo "BUILD_FAILED step=${_CURRENT_STEP} rc=${rc}"
    upload_failure_receipt_best_effort "$rc"
  fi
  if [[ -n "${_CLEANUP_HEADER_FILE:-}" ]]; then
    rm -f -- "${_CLEANUP_HEADER_FILE}"
    _CLEANUP_HEADER_FILE=""
  fi
  if [[ -n "${_STEP_LOG:-}" ]]; then
    rm -f -- "${_STEP_LOG}"
    _STEP_LOG=""
  fi
  clear_prior_fail_log
  docker logout "https://${_CLEANUP_REGISTRY}" >/dev/null 2>&1 || true
  if [[ -n "${_CLEANUP_AUTH_DIR:-}" ]]; then
    rm -rf -- "${_CLEANUP_AUTH_DIR}"
  fi
  if [[ -n "${_CLEANUP_WORK_DIR:-}" ]]; then
    rm -rf -- "${_CLEANUP_WORK_DIR}"
  fi
  unset DOCKER_CONFIG TOKEN TOKEN_JSON || true
  echo "M5 Stage (c1) build VM exiting with rc=${rc}; powering off now."
  shutdown -h now || true
}

docker_registry_login() {
  local registry="$1"
  local auth_dir="$2"
  install -d -m 0700 "$auth_dir"
  export DOCKER_CONFIG="$auth_dir"
  _CLEANUP_AUTH_DIR="$auth_dir"
  local token=""
  token="$(fetch_access_token)"
  printf '%s' "$token" | timeout 60 docker login \
    --username oauth2accesstoken \
    --password-stdin \
    "https://${registry}" >/dev/null
  unset token
}

configure_docker_registry_mirrors() {
  local daemon_json="${1:-/etc/docker/daemon.json}"
  install -d -m 0755 "$(dirname "$daemon_json")"
  python3 - "$daemon_json" <<'PY'
import json
import os
import sys
import tempfile
from pathlib import Path

target = Path(sys.argv[1])
mirror_url = "https://mirror.gcr.io"

data = {}
if target.exists():
    raw = target.read_text(encoding="utf-8").strip()
    if raw:
        loaded = json.loads(raw)
        if not isinstance(loaded, dict):
            raise SystemExit(f"{target} must contain a JSON object")
        data = loaded

mirrors = data.get("registry-mirrors")
if mirrors is None:
    mirrors_list: list[str] = []
elif isinstance(mirrors, list):
    mirrors_list = list(mirrors)
else:
    raise SystemExit(f"{target} registry-mirrors must be a JSON array")

if mirror_url not in mirrors_list:
    mirrors_list.insert(0, mirror_url)
data["registry-mirrors"] = mirrors_list

rendered = json.dumps(data, indent=2, sort_keys=True) + "\n"
if not (target.exists() and target.read_text(encoding="utf-8") == rendered):
    fd, tmp_name = tempfile.mkstemp(prefix=".daemon.json.", dir=str(target.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(rendered)
        os.chmod(tmp_name, 0o644)
        os.replace(tmp_name, target)
    except BaseException:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
PY
}

print_docker_info() {
  timeout 30 docker version
  timeout 30 docker buildx version
  timeout 30 docker compose version
  timeout 30 docker info
}

extract_pinned_from_digest() {
  local dockerfile_path="$1"
  python3 - "$dockerfile_path" <<'PY'
import re
import sys
from pathlib import Path

for raw_line in Path(sys.argv[1]).read_text(encoding="utf-8").splitlines():
    line = raw_line.strip()
    if line.upper().startswith("FROM "):
        ref = line.split()[1]
        if not re.search(r"@sha256:[0-9a-f]{64}$", ref):
            raise SystemExit(f"unpinned FROM in {sys.argv[1]}: {ref}")
        print(ref)
        raise SystemExit(0)
raise SystemExit(f"missing FROM in {sys.argv[1]}")
PY
}

docker_pull_with_retry() {
  local base_image="$1"
  local per_attempt_timeout="$2"
  local max_attempts="${3:-3}"
  local attempt=1
  local last_rc=1
  while [[ "$attempt" -le "$max_attempts" ]]; do
    echo "dataforge-m5-c1-build: pulling ${base_image} (attempt ${attempt}/${max_attempts})"
    local rc=0
    timeout "$per_attempt_timeout" docker pull "$base_image" || rc=$?
    if [[ "$rc" -eq 0 ]]; then
      return 0
    fi
    last_rc="$rc"
    echo "dataforge-m5-c1-build: pull attempt ${attempt}/${max_attempts} failed (rc=${rc})"
    if [[ "$attempt" -lt "$max_attempts" ]]; then
      sleep 10
    fi
    attempt=$((attempt + 1))
  done
  return "$last_rc"
}

docker_build_with_fallback() {
  local step_name="$1"
  local total_budget_secs="$2"
  local dockerfile_path="$3"
  local image_tag="$4"
  local repo_dir="$5"
  local commit_sha="$6"

  clear_prior_fail_log
  local start_epoch=""
  start_epoch="$(date +%s)"

  local buildkit_rc=0
  run_step_logged "$step_name" env DOCKER_BUILDKIT=1 timeout "${total_budget_secs}s" docker build \
    --label "org.opencontainers.image.revision=${commit_sha}" \
    --file "$dockerfile_path" \
    --tag "$image_tag" \
    "$repo_dir" || buildkit_rc=$?
  if [[ "$buildkit_rc" -eq 0 ]]; then
    return 0
  fi

  local now_epoch=""
  now_epoch="$(date +%s)"
  local elapsed=$(( now_epoch - start_epoch ))
  if [[ "$elapsed" -lt 0 ]]; then
    elapsed=0
  fi
  local remaining=$(( total_budget_secs - elapsed ))
  echo "${LOG_TAG}: ${step_name} failed with DOCKER_BUILDKIT=1 (rc=${buildkit_rc}, elapsed=${elapsed}s, remaining_budget=${remaining}s)"

  if [[ "$remaining" -le 0 ]]; then
    echo "${LOG_TAG}: no remaining time budget for legacy DOCKER_BUILDKIT=0 retry."
    return "$buildkit_rc"
  fi

  if [[ -n "${_STEP_LOG:-}" ]] && [[ -s "$_STEP_LOG" ]]; then
    _PRIOR_FAIL_LOG="$(mktemp)"
    chmod 0600 "$_PRIOR_FAIL_LOG"
    cp "$_STEP_LOG" "$_PRIOR_FAIL_LOG"
  fi

  local legacy_step="${step_name}_legacy"
  local legacy_rc=0
  echo "${LOG_TAG}: retrying ${step_name} once with DOCKER_BUILDKIT=0 (step=${legacy_step}, timeout=${remaining}s)"
  run_step_logged "$legacy_step" env DOCKER_BUILDKIT=0 timeout "${remaining}s" docker build \
    --label "org.opencontainers.image.revision=${commit_sha}" \
    --file "$dockerfile_path" \
    --tag "$image_tag" \
    "$repo_dir" || legacy_rc=$?

  if [[ "$legacy_rc" -eq 0 ]]; then
    clear_prior_fail_log
    return 0
  fi
  return "$legacy_rc"
}

is_pkg_installed() {
  local pkg="$1"
  local status=""
  status="$(dpkg-query -W -f='${Status}\n' "$pkg" 2>/dev/null)" || return 1
  [[ "$status" == "install ok installed" ]]
}

is_pkg_version_installed() {
  local pkg="$1"
  local expected_ver="$2"
  local actual=""
  actual="$(dpkg-query -W -f='${Status}\t${Version}\n' "$pkg" 2>/dev/null)" || return 1
  [[ "$actual" == "install ok installed"$'\t'"${expected_ver}" ]]
}

verify_and_install_docker_apt_key() {
  local key_url="$1"
  local expected_fpr="$2"
  local keyring_path="$3"

  install -d -m 0755 "$(dirname "$keyring_path")"
  local work_tmp=""
  work_tmp="$(mktemp -d)"
  chmod 0700 "$work_tmp" || true
  local raw_key="${work_tmp}/docker.asc"
  local gpg_home="${work_tmp}/gnupg"
  mkdir -p "$gpg_home"
  chmod 0700 "$gpg_home" || true

  local rc=0
  timeout 60 curl --fail --silent --show-error --max-time 60 --retry 2 \
    -o "$raw_key" "$key_url" || rc=$?
  if [[ "$rc" -ne 0 ]]; then
    rm -rf -- "$work_tmp"
    echo "Build rejected: failed to fetch Docker APT GPG key from ${key_url} (rc=${rc})." >&2
    return "$rc"
  fi

  local colons=""
  colons="$(GNUPGHOME="$gpg_home" timeout 30 gpg --batch --show-keys --with-colons "$raw_key")" || rc=$?
  if [[ "$rc" -ne 0 ]]; then
    rm -rf -- "$work_tmp"
    echo "Build rejected: failed to inspect Docker APT GPG key (rc=${rc})." >&2
    return "$rc"
  fi

  python3 -c '
import sys

expected = sys.argv[1].upper()
primary_fprs: list[str] = []
cur_record = None
for line in sys.stdin.read().splitlines():
    parts = line.split(":")
    rtype = parts[0]
    if rtype in ("pub", "sub"):
        cur_record = rtype
    elif rtype == "fpr" and cur_record == "pub" and len(parts) > 9:
        primary_fprs.append(parts[9].upper())
        cur_record = None

if primary_fprs != [expected]:
    raise SystemExit(
        f"Build rejected: Docker APT key primary fingerprints {primary_fprs!r} != [{expected}]"
    )
' "$expected_fpr" <<<"$colons" || rc=$?
  if [[ "$rc" -ne 0 ]]; then
    rm -rf -- "$work_tmp"
    return "$rc"
  fi

  local tmp_keyring="${keyring_path}.tmp.$$"
  GNUPGHOME="$gpg_home" timeout 30 gpg --batch --yes --dearmor -o "$tmp_keyring" "$raw_key" || rc=$?
  if [[ "$rc" -ne 0 ]]; then
    rm -f -- "$tmp_keyring"
    rm -rf -- "$work_tmp"
    echo "Build rejected: failed to dearmor Docker APT GPG key (rc=${rc})." >&2
    return "$rc"
  fi

  chmod 0644 "$tmp_keyring"
  mv -f -- "$tmp_keyring" "$keyring_path"
  rm -rf -- "$work_tmp"
}

write_docker_apt_source_list() {
  local keyring_path="$1"
  local list_path="$2"
  local deb_arch=""
  deb_arch="$(dpkg --print-architecture)"
  install -d -m 0755 "$(dirname "$list_path")"
  printf 'deb [arch=%s signed-by=%s] %s %s %s\n' \
    "$deb_arch" "$keyring_path" "$DOCKER_APT_REPO_URL" "$DOCKER_APT_SUITE" "$DOCKER_APT_COMPONENT" \
    > "$list_path"
  chmod 0644 "$list_path"
}

ensure_build_packages() {
  local legacy_docker_pkg="docker"
  legacy_docker_pkg+=".io"
  if command -v docker >/dev/null 2>&1 \
    && command -v git >/dev/null 2>&1 \
    && command -v mkfs.ext4 >/dev/null 2>&1 \
    && command -v blkid >/dev/null 2>&1 \
    && command -v wipefs >/dev/null 2>&1 \
    && command -v curl >/dev/null 2>&1 \
    && command -v python3 >/dev/null 2>&1 \
    && command -v sha256sum >/dev/null 2>&1 \
    && command -v gpg >/dev/null 2>&1 \
    && ! is_pkg_installed "$legacy_docker_pkg" \
    && ! is_pkg_installed "containerd" \
    && ! is_pkg_installed "runc" \
    && is_pkg_version_installed "docker-ce" "$DOCKER_CE_VERSION" \
    && is_pkg_version_installed "docker-ce-cli" "$DOCKER_CE_CLI_VERSION" \
    && is_pkg_version_installed "containerd.io" "$CONTAINERD_IO_VERSION" \
    && is_pkg_version_installed "docker-buildx-plugin" "$DOCKER_BUILDX_PLUGIN_VERSION" \
    && is_pkg_version_installed "docker-compose-plugin" "$DOCKER_COMPOSE_PLUGIN_VERSION"; then
    return 0
  fi
  export DEBIAN_FRONTEND=noninteractive

  if ! (command -v git >/dev/null 2>&1 \
    && command -v mkfs.ext4 >/dev/null 2>&1 \
    && command -v blkid >/dev/null 2>&1 \
    && command -v wipefs >/dev/null 2>&1 \
    && command -v curl >/dev/null 2>&1 \
    && command -v python3 >/dev/null 2>&1 \
    && command -v sha256sum >/dev/null 2>&1 \
    && command -v gpg >/dev/null 2>&1); then
    timeout 5m apt-get update
    timeout 5m apt-get install --yes --no-install-recommends \
      git python3 curl ca-certificates gnupg e2fsprogs util-linux
  fi

  local legacy_pkgs=()
  local legacy_pkg=""
  for legacy_pkg in "$legacy_docker_pkg" containerd runc; do
    if is_pkg_installed "$legacy_pkg"; then
      legacy_pkgs+=("$legacy_pkg")
    fi
  done
  if [[ "${#legacy_pkgs[@]}" -gt 0 ]]; then
    echo "${LOG_TAG}: removing legacy Debian container packages: ${legacy_pkgs[*]}"
    if command -v systemctl >/dev/null 2>&1; then
      timeout 60 systemctl stop docker.service docker.socket containerd.service >/dev/null 2>&1 || true
    fi
    timeout 5m apt-get remove --yes "${legacy_pkgs[@]}"
  fi

  verify_and_install_docker_apt_key \
    "$DOCKER_APT_KEY_URL" "$DOCKER_APT_KEY_FINGERPRINT" "$DOCKER_APT_KEYRING"
  write_docker_apt_source_list "$DOCKER_APT_KEYRING" "$DOCKER_APT_LIST"

  timeout 5m apt-get update
  timeout 10m apt-get install --yes --no-install-recommends \
    "docker-ce=${DOCKER_CE_VERSION}" \
    "docker-ce-cli=${DOCKER_CE_CLI_VERSION}" \
    "containerd.io=${CONTAINERD_IO_VERSION}" \
    "docker-buildx-plugin=${DOCKER_BUILDX_PLUGIN_VERSION}" \
    "docker-compose-plugin=${DOCKER_COMPOSE_PLUGIN_VERSION}"
}

ensure_data_disk_ready() {
  local data_device="$1"
  local data_mount="$2"
  local fstab_file="${3:-/etc/fstab}"

  local blkid_rc=0
  blkid -p "$data_device" >/dev/null 2>&1 || blkid_rc=$?
  if [[ $blkid_rc -eq 0 ]]; then
    :
  elif [[ $blkid_rc -eq 2 ]]; then
    local wipefs_rc=0
    local wipefs_out=""
    wipefs_out="$(wipefs -n "$data_device" 2>&1)" || wipefs_rc=$?
    if [[ $wipefs_rc -ne 0 ]]; then
      echo "Build rejected: wipefs probe failed for ${data_device} (rc=${wipefs_rc})."
      return 1
    fi
    if [[ -n "${wipefs_out//[[:space:]]/}" ]]; then
      echo "Build rejected: wipefs detected existing signatures on ${data_device} despite blkid rc=2."
      return 1
    fi
    mkfs.ext4 -m 1 -L dataforge-soak-data "$data_device"
  else
    echo "Build rejected: blkid -p failed for ${data_device} (rc=${blkid_rc})."
    return 1
  fi

  install -d -m 0755 "$data_mount"
  if ! mountpoint -q "$data_mount"; then
    if ! mount -o discard,defaults "$data_device" "$data_mount"; then
      echo "Build rejected: failed to mount ${data_device} on ${data_mount}."
      return 1
    fi
  fi
  if ! mountpoint -q "$data_mount"; then
    echo "Build rejected: ${data_mount} is not an active mountpoint."
    return 1
  fi
  if ! grep -Fq "$data_mount" "$fstab_file"; then
    echo "${data_device} ${data_mount} ext4 discard,defaults,nofail 0 2" >> "$fstab_file"
  fi

  local pgdata_dir="${data_mount}/pgdata"
  if [[ -d "$pgdata_dir" ]] && [[ -n "$(ls -A "$pgdata_dir" 2>/dev/null)" ]] && [[ ! -f "${pgdata_dir}/PG_VERSION" ]]; then
    echo "Build rejected: ${pgdata_dir} is non-empty without PG_VERSION."
    return 1
  fi

  install -d -m 0700 -o 70 -g 70 "$pgdata_dir"
  install -d -m 0775 -o 50000 -g 0 "${data_mount}/airflow_logs"
}

verify_sha256() {
  local target_file="$1"
  local expected="$2"
  local actual=""
  actual="$(sha256sum "$target_file" | awk '{print $1}')"
  if [[ "$actual" != "$expected" ]]; then
    echo "Build rejected: SHA-256 mismatch for ${target_file} (expected=${expected}, actual=${actual})."
    return 1
  fi
}

unpack_verified_bundle() {
  local bundle_file="$1"
  local repo_dir="$2"
  local commit_sha="$3"
  # git refuses `bundle verify` outside a repository (the startup-script cwd is not one), so
  # initialize the target repo first and verify the bundle from inside it.
  git init --quiet "$repo_dir"
  timeout 5m git -C "$repo_dir" bundle verify "$bundle_file" >/dev/null
  timeout 5m git -C "$repo_dir" fetch --quiet "$bundle_file" '+refs/*:refs/bundle/*'
  git -C "$repo_dir" cat-file -e "${commit_sha}^{commit}"
  git -C "$repo_dir" -c advice.detachedHead=false checkout --detach --quiet "$commit_sha"
  local checked_commit=""
  checked_commit="$(git -C "$repo_dir" rev-parse HEAD)"
  if [[ "$checked_commit" != "$commit_sha" ]]; then
    echo "Build rejected: checked out HEAD (${checked_commit}) != expected (${commit_sha})."
    return 1
  fi
}

resolve_repo_digest() {
  local tagged_image="$1"
  local expected_prefix="$2"
  local digests_json=""
  digests_json="$(docker inspect --format '{{json .RepoDigests}}' "$tagged_image")"
  python3 - "$digests_json" "$expected_prefix" <<'PY'
import json
import re
import sys

digests = json.loads(sys.argv[1])
prefix = sys.argv[2]
pattern = re.compile(rf"^{re.escape(prefix)}@sha256:[0-9a-f]{{64}}$")
for ref in digests or []:
    if isinstance(ref, str) and pattern.fullmatch(ref):
        print(ref)
        raise SystemExit(0)
raise SystemExit(f"missing matching digest for {prefix} in RepoDigests={digests!r}")
PY
}

run_validate_secrets() {
  local repo_dir="$1"
  local log_file="$2"
  begin_step "validate_secrets"
  : > "$log_file"
  chmod 0600 "$log_file"
  local rc=0
  timeout 120 python3 "${repo_dir}/deploy/airflow_vm/m5_soak/bootstrap_soak.py" validate-secrets >"$log_file" 2>&1 || rc=$?
  return "$rc"
}

run_build_self_test() {
  local repo_dir="$1"
  local airflow_image="$2"
  local self_test_dir="$3"
  local log_file="$4"
  local project_id="$5"
  local soak_token="$6"
  local sa_email="$7"
  local commit_sha="$8"
  local soak_start_date="${9:-2026-12-05}"
  local compose_dir="${repo_dir}/deploy/airflow_vm/m5_soak"
  local compose_file="${compose_dir}/compose.soak.yaml"
  local override_file="${self_test_dir}/compose.selftest.override.yaml"
  local bootstrap_script="${compose_dir}/bootstrap_soak.py"
  local project_name="dataforge-m5-selftest"

  begin_step "self_test"
  rm -rf -- "$self_test_dir"
  install -d -m 0755 "$self_test_dir"
  : > "$log_file"
  chmod 0600 "$log_file"

  python3 - "$override_file" <<'PY'
import sys
from pathlib import Path

override_path = Path(sys.argv[1])
override_lines = ["services:"]
for svc in (
    "postgres",
    "airflow-init",
    "airflow-api-server",
    "airflow-scheduler",
    "airflow-dag-processor",
    "airflow-triggerer",
):
    override_lines.extend([
        f"  {svc}:",
        "    logging: !override",
        "      driver: json-file",
    ])
    if svc == "airflow-scheduler":
        override_lines.extend([
            "    environment:",
            '      DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE: "1"',
        ])
override_path.write_text("\n".join(override_lines) + "\n", encoding="utf-8")
PY

  local rc=0
  timeout 1200 python3 "$bootstrap_script" selftest \
    --project-id "$project_id" \
    --run-token "$soak_token" \
    --email "$sa_email" \
    --image "$airflow_image" \
    --head-sha "$commit_sha" \
    --work-dir "$self_test_dir" \
    --compose-file "$compose_file" \
    --override-file "$override_file" \
    --soak-start-date "$soak_start_date" \
    --project-name "$project_name" \
    --dag-logical-date "${soak_start_date}T02:00:00+00:00" >"$log_file" 2>&1 || rc=$?

  (
    export AIRFLOW_IMAGE="$airflow_image"
    export DATAFORGE_GCP_PROJECT_ID="$project_id"
    export DATAFORGE_SOAK_TOKEN="$soak_token"
    export DATAFORGE_SECRET_DIR="${self_test_dir}/secrets"
    export DATAFORGE_PG_DATA_DIR="${self_test_dir}/pgdata"
    export DATAFORGE_AIRFLOW_LOGS_DIR="${self_test_dir}/airflow_logs"
    timeout 120 docker compose -p "$project_name" -f "$compose_file" -f "$override_file" --project-directory "$compose_dir" down --remove-orphans --volumes >/dev/null 2>&1 || true
  )

  rm -rf -- "$self_test_dir"
  return "$rc"
}

main() {
  # Tee to serial console when writable without swallowing fd 1/fd 2 so google_metadata_script_runner
  # always captures stdout/stderr straight into Cloud Logging.
  if [[ -w /dev/console ]]; then
    exec > >(tee /dev/console) 2>&1
  elif [[ -w /dev/ttyS0 ]]; then
    exec > >(tee /dev/ttyS0) 2>&1
  fi

  local data_mount="/mnt/disks/dataforge-soak-data"
  local data_device="/dev/disk/by-id/google-dataforge-soak-data"
  local registry="us-central1-docker.pkg.dev"
  local auth_dir="/run/dataforge-m5-c1-docker-auth"

  _CLEANUP_REGISTRY="$registry"
  trap cleanup_and_shutdown EXIT

  begin_step "read_metadata"
  local project_id sa_email soak_token vm_mode
  local bundle_uri bundle_sha256 commit_sha receipt_uri
  project_id="$(metadata project/project-id)"
  sa_email="$(metadata instance/service-accounts/default/email)"
  soak_token="$(metadata instance/attributes/dataforge-soak-token)"
  vm_mode="$(metadata instance/attributes/dataforge-vm-mode)"
  bundle_uri="$(metadata instance/attributes/dataforge-build-bundle-uri)"
  bundle_sha256="$(metadata instance/attributes/dataforge-build-bundle-sha256)"
  commit_sha="$(metadata instance/attributes/dataforge-build-commit)"
  receipt_uri="$(metadata instance/attributes/dataforge-build-receipt-uri)"

  _BUILD_COMMIT_SHA="$commit_sha"
  _BUILD_BUNDLE_URI="$bundle_uri"
  _BUILD_BUNDLE_SHA256="$bundle_sha256"

  if [[ ! "$project_id" =~ ^[a-z][a-z0-9-]{4,28}[a-z0-9]$ ]]; then
    echo "Build rejected: invalid GCP project metadata."
    exit 1
  fi
  if [[ ! "$soak_token" =~ ^[a-z0-9]{8}$ ]]; then
    echo "Build rejected: invalid dataforge-soak-token metadata."
    exit 1
  fi
  if [[ "$vm_mode" != "build" ]]; then
    echo "Build rejected: build_images.sh only runs when dataforge-vm-mode=build."
    exit 1
  fi
  if [[ "$sa_email" != "dataforge-m5-airflow-${soak_token}@${project_id}.iam.gserviceaccount.com" ]]; then
    echo "Build rejected: unexpected attached service account identity."
    exit 1
  fi
  local expected_bucket="gs://${project_id}-dataforge-m5-${soak_token}/"
  if [[ "$bundle_uri" != "${expected_bucket}"* ]] || [[ ! "$bundle_uri" =~ \.bundle$ ]]; then
    echo "Build rejected: bundle URI must stay inside ${expected_bucket}*.bundle."
    exit 1
  fi
  if [[ "$receipt_uri" != "${expected_bucket}build_receipts/"* ]] \
    || [[ ! "$receipt_uri" =~ ^gs://[a-z0-9._-]+/build_receipts/[A-Za-z0-9._/-]+\.json$ ]]; then
    echo "Build rejected: receipt URI must stay inside ${expected_bucket}build_receipts/*.json."
    exit 1
  fi
  # Record the receipt URI for the EXIT-trap failure receipt only after it has been validated.
  _BUILD_RECEIPT_URI="$receipt_uri"
  if [[ ! "$bundle_sha256" =~ ^[0-9a-f]{64}$ ]] || [[ ! "$commit_sha" =~ ^[0-9a-f]{40}$ ]]; then
    echo "Build rejected: invalid bundle sha256 or commit sha metadata."
    exit 1
  fi
  if [[ ! -b "$data_device" ]]; then
    echo "Build rejected: persistent data disk ${data_device} is not attached."
    exit 1
  fi

  run_step_logged "ensure_packages" ensure_build_packages
  run_step_logged "configure_docker" configure_docker_registry_mirrors /etc/docker/daemon.json
  timeout 3m systemctl enable docker
  timeout 3m systemctl restart docker
  export DOCKER_BUILDKIT=1
  run_step_logged "docker_info" print_docker_info

  run_step_logged "prepare_data_disk" ensure_data_disk_ready "$data_device" "$data_mount" /etc/fstab

  local work_dir="${data_mount}/c1_build_${commit_sha:0:12}"
  rm -rf -- "$work_dir"
  install -d -m 0700 "$work_dir"
  _CLEANUP_WORK_DIR="$work_dir"

  local bundle_file="${work_dir}/repo.bundle"
  local repo_dir="${work_dir}/repo"
  run_step_logged "fetch_and_verify_bundle" gcs_download "$bundle_uri" "$bundle_file"
  run_step_logged "fetch_and_verify_bundle" verify_sha256 "$bundle_file" "$bundle_sha256"
  run_step_logged "fetch_and_verify_bundle" unpack_verified_bundle "$bundle_file" "$repo_dir" "$commit_sha"

  local repo_prefix="${registry}/${project_id}/dataforge-m5-${soak_token}"
  local short_sha="${commit_sha:0:12}"
  local airflow_tag="${repo_prefix}/airflow:build-${short_sha}"
  local weather_tag="${repo_prefix}/weather:build-${short_sha}"

  local airflow_base_image=""
  airflow_base_image="$(extract_pinned_from_digest "${repo_dir}/deploy/airflow_vm/m5_soak/Dockerfile.soak")"
  local airflow_pull_rc=0
  run_step_logged "docker_pull_airflow_base" docker_pull_with_retry "$airflow_base_image" 7m 3 || airflow_pull_rc=$?
  if [[ "$airflow_pull_rc" -ne 0 ]]; then
    echo "${LOG_TAG}: best-effort pre-pull docker_pull_airflow_base failed (rc=${airflow_pull_rc}); continuing so BuildKit build decides."
  fi

  echo "dataforge-m5-c1-build: building Airflow soak image commit=${commit_sha}"
  docker_build_with_fallback \
    "docker_build_airflow" \
    2700 \
    "${repo_dir}/deploy/airflow_vm/m5_soak/Dockerfile.soak" \
    "$airflow_tag" \
    "$repo_dir" \
    "$commit_sha"

  begin_step "docker_push_airflow"
  docker_registry_login "$registry" "$auth_dir"
  run_step_logged "docker_push_airflow" timeout 20m docker push "$airflow_tag"
  local airflow_digest_ref=""
  airflow_digest_ref="$(resolve_repo_digest "$airflow_tag" "${repo_prefix}/airflow")"

  local weather_base_image=""
  weather_base_image="$(extract_pinned_from_digest "${repo_dir}/cloud/jobs/m5_weather/Dockerfile")"
  local weather_pull_rc=0
  run_step_logged "docker_pull_weather_base" docker_pull_with_retry "$weather_base_image" 3m 3 || weather_pull_rc=$?
  if [[ "$weather_pull_rc" -ne 0 ]]; then
    echo "${LOG_TAG}: best-effort pre-pull docker_pull_weather_base failed (rc=${weather_pull_rc}); continuing so BuildKit build decides."
  fi

  echo "dataforge-m5-c1-build: building weather job image commit=${commit_sha}"
  docker_build_with_fallback \
    "docker_build_weather" \
    600 \
    "${repo_dir}/cloud/jobs/m5_weather/Dockerfile" \
    "$weather_tag" \
    "$repo_dir" \
    "$commit_sha"

  begin_step "docker_push_weather"
  docker_registry_login "$registry" "$auth_dir"
  run_step_logged "docker_push_weather" timeout 10m docker push "$weather_tag"
  local weather_digest_ref=""
  weather_digest_ref="$(resolve_repo_digest "$weather_tag" "${repo_prefix}/weather")"

  # Option B+ read-only runtime secret format validation (in memory only, reports OK/FAIL per secret ID)
  local validate_secrets_log="${work_dir}/validate_secrets.log"
  local validate_secrets_rc=0
  run_validate_secrets "$repo_dir" "$validate_secrets_log" || validate_secrets_rc=$?

  # Option B+ real bootstrap self-test with throwaway secrets (no Secret Manager reads, no BQ/GCS/Cloud Run/Logging writes)
  local soak_start_date=""
  soak_start_date="$(metadata instance/attributes/dataforge-soak-start-date 2>/dev/null || printf '2026-12-05')"
  local self_test_dir="${work_dir}/self_test"
  local self_test_log="${work_dir}/self_test.log"
  local self_test_rc=0
  run_build_self_test \
    "$repo_dir" "$airflow_digest_ref" "$self_test_dir" "$self_test_log" \
    "$project_id" "$soak_token" "$sa_email" "$commit_sha" "$soak_start_date" || self_test_rc=$?

  begin_step "upload_receipt"
  local receipt_file="${work_dir}/build_receipt.json"
  python3 - "$receipt_file" \
    "$commit_sha" "$bundle_uri" "$bundle_sha256" "$airflow_digest_ref" "$weather_digest_ref" \
    "$self_test_rc" "$self_test_log" "$validate_secrets_rc" "$validate_secrets_log" <<'PY'
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

out_path, commit_sha, bundle_uri, bundle_sha256, airflow_ref, weather_ref, st_rc_str, st_log_path, vs_rc_str, vs_log_path = sys.argv[1:11]
st_rc = int(st_rc_str)
vs_rc = int(vs_rc_str)

_REDACT_PATTERNS = [
    (re.compile(r"(?i)(Authorization\s*:\s*Bearer)\s+\S+"), r"\1 [REDACTED]"),
    (re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{6,}"), "Bearer [REDACTED]"),
    (re.compile(r"\bya29\.[A-Za-z0-9._-]+"), "[REDACTED_GCP_TOKEN]"),
    (re.compile(r"(?i)(oauth2accesstoken)\s*:\s*\S+"), r"\1:[REDACTED]"),
    (re.compile(r'(?i)("access_token"\s*:\s*")[^"]*(")'), r"\1[REDACTED]\2"),
    (re.compile(r"(?i)\b(access_token|token|password|secret|fernet)\b\s*([=:])\s*\S+"), r"\1\2[REDACTED]"),
]

secret_statuses: dict[str, str] = {}
if vs_log_path and Path(vs_log_path).is_file():
    for line in Path(vs_log_path).read_text(encoding="utf-8", errors="replace").splitlines():
        match = re.fullmatch(r"SECRET_VALIDATION secret_id=([a-z0-9-]+) status=(OK|FAIL)", line.strip())
        if match:
            secret_statuses[match.group(1)] = match.group(2)

log_lines: list[str] = []
if st_log_path and Path(st_log_path).is_file():
    for line in Path(st_log_path).read_text(encoding="utf-8", errors="replace").splitlines()[-120:]:
        clean = line
        for pat, repl in _REDACT_PATTERNS:
            clean = pat.sub(repl, clean)
        log_lines.append(clean)
tail = "\n".join(log_lines)[-16384:]

overall_ok = (st_rc == 0) and (vs_rc == 0)
payload = {
    "status": "BUILD_SUCCEEDED" if overall_ok else "SELF_TEST_FAILED",
    "vm_mode": "build",
    "commit_sha": commit_sha,
    "bundle_gcs_uri": bundle_uri,
    "bundle_sha256": bundle_sha256,
    "airflow_image": airflow_ref,
    "weather_image": weather_ref,
    "airflow_digest": airflow_ref.split("@", 1)[1],
    "weather_digest": weather_ref.split("@", 1)[1],
    "secrets_validation": "SECRETS_FORMAT_OK" if vs_rc == 0 else "SECRETS_FORMAT_FAIL",
    "secrets_validation_rc": vs_rc,
    "secret_statuses": secret_statuses,
    "self_test": "PASS" if st_rc == 0 else "FAIL",
    "self_test_rc": st_rc,
    "self_test_log_tail": tail,
    "built_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
}
Path(out_path).write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
PY

  gcs_upload_json "$receipt_uri" "$receipt_file"
  _BUILD_RECEIPT_WRITTEN=1
  if [[ "$validate_secrets_rc" -ne 0 ]]; then
    _CURRENT_STEP="validate_secrets"
    echo "SECRETS_FORMAT_FAILED rc=${validate_secrets_rc} airflow_image=${airflow_digest_ref} weather_image=${weather_digest_ref} receipt_uri=${receipt_uri}"
    return 1
  fi
  if [[ "$self_test_rc" -ne 0 ]]; then
    _CURRENT_STEP="self_test"
    python3 -c 'import json, sys; tail = json.loads(open(sys.argv[1], encoding="utf-8").read()).get("self_test_log_tail", ""); print("SELF_TEST_LOG_TAIL_BEGIN\n" + tail + "\nSELF_TEST_LOG_TAIL_END") if tail else None' "$receipt_file" || true
    echo "SELF_TEST_FAILED rc=${self_test_rc} airflow_image=${airflow_digest_ref} weather_image=${weather_digest_ref} receipt_uri=${receipt_uri}"
    return 1
  fi
  _CURRENT_STEP="complete"
  echo "BUILD_SUCCEEDED commit=${commit_sha} airflow_image=${airflow_digest_ref} weather_image=${weather_digest_ref} secrets_validation=SECRETS_FORMAT_OK self_test=PASS receipt_uri=${receipt_uri}"
}

if [[ "${DATAFORGE_SOAK_SOURCE_ONLY:-0}" != "1" ]]; then
  main "$@"
fi
