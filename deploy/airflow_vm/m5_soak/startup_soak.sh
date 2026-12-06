#!/usr/bin/env bash
set -Eeuo pipefail

LOG_TAG="dataforge-m5-soak-startup"
_CLEANUP_BUNDLE_CONTAINER=""
_CLEANUP_AUTH_DIR=""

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

metadata() {
  curl --fail --silent --show-error --max-time 10 --retry 2 \
    -H 'Metadata-Flavor: Google' \
    "http://metadata.google.internal/computeMetadata/v1/$1"
}

cleanup_bundle_container() {
  if [[ -n "${_CLEANUP_BUNDLE_CONTAINER:-}" ]]; then
    docker rm -f "${_CLEANUP_BUNDLE_CONTAINER}" >/dev/null 2>&1 || true
  fi
}

cleanup_registry_auth() {
  if [[ -n "${_CLEANUP_AUTH_DIR:-}" ]]; then
    rm -rf -- "${_CLEANUP_AUTH_DIR}"
  fi
  unset DOCKER_CONFIG TOKEN TOKEN_JSON || true
}

cleanup_runtime_bootstrap() {
  cleanup_bundle_container
  cleanup_registry_auth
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
    echo "Startup rejected: failed to fetch Docker APT GPG key from ${key_url} (rc=${rc})." >&2
    return "$rc"
  fi

  local colons=""
  colons="$(GNUPGHOME="$gpg_home" timeout 30 gpg --batch --show-keys --with-colons "$raw_key")" || rc=$?
  if [[ "$rc" -ne 0 ]]; then
    rm -rf -- "$work_tmp"
    echo "Startup rejected: failed to inspect Docker APT GPG key (rc=${rc})." >&2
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
        f"Startup rejected: Docker APT key primary fingerprints {primary_fprs!r} != [{expected}]"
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
    echo "Startup rejected: failed to dearmor Docker APT GPG key (rc=${rc})." >&2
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

ensure_runtime_packages() {
  local legacy_docker_pkg="docker"
  legacy_docker_pkg+=".io"
  if command -v docker >/dev/null 2>&1 \
    && docker compose version >/dev/null 2>&1 \
    && docker buildx version >/dev/null 2>&1 \
    && command -v mkfs.ext4 >/dev/null 2>&1 \
    && command -v blkid >/dev/null 2>&1 \
    && command -v wipefs >/dev/null 2>&1 \
    && command -v curl >/dev/null 2>&1 \
    && command -v python3 >/dev/null 2>&1 \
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

  if ! (command -v mkfs.ext4 >/dev/null 2>&1 \
    && command -v blkid >/dev/null 2>&1 \
    && command -v wipefs >/dev/null 2>&1 \
    && command -v curl >/dev/null 2>&1 \
    && command -v python3 >/dev/null 2>&1 \
    && command -v gpg >/dev/null 2>&1); then
    timeout 5m apt-get update
    timeout 5m apt-get install --yes --no-install-recommends \
      python3 curl ca-certificates gnupg e2fsprogs util-linux
  fi

  local legacy_pkgs=()
  local legacy_pkg=""
  for legacy_pkg in "$legacy_docker_pkg" containerd runc; do
    if is_pkg_installed "$legacy_pkg"; then
      legacy_pkgs+=("$legacy_pkg")
    fi
  done
  if [[ "${#legacy_pkgs[@]}" -gt 0 ]]; then
    echo "${LOG_TAG}: removing legacy conflicting Debian packages: ${legacy_pkgs[*]}"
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
      echo "Startup rejected: wipefs probe failed for ${data_device} (rc=${wipefs_rc})."
      return 1
    fi
    if [[ -n "${wipefs_out//[[:space:]]/}" ]]; then
      echo "Startup rejected: wipefs detected existing signatures on ${data_device} despite blkid rc=2."
      return 1
    fi
    mkfs.ext4 -m 1 -L dataforge-soak-data "$data_device"
  else
    echo "Startup rejected: blkid -p failed for ${data_device} (rc=${blkid_rc})."
    return 1
  fi

  install -d -m 0755 "$data_mount"
  if ! mountpoint -q "$data_mount"; then
    if ! mount -o discard,defaults "$data_device" "$data_mount"; then
      echo "Startup rejected: failed to mount ${data_device} on ${data_mount}."
      return 1
    fi
  fi
  if ! mountpoint -q "$data_mount"; then
    echo "Startup rejected: ${data_mount} is not an active mountpoint."
    return 1
  fi
  if ! grep -Fq "$data_mount" "$fstab_file"; then
    echo "${data_device} ${data_mount} ext4 discard,defaults,nofail 0 2" >> "$fstab_file"
  fi

  local pgdata_dir="${data_mount}/pgdata"
  if [[ -d "$pgdata_dir" ]] && [[ -n "$(ls -A "$pgdata_dir" 2>/dev/null)" ]] && [[ ! -f "${pgdata_dir}/PG_VERSION" ]]; then
    echo "Startup rejected: ${pgdata_dir} is non-empty without PG_VERSION."
    return 1
  fi

  install -d -m 0700 -o 70 -g 70 "$pgdata_dir"
  install -d -m 0775 -o 50000 -g 0 "${data_mount}/airflow_logs"
}

extract_runtime_bundle() {
  local image="$1"
  local install_dir="$2"
  local bundle_container="$3"
  local service_target="${4:-/etc/systemd/system/dataforge-airflow-soak.service}"

  install -d -m 0755 "$install_dir"
  _CLEANUP_BUNDLE_CONTAINER="$bundle_container"
  cleanup_bundle_container

  docker create --name "$bundle_container" --entrypoint /bin/true "$image" >/dev/null
  docker cp "$bundle_container:/opt/dataforge/airflow_vm/m5_soak/compose.soak.yaml" "$install_dir/compose.soak.yaml"
  docker cp "$bundle_container:/opt/dataforge/airflow_vm/m5_soak/bootstrap_soak.py" "$install_dir/bootstrap_soak.py"
  docker cp "$bundle_container:/opt/dataforge/airflow_vm/m5_soak/secret_command_soak.py" "$install_dir/secret_command_soak.py"
  docker cp "$bundle_container:/opt/dataforge/airflow_vm/m5_soak/init_pg_dbs.py" "$install_dir/init_pg_dbs.py"
  docker cp "$bundle_container:/opt/dataforge/airflow_vm/fab_admin_bootstrap.py" "$install_dir/fab_admin_bootstrap.py"
  docker cp "$bundle_container:/opt/dataforge/airflow_vm/m5_soak/dataforge-airflow-soak.service" "$service_target"
  cleanup_bundle_container
  _CLEANUP_BUNDLE_CONTAINER=""
}

main() {
  exec > >(logger -t "${LOG_TAG}") 2>&1
  trap cleanup_runtime_bootstrap EXIT

  local project_id sa_email soak_token vm_mode image
  project_id="$(metadata project/project-id)"
  sa_email="$(metadata instance/service-accounts/default/email)"
  soak_token="$(metadata instance/attributes/dataforge-soak-token)"
  vm_mode="$(metadata instance/attributes/dataforge-vm-mode)"
  image="$(metadata instance/attributes/dataforge-airflow-image)"
  local registry="us-central1-docker.pkg.dev"
  local auth_dir="/run/dataforge-m5-docker-auth"
  local bundle_container="dataforge-m5-runtime-bundle"
  local install_dir="/opt/dataforge/airflow_vm/m5_soak"
  local data_device="/dev/disk/by-id/google-dataforge-soak-data"
  local data_mount="/mnt/disks/dataforge-soak-data"

  if [[ ! "$project_id" =~ ^[a-z][a-z0-9-]{4,28}[a-z0-9]$ ]]; then
    echo "Startup rejected: invalid GCP project metadata."
    exit 1
  fi
  if [[ ! "$soak_token" =~ ^[a-z0-9]{8}$ ]]; then
    echo "Startup rejected: invalid dataforge-soak-token metadata."
    exit 1
  fi
  if [[ "$vm_mode" != "runtime" ]]; then
    echo "Startup rejected: startup_soak.sh requires dataforge-vm-mode=runtime."
    exit 1
  fi
  if [[ "$sa_email" != "dataforge-m5-airflow-${soak_token}@${project_id}.iam.gserviceaccount.com" ]]; then
    echo "Startup rejected: unexpected attached service account identity."
    exit 1
  fi
  if [[ ! "$image" =~ ^us-central1-docker\.pkg\.dev/${project_id}/dataforge-m5-${soak_token}/[a-z0-9-]+@sha256:[0-9a-f]{64}$ ]]; then
    echo "Startup rejected: Airflow image must be digest-pinned in dataforge-m5-${soak_token}."
    exit 1
  fi
  if [[ ! -b "$data_device" ]]; then
    echo "Startup rejected: persistent data disk ${data_device} is not attached."
    exit 1
  fi

  ensure_runtime_packages
  timeout 3m systemctl enable --now docker
  timeout 30 docker version
  timeout 30 docker compose version
  ensure_data_disk_ready "$data_device" "$data_mount" /etc/fstab

  install -d -m 0700 "$auth_dir"
  export DOCKER_CONFIG="$auth_dir"
  _CLEANUP_AUTH_DIR="$auth_dir"
  TOKEN_JSON="$(metadata instance/service-accounts/default/token)"
  TOKEN="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])' <<<"$TOKEN_JSON")"
  unset TOKEN_JSON
  printf '%s' "$TOKEN" | timeout 60 docker login \
    --username oauth2accesstoken \
    --password-stdin \
    "https://${registry}" >/dev/null
  unset TOKEN
  timeout 10m docker pull "$image"
  docker logout "https://${registry}" >/dev/null 2>&1 || true
  cleanup_registry_auth
  _CLEANUP_AUTH_DIR=""

  extract_runtime_bundle "$image" "$install_dir" "$bundle_container" /etc/systemd/system/dataforge-airflow-soak.service

  chmod 0755 "$install_dir/bootstrap_soak.py" "$install_dir/init_pg_dbs.py"
  chmod 0644 "$install_dir/compose.soak.yaml" "$install_dir/secret_command_soak.py" "$install_dir/fab_admin_bootstrap.py"
  chmod 0644 /etc/systemd/system/dataforge-airflow-soak.service

  timeout 60 systemctl daemon-reload
  timeout 3m systemctl enable --now dataforge-airflow-soak.service

  echo "M5 soak Airflow runtime bootstrap completed on persistent disk ${data_mount}; no secret payloads persisted."
}

if [[ "${DATAFORGE_SOAK_SOURCE_ONLY:-0}" != "1" ]]; then
  main "$@"
fi
