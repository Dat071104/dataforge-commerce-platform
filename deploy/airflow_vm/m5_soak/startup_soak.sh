#!/usr/bin/env bash
set -Eeuo pipefail

LOG_TAG=dataforge-m5-soak-startup
_CLEANUP_BUNDLE_CONTAINER=""
_CLEANUP_AUTH_DIR=""

metadata() {
  curl --fail --silent --show-error \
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

ensure_runtime_packages() {
  if command -v docker >/dev/null 2>&1 \
    && command -v docker-compose >/dev/null 2>&1 \
    && command -v mkfs.ext4 >/dev/null 2>&1 \
    && command -v blkid >/dev/null 2>&1 \
    && command -v wipefs >/dev/null 2>&1 \
    && command -v curl >/dev/null 2>&1 \
    && command -v python3 >/dev/null 2>&1; then
    return 0
  fi
  export DEBIAN_FRONTEND=noninteractive
  apt-get update
  apt-get install --yes --no-install-recommends docker.io docker-compose python3 curl ca-certificates e2fsprogs util-linux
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
  trap cleanup_bundle_container EXIT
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
  trap - EXIT
}

main() {
  exec > >(logger -t "${LOG_TAG}") 2>&1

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
  systemctl enable --now docker
  ensure_data_disk_ready "$data_device" "$data_mount" /etc/fstab

  install -d -m 0700 "$auth_dir"
  export DOCKER_CONFIG="$auth_dir"
  _CLEANUP_AUTH_DIR="$auth_dir"
  trap cleanup_registry_auth EXIT
  TOKEN_JSON="$(metadata instance/service-accounts/default/token)"
  TOKEN="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])' <<<"$TOKEN_JSON")"
  unset TOKEN_JSON
  printf '%s' "$TOKEN" | docker login \
    --username oauth2accesstoken \
    --password-stdin \
    "https://${registry}" >/dev/null
  unset TOKEN
  docker pull "$image"
  docker logout "https://${registry}" >/dev/null 2>&1 || true
  cleanup_registry_auth
  _CLEANUP_AUTH_DIR=""
  trap - EXIT

  extract_runtime_bundle "$image" "$install_dir" "$bundle_container" /etc/systemd/system/dataforge-airflow-soak.service

  chmod 0755 "$install_dir/bootstrap_soak.py" "$install_dir/init_pg_dbs.py"
  chmod 0644 "$install_dir/compose.soak.yaml" "$install_dir/secret_command_soak.py" "$install_dir/fab_admin_bootstrap.py"
  chmod 0644 /etc/systemd/system/dataforge-airflow-soak.service

  systemctl daemon-reload
  systemctl enable --now dataforge-airflow-soak.service

  echo "M5 soak Airflow runtime bootstrap completed on persistent disk ${data_mount}; no secret payloads persisted."
}

if [[ "${DATAFORGE_SOAK_SOURCE_ONLY:-0}" != "1" ]]; then
  main "$@"
fi
