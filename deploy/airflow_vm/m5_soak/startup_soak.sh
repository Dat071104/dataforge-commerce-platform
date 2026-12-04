#!/usr/bin/env bash
set -Eeuo pipefail

LOG_TAG=dataforge-m5-soak-startup
exec > >(logger -t "${LOG_TAG}") 2>&1

metadata() {
  curl --fail --silent --show-error \
    -H 'Metadata-Flavor: Google' \
    "http://metadata.google.internal/computeMetadata/v1/$1"
}

readonly PROJECT_ID="$(metadata project/project-id)"
readonly SA_EMAIL="$(metadata instance/service-accounts/default/email)"
readonly SOAK_TOKEN="$(metadata instance/attributes/dataforge-soak-token)"
readonly IMAGE="$(metadata instance/attributes/dataforge-airflow-image)"
readonly REGISTRY="us-central1-docker.pkg.dev"
readonly AUTH_DIR="/run/dataforge-m5-docker-auth"
readonly BUNDLE_CONTAINER="dataforge-m5-runtime-bundle"
readonly INSTALL_DIR="/opt/dataforge/airflow_vm/m5_soak"
readonly DATA_DEVICE="/dev/disk/by-id/google-dataforge-soak-data"
readonly DATA_MOUNT="/mnt/disks/dataforge-soak-data"

if [[ ! "$PROJECT_ID" =~ ^[a-z][a-z0-9-]{4,28}[a-z0-9]$ ]]; then
  echo "Startup rejected: invalid GCP project metadata."
  exit 1
fi
if [[ ! "$SOAK_TOKEN" =~ ^[a-z0-9]{8}$ ]]; then
  echo "Startup rejected: invalid dataforge-soak-token metadata."
  exit 1
fi
if [[ "$SA_EMAIL" != "dataforge-m5-airflow-${SOAK_TOKEN}@${PROJECT_ID}.iam.gserviceaccount.com" ]]; then
  echo "Startup rejected: unexpected attached service account identity."
  exit 1
fi
if [[ ! "$IMAGE" =~ ^us-central1-docker\.pkg\.dev/${PROJECT_ID}/dataforge-m5-${SOAK_TOKEN}/[a-z0-9-]+@sha256:[0-9a-f]{64}$ ]]; then
  echo "Startup rejected: Airflow image must be digest-pinned in dataforge-m5-${SOAK_TOKEN}."
  exit 1
fi

if [[ ! -b "$DATA_DEVICE" ]]; then
  echo "Startup rejected: persistent data disk ${DATA_DEVICE} is not attached."
  exit 1
fi

export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install --yes --no-install-recommends docker.io docker-compose python3 curl ca-certificates e2fsprogs util-linux
systemctl enable --now docker

if ! blkid "$DATA_DEVICE" >/dev/null 2>&1; then
  mkfs.ext4 -F -m 1 -L dataforge-soak-data "$DATA_DEVICE"
fi

install -d -m 0755 "$DATA_MOUNT"
if ! mountpoint -q "$DATA_MOUNT"; then
  mount -o discard,defaults "$DATA_DEVICE" "$DATA_MOUNT"
fi
if ! grep -Fq "$DATA_MOUNT" /etc/fstab; then
  echo "${DATA_DEVICE} ${DATA_MOUNT} ext4 discard,defaults,nofail 0 2" >> /etc/fstab
fi

install -d -m 0700 -o 70 -g 70 "${DATA_MOUNT}/pgdata"
install -d -m 0775 -o 50000 -g 0 "${DATA_MOUNT}/airflow_logs"

install -d -m 0700 "$AUTH_DIR"
export DOCKER_CONFIG="$AUTH_DIR"
cleanup_registry_auth() {
  rm -rf -- "$AUTH_DIR"
  unset DOCKER_CONFIG TOKEN TOKEN_JSON
}
trap cleanup_registry_auth EXIT
TOKEN_JSON="$(metadata instance/service-accounts/default/token)"
TOKEN="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])' <<<"$TOKEN_JSON")"
unset TOKEN_JSON
printf '%s' "$TOKEN" | docker login \
  --username oauth2accesstoken \
  --password-stdin \
  "https://${REGISTRY}" >/dev/null
unset TOKEN
docker pull "$IMAGE"
docker logout "https://${REGISTRY}" >/dev/null 2>&1 || true
cleanup_registry_auth
trap - EXIT

install -d -m 0755 "$INSTALL_DIR"
docker create --name "$BUNDLE_CONTAINER" --entrypoint /bin/true "$IMAGE" >/dev/null
docker cp "$BUNDLE_CONTAINER:/opt/dataforge/airflow_vm/m5_soak/compose.soak.yaml" "$INSTALL_DIR/compose.soak.yaml"
docker cp "$BUNDLE_CONTAINER:/opt/dataforge/airflow_vm/m5_soak/bootstrap_soak.py" "$INSTALL_DIR/bootstrap_soak.py"
docker cp "$BUNDLE_CONTAINER:/opt/dataforge/airflow_vm/m5_soak/secret_command_soak.py" "$INSTALL_DIR/secret_command_soak.py"
docker cp "$BUNDLE_CONTAINER:/opt/dataforge/airflow_vm/m5_soak/init_pg_dbs.py" "$INSTALL_DIR/init_pg_dbs.py"
docker cp "$BUNDLE_CONTAINER:/opt/dataforge/airflow_vm/fab_admin_bootstrap.py" "$INSTALL_DIR/fab_admin_bootstrap.py"
docker cp "$BUNDLE_CONTAINER:/opt/dataforge/airflow_vm/m5_soak/dataforge-airflow-soak.service" /etc/systemd/system/dataforge-airflow-soak.service
docker rm "$BUNDLE_CONTAINER" >/dev/null

chmod 0755 "$INSTALL_DIR/bootstrap_soak.py" "$INSTALL_DIR/init_pg_dbs.py"
chmod 0644 "$INSTALL_DIR/compose.soak.yaml" "$INSTALL_DIR/secret_command_soak.py" "$INSTALL_DIR/fab_admin_bootstrap.py"
chmod 0644 /etc/systemd/system/dataforge-airflow-soak.service

systemctl daemon-reload
systemctl enable --now dataforge-airflow-soak.service

echo "M5 soak Airflow runtime bootstrap completed on persistent disk ${DATA_MOUNT}; no secret payloads persisted."
