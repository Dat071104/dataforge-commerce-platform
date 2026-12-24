#!/usr/bin/env bash
# Startup bootstrap for the ephemeral lakehouse VM.
# Installs Docker Engine, the Compose v2 plugin, and the base CLI tools needed to
# run the pinned Spark + Delta Lake + GCS connector spike containers.
set -euo pipefail

LOG_FILE="/var/log/lakehouse-bootstrap.log"
exec > >(tee -a "${LOG_FILE}") 2>&1

export DEBIAN_FRONTEND=noninteractive
APT_LOCK_OPTS=(-o DPkg::Lock::Timeout=180)

apt_update_retry() {
  local attempt
  for attempt in 1 2 3 4 5; do
    if apt-get "${APT_LOCK_OPTS[@]}" update -y; then
      return 0
    fi
    sleep 10
  done
  return 1
}

apt_update_retry
apt-get "${APT_LOCK_OPTS[@]}" install -y --no-install-recommends \
  ca-certificates curl gnupg git jq lsb-release python3 python3-pip

install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
chmod a+r /etc/apt/keyrings/docker.asc

. /etc/os-release
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu ${VERSION_CODENAME} stable" \
  > /etc/apt/sources.list.d/docker.list

apt_update_retry
apt-get "${APT_LOCK_OPTS[@]}" install -y --no-install-recommends \
  docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin

systemctl enable --now docker

install -d -m 0777 /opt/dataforge-lakehouse
{
  date -u +"%Y-%m-%dT%H:%M:%SZ"
  docker --version
  docker compose version
} > /opt/dataforge-lakehouse/bootstrap.ok
chmod 0644 /opt/dataforge-lakehouse/bootstrap.ok
