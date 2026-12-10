#!/usr/bin/env bash
set -euo pipefail

if [[ "$(. /etc/os-release && printf '%s' "$ID:$VERSION_ID")" != "debian:12" ]]; then
  echo "This bootstrap is scoped to the approved Debian 12 M7 VM." >&2
  exit 2
fi

venv_probe="$(mktemp -d /tmp/m7-venv-probe.XXXXXX)"
if ! python3 -m venv "$venv_probe" >/dev/null 2>&1 \
  || ! "$venv_probe/bin/python" -m pip --version >/dev/null 2>&1; then
  apt-get update
  apt-get install -y python3 python3-venv python3-pip
fi
rm -rf "$venv_probe"

if docker compose version >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  docker --version
  docker compose version
  exit 0
fi

apt-get update
apt-get install -y ca-certificates curl
install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/debian/gpg -o /etc/apt/keyrings/docker.asc
chmod a+r /etc/apt/keyrings/docker.asc
printf 'Types: deb\nURIs: https://download.docker.com/linux/debian\nSuites: bookworm\nComponents: stable\nArchitectures: %s\nSigned-By: /etc/apt/keyrings/docker.asc\n' \
  "$(dpkg --print-architecture)" > /etc/apt/sources.list.d/docker.sources
apt-get update
apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
systemctl enable --now docker
docker info >/dev/null
docker --version
docker compose version
