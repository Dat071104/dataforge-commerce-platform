#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
version=$(sed -n 's/^ARG DEBEZIUM_VERSION=//p' Dockerfile)
sha=$(sed -n 's/^ARG DEBEZIUM_PLUGIN_SHA256=//p' Dockerfile)
template=$(sed -n 's/^    url="\(.*\)"; \\$/\1/p' Dockerfile)
url=${template//\$\{DEBEZIUM_VERSION\}/$version}
archive="cache/debezium-connector-postgres-${version}-plugin.tar.gz"
mkdir -p cache
if [[ -f "$archive" ]]; then
  echo "cache hit: verifying connector"
else
  echo "cache miss: fetching connector"
  curl --fail --location --silent --show-error --connect-timeout 10 --max-time 120 \
    --retry 3 --retry-max-time 180 "$url" --output "$archive.part"
  mv "$archive.part" "$archive"
fi
echo "$sha  $archive" | sha256sum --check -
