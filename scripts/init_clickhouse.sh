#!/usr/bin/env bash
# ClickHouse is already installed and running. This only checks the
# connection and creates the empty silver database. It does not install,
# start, restart, or drop anything.
# Run on the ClickHouse EC2:
#   bash scripts/init_clickhouse.sh
set -euo pipefail

# User default, no password. The server runs in Docker on this EC2
# (dhms-clickhouse.service). The host has no clickhouse-client binary.
if command -v clickhouse-client >/dev/null 2>&1; then
  ch=(clickhouse-client)
elif command -v clickhouse >/dev/null 2>&1; then
  ch=(clickhouse client)
else
  container="$(docker ps --format '{{.Names}} {{.Image}}' | awk 'BEGIN{IGNORECASE=1} /clickhouse/{print $1; exit}')"
  if [[ -z "${container}" ]]; then
    echo "ClickHouse is running, but no container with clickhouse in the name or image was found." >&2
    exit 127
  fi
  echo "Using Docker container: ${container}"
  ch=(docker exec -i "$container" clickhouse-client)
fi

args=(--user default)

if ! "${ch[@]}" "${args[@]}" --query "SELECT version()" >/tmp/ch_version.txt 2>/tmp/ch_version.err; then
  echo "ClickHouse client is on this machine but could not connect as user default with an empty password." >&2
  cat /tmp/ch_version.err >&2
  exit 1
fi

"${ch[@]}" "${args[@]}" --query "CREATE DATABASE IF NOT EXISTS silver"
echo "ClickHouse version: $(cat /tmp/ch_version.txt)"
echo "Database silver is ready. Tables:"
"${ch[@]}" "${args[@]}" --query "SELECT name FROM system.tables WHERE database = 'silver' ORDER BY name"
echo "If that list is empty, run silver_18_tables.sql next."
