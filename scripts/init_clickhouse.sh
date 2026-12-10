#!/usr/bin/env bash
# ClickHouse is already installed and running. This only checks the
# connection and creates the empty silver database. It does not install,
# start, restart, or drop anything.
# Run on the ClickHouse EC2:
#   bash scripts/init_clickhouse.sh
set -euo pipefail

# User default, no password.
args=(--user default)

if ! clickhouse-client "${args[@]}" --query "SELECT version()" >/tmp/ch_version.txt 2>/tmp/ch_version.err; then
  echo "clickhouse-client could not connect as user default with an empty password." >&2
  cat /tmp/ch_version.err >&2
  exit 1
fi

clickhouse-client "${args[@]}" --query "CREATE DATABASE IF NOT EXISTS silver"
echo "ClickHouse version: $(cat /tmp/ch_version.txt)"
echo "Database silver is ready. Tables:"
clickhouse-client "${args[@]}" --query "SELECT name FROM system.tables WHERE database = 'silver' ORDER BY name"
echo "If that list is empty, run silver_18_tables.sql next."
