#!/usr/bin/env bash
set -euo pipefail

MIGRATIONS_DIR="${MIGRATIONS_DIR:-/infra/migrations}"

client() {
  clickhouse-client \
    --host "${CLICKHOUSE_HOST:-clickhouse}" \
    --user "${CLICKHOUSE_USER:-tickplant}" \
    --password "${CLICKHOUSE_PASSWORD:-tickplant}" \
    "$@"
}

client --query "
  CREATE TABLE IF NOT EXISTS default.schema_migrations
  (
      name        String,
      applied_at  DateTime DEFAULT now()
  )
  ENGINE = MergeTree
  ORDER BY name"

applied="$(client --query "SELECT name FROM default.schema_migrations")"

for file in "$MIGRATIONS_DIR"/*.sql; do
  name="$(basename "$file")"
  if grep -qxF "$name" <<< "$applied"; then
    continue
  fi
  echo "applying $name"
  client --multiquery < "$file"
  client --query "INSERT INTO default.schema_migrations (name) VALUES ('$name')"
done

echo "migrations up to date"
