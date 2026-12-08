#!/usr/bin/env bash
set -euo pipefail

BASE="${1:-origin/main}"
MIGRATIONS_DIR=infra/clickhouse/migrations

changed="$(git diff --name-status --no-renames "$BASE"...HEAD -- "$MIGRATIONS_DIR" | grep -v '^A' || true)"
if [ -n "$changed" ]; then
  echo "Existing migrations must never be edited, renamed or deleted. Add a new numbered file instead:"
  echo "$changed"
  exit 1
fi

latest_on_base="$(git ls-tree --name-only "$BASE" "$MIGRATIONS_DIR/" | xargs -r -n1 basename | sort | tail -n1)"
for added in $(git diff --name-only --diff-filter=A "$BASE"...HEAD -- "$MIGRATIONS_DIR"); do
  name="$(basename "$added")"
  if [[ -n "$latest_on_base" && ! "$name" > "$latest_on_base" ]]; then
    echo "New migration $name must sort after the latest existing one ($latest_on_base)."
    exit 1
  fi
done

echo "migrations ok: only new files, in order"
