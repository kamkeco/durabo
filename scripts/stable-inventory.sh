#!/usr/bin/env bash
# The stable interfaces' inventories (docs/stable/, docs/versioning.md "What it covers"): installs
# sql/ripresa into a scratch database on RIPRESA_TEST_ADMIN_URL's server, reads each surface from the
# code and writes docs/stable/<surface>.md, or with --check compares and exits 1 on a difference.
# The rules are in scripts/stable-inventory.mjs; e2e/tests/stable/inventory.e2e.ts runs --check.
#
#   scripts/stable-inventory.sh [--check] [--only sql,python,cli,observability]
#
# Environment: RIPRESA_TEST_ADMIN_URL (required: no server is started for you);
# RIPRESA_INVENTORY_PYTHON, the interpreter with the SDK installed (default sdk/python/.venv's,
# made with `uv sync --frozen` when missing). The CLI's bundle, cli/dist/ripresa.cjs, is built when
# it's missing or older than its sources.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)

if ! node -e 'const [a, b] = process.versions.node.split(".").map(Number); process.exit(a >= 25 || (a === 24 && b >= 8) || (a === 22 && b >= 22) ? 0 : 1)' 2>/dev/null; then
  echo "stable-inventory: Node ^22.22.3 or >=24.8.0 is required" >&2
  exit 2
fi
if [ -z "${RIPRESA_TEST_ADMIN_URL:-}" ]; then
  echo "stable-inventory: set RIPRESA_TEST_ADMIN_URL to an admin URL of a PostgreSQL 15+ server" >&2
  exit 2
fi
if [ ! -d "$root/e2e/node_modules/pg" ]; then
  (cd "$root/e2e" && npm ci --no-audit --no-fund --silent) || { echo "stable-inventory: npm ci failed in e2e/" >&2; exit 2; }
fi

exec node "$root/scripts/stable-inventory.mjs" "$@"
