#!/usr/bin/env bash
# Static checks on the engine's SQL functions and install statements (E20), read with PostgreSQL's
# own parser (libpg-query, an e2e dev dependency): no dynamic SQL built from inputs, every
# ripresa_v1 function SECURITY DEFINER with a fixed search_path, nothing for PUBLIC, and nothing
# the parser can't read. The rules and the allow-list are in scripts/check-sql.mjs;
# docs/security/threat-model.md explains them.
#
#   scripts/check-sql.sh                    install sql/ripresa into a scratch database, check it, drop it
#   scripts/check-sql.sh --url <url>        check the engine installed in that database
#   ... --sql-dir <dir>                     check the statements of these install files (default sql/ripresa)
#
# Exit status: 0 clean, 1 violations (one line each), 2 the check couldn't run. CI runs it as a
# step of its own; the e2e suite runs it too (e2e/tests/security/check-sql.e2e.ts), so a full
# scripts/e2e.sh run fails on a violation.
#
# Environment: RIPRESA_TEST_ADMIN_URL, an admin URL for a PostgreSQL 16+ server (default: the
# ripresa-dev-pg container, started by scripts/dev-postgres.sh), used when no --url is given.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)

if ! node -e 'const [a, b] = process.versions.node.split(".").map(Number); process.exit(a >= 25 || (a === 24 && b >= 8) || (a === 22 && b >= 22) ? 0 : 1)' 2>/dev/null; then
  nvm_dir=${NVM_DIR:-$HOME/.nvm}
  if [ -s "$nvm_dir/nvm.sh" ]; then
    # shellcheck disable=SC1091
    . "$nvm_dir/nvm.sh" >/dev/null
    nvm use --silent 24 >/dev/null || { echo "check-sql: Node 24 is required: nvm install 24" >&2; exit 2; }
  else
    echo "check-sql: Node ^22.22.3 or >=24.8.0 is required" >&2
    exit 2
  fi
fi

if [ ! -d "$root/e2e/node_modules/pg" ] || [ ! -d "$root/e2e/node_modules/libpg-query" ]; then
  (cd "$root/e2e" && npm ci --no-audit --no-fund --silent) || { echo "check-sql: npm ci failed in e2e/" >&2; exit 2; }
fi

case " $* " in *" --url "*) has_url=1 ;; *) has_url=0 ;; esac
if [ "$has_url" = 0 ] && [ -z "${RIPRESA_TEST_ADMIN_URL:-}" ] && ! "$root/scripts/dev-postgres.sh" >/dev/null; then
  echo "check-sql: could not start ripresa-dev-pg; set RIPRESA_TEST_ADMIN_URL or pass --url" >&2
  exit 2
fi

exec node "$root/scripts/check-sql.mjs" "$@"
