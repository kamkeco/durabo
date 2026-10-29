#!/usr/bin/env bash
# Run the end-to-end suite: the e2e framework (https://e2e.tester.army) on Node 24.
#   scripts/e2e.sh                         every test
#   scripts/e2e.sh tests/engine            one directory
#   scripts/e2e.sh --grep "fenced"         by title
# Any argument is passed to `e2e run`. It is the only test suite: Ripresa has no unit tests.
#
# The server: whatever answers at 127.0.0.1:55440, wherever it runs (installed on the machine, or a
# container); scripts/dev-postgres.sh starts the ripresa-dev-pg container there only when nothing
# answers and Docker is available. RIPRESA_TEST_ADMIN_URL names another server instead.
#
# Environment (e2e/README.md has the details):
#   RIPRESA_TEST_ADMIN_URL=<url>  use this PostgreSQL 16+ admin URL instead of the one at 127.0.0.1:55440
#   RIPRESA_DEV_PG_PORT=<port>    look for the default server on this port instead of 55440
#   RIPRESA_TEST_POOLER_URL=<url> hand processes under test the test database through this pooler
#   RIPRESA_E2E_KEEP_DB=1         keep each test's database afterwards; its name is printed
#   RIPRESA_E2E_LOGS=1            echo the output of every process a test starts, live
#   RIPRESA_E2E_SEED=<n>          replay a randomised scenario; RIPRESA_E2E_STEPS=<n> runs it longer
#   RIPRESA_E2E_HEAVY=1           also run the heavy variants (more than ~100k rows or ~60 s, such as the
#                                 1M-row claim backlogs); run their files one at a time, alone
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)

if ! node -e 'const [a, b, c] = process.versions.node.split(".").map(Number); process.exit(a >= 25 || (a === 24 && b >= 8) || (a === 22 && (b > 22 || (b === 22 && c >= 3))) ? 0 : 1)' 2>/dev/null; then
  nvm_dir=${NVM_DIR:-$HOME/.nvm}
  if [ -s "$nvm_dir/nvm.sh" ]; then
    # shellcheck disable=SC1091
    . "$nvm_dir/nvm.sh" >/dev/null
    nvm use --silent 24 >/dev/null || { echo "Node 24 is required: nvm install 24" >&2; exit 1; }
  else
    echo "Node ^22.22.3 or >=24.8.0 is required for the e2e framework" >&2
    exit 1
  fi
fi

if [ -z "${RIPRESA_TEST_ADMIN_URL:-}" ] && ! "$root/scripts/dev-postgres.sh"; then
  echo "e2e: no PostgreSQL to run on at 127.0.0.1:${RIPRESA_DEV_PG_PORT:-55440} (scripts/dev-postgres.sh says why above)." >&2
  echo "     Start one there, or point RIPRESA_TEST_ADMIN_URL at a PostgreSQL 15+ server." >&2
  exit 2
fi

# The project is private: send the framework no usage telemetry.
export E2E_TELEMETRY_DISABLED=1

cd "$root/e2e"
if [ ! -d node_modules ] || [ package-lock.json -nt node_modules ]; then
  npm ci --no-audit --no-fund --silent
fi
# The TypeScript SDK's dependencies, here, once, before the test workers start: workers installing them
# at the same time corrupt node_modules. npm writes node_modules/.package-lock.json only once an
# install completes, so a partial or interrupted one is installed again.
sdk_ts="$root/sdk/typescript"
if [ -f "$sdk_ts/package-lock.json" ] && {
  [ ! -f "$sdk_ts/node_modules/.package-lock.json" ] ||
    [ ! -f "$sdk_ts/node_modules/pg/package.json" ] ||
    [ "$sdk_ts/package-lock.json" -nt "$sdk_ts/node_modules/.package-lock.json" ]
}; then
  (cd "$sdk_ts" && npm ci --no-audit --no-fund --silent)
fi
# One clear line instead of every test failing when PostgreSQL is unreachable; drops stale test
# databases left by crashed runs and templates of old engine sources.
node support/preflight.ts || exit 2
exec npx --no-install e2e run "$@"
