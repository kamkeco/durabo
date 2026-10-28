#!/usr/bin/env bash
# The one command a fresh clone runs to check everything, the way CI does:
#   1. scripts/lint.sh    lint every component that exists
#   2. build the packages that exist: the Python SDK's sdist and wheel, the TypeScript SDK
#   3. scripts/e2e.sh     the end-to-end suite; any arguments are passed on to it
# Components that don't exist yet are skipped. Needs Docker (or RIPRESA_TEST_ADMIN_URL), Node 24
# (through nvm if it isn't the default), uv for the Python SDK, and ShellCheck.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"

"$root/scripts/lint.sh"

printf '\n== Build\n'
if [ -f sdk/python/pyproject.toml ]; then
  out=$(mktemp -d)
  trap 'rm -rf "$out"' EXIT
  (cd sdk/python && uv build --quiet --out-dir "$out")
  echo "ok: sdk/python builds: $(cd "$out" && echo *)"
else
  echo 'skip: sdk/python (not present yet)'
fi
if [ -f sdk/typescript/package.json ]; then
  (cd sdk/typescript && npm run --if-present --silent build)
  echo 'ok: sdk/typescript builds'
else
  echo 'skip: sdk/typescript (not present yet)'
fi

printf '\n== End-to-end suite\n'
"$root/scripts/e2e.sh" "$@"
