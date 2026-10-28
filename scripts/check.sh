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

# Select Node here, first: nvm use in a child process (lint.sh, e2e.sh) can't change this shell's
# PATH, and the TypeScript build below runs in this shell. The children inherit the choice.
node_ok() {
  node -e 'const [a, b, c] = process.versions.node.split(".").map(Number); process.exit(a >= 25 || (a === 24 && b >= 8) || (a === 22 && (b > 22 || (b === 22 && c >= 3))) ? 0 : 1)' 2>/dev/null
}
if ! node_ok; then
  nvm_dir=${NVM_DIR:-$HOME/.nvm}
  if [ -s "$nvm_dir/nvm.sh" ]; then
    # shellcheck disable=SC1091
    . "$nvm_dir/nvm.sh" >/dev/null
    nvm use --silent 24 >/dev/null || true
  fi
  if ! node_ok; then
    echo 'Node ^22.22.3 or >=24.8.0 is required: nvm install 24' >&2
    exit 1
  fi
fi
echo "Node $(node --version) from $(command -v node)"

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
