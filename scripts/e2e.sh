#!/usr/bin/env bash
# Run the end-to-end suite: the e2e framework (https://e2e.tester.army) on Node 24.
#   scripts/e2e.sh                         every test
#   scripts/e2e.sh tests/engine            one directory
#   scripts/e2e.sh --grep "fenced"         by title
# Any argument is passed to `e2e run`. It is the only test suite: Ripresa has no unit tests.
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

"$root/scripts/dev-postgres.sh"

# The project is private: send the framework no usage telemetry.
export E2E_TELEMETRY_DISABLED=1

cd "$root/e2e"
if [ ! -d node_modules ] || [ package-lock.json -nt node_modules ]; then
  npm ci --no-audit --no-fund --silent
fi
exec npx --no-install e2e run "$@"
