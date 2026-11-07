#!/usr/bin/env bash
# Build the CLI's packages into <out>, as .github/scripts/build-packages.sh and the release dry run
# do (nothing is published):
#
#   <out>/npm/ripresa-cli-<version>.tgz    the npm package: the bundle (Node 22 or later) as its bin
#   <out>/wheels/ripresa_cli-<version>-py3-none-<platform>.whl
#                                          the PyPI wheel for this machine's platform: the single
#                                          executable as its `ripresa` script (cli/packaging/wheel.py)
#
#   cli/packaging/build.sh [--wheel-only] <out>
#
# The release dry run builds the other platforms' wheels with --wheel-only on their own runners.
# The package names are placeholders until the project lead chooses them. Timestamps come from
# SOURCE_DATE_EPOCH (by default the last commit's time); npm pack writes fixed ones of its own.
set -euo pipefail

npm_package=1
if [ "${1:-}" = --wheel-only ]; then
  npm_package=0
  shift
fi
out=${1:?usage: cli/packaging/build.sh [--wheel-only] <out>}
root=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$out"
out=$(cd "$out" && pwd)
SOURCE_DATE_EPOCH=${SOURCE_DATE_EPOCH:-$(git -C "$root" log -1 --format=%ct)}
export SOURCE_DATE_EPOCH

# The bundle and the single executable (with Node 24, which the script switches to).
"$root/scripts/build-cli.sh" >/dev/null

if [ "$npm_package" = 1 ]; then
  mkdir -p "$out/npm"
  (cd "$root/cli" && npm pack --silent --pack-destination "$out/npm" >/dev/null)
fi

python3 "$root/cli/packaging/wheel.py" --exe "$root/cli/dist/ripresa" --out "$out/wheels" >/dev/null
