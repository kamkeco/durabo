#!/usr/bin/env bash
# Build the CLI's packages into <out>, as .github/scripts/build-packages.sh and the release dry run
# do (nothing is published):
#
#   <out>/npm/ripresa-cli-<version>.tgz    the npm package: the bundle (Node 22 or later) as its bin
#
#   cli/packaging/build.sh <out>
#
# The package name is a placeholder until the project lead chooses it. Timestamps come from
# SOURCE_DATE_EPOCH (by default the last commit's time); npm pack writes fixed ones of its own.
set -euo pipefail

out=${1:?usage: cli/packaging/build.sh <out>}
root=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$out"
out=$(cd "$out" && pwd)
SOURCE_DATE_EPOCH=${SOURCE_DATE_EPOCH:-$(git -C "$root" log -1 --format=%ct)}
export SOURCE_DATE_EPOCH

# The bundle and the single executable (with Node 24, which the script switches to).
"$root/scripts/build-cli.sh" >/dev/null

mkdir -p "$out/npm"
(cd "$root/cli" && npm pack --silent --pack-destination "$out/npm" >/dev/null)
