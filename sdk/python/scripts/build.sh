#!/usr/bin/env bash
# Builds the Python SDK's sdist and wheel into <out> with the engine's files inside the package:
# sql/migrations/bundle.json, the bundle migrate() passes to the engine, and sql/ripresa/*.sql, the
# install for a database without Ripresa, copied byte for byte into ripresa/sql/ of a staging copy
# of the project. The source tree never holds a copy, which could go stale: in a checkout, the
# package reads the repository's sql/ (ripresa._migrate.engine_root).
#   sdk/python/scripts/build.sh <out>
set -euo pipefail

out=${1:?usage: build.sh <out>}
here=$(cd "$(dirname "$0")/.." && pwd)
root=$(cd "$here/../.." && pwd)
mkdir -p "$out"
out=$(cd "$out" && pwd)
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT

cp "$here/pyproject.toml" "$here/README.md" "$stage/"
mkdir -p "$stage/src"
cp -R "$here/src/ripresa" "$stage/src/"
find "$stage/src" -name __pycache__ -type d -prune -exec rm -rf {} +
rm -rf "$stage/src/ripresa/sql"
mkdir -p "$stage/src/ripresa/sql/migrations" "$stage/src/ripresa/sql/ripresa"
cp "$root/sql/migrations/bundle.json" "$stage/src/ripresa/sql/migrations/"
cp "$root"/sql/ripresa/*.sql "$stage/src/ripresa/sql/ripresa/"
(cd "$stage" && uv build --quiet --out-dir "$out")
