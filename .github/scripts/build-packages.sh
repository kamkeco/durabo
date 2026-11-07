#!/usr/bin/env bash
# Build every package a release would publish, whichever exist, into <out>:
#   <out>/python/      the Python SDK's sdist and wheel (uv build)
#   <out>/npm/         a tarball per public npm package under sdk/ and tools/ (npm pack), and the
#                      CLI's (cli/packaging/build.sh)
#   <out>/wheels/      the CLI's PyPI wheel for this machine's platform: its single executable
#   <out>/SHA256SUMS   their checksums: the subjects for signing and build provenance
# Timestamps come from SOURCE_DATE_EPOCH (by default the last commit's time), so two builds of one
# commit should be identical byte for byte; the release dry run builds twice to check.
#   .github/scripts/build-packages.sh <out>
set -euo pipefail

out=${1:?usage: build-packages.sh <out>}
root=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$out"
out=$(cd "$out" && pwd)
SOURCE_DATE_EPOCH=${SOURCE_DATE_EPOCH:-$(git -C "$root" log -1 --format=%ct)}
export SOURCE_DATE_EPOCH

sha256() { if command -v sha256sum >/dev/null; then sha256sum "$@"; else shasum -a 256 "$@"; fi; }

if [ -f "$root/sdk/python/pyproject.toml" ]; then
  echo '== sdk/python'
  # With the engine's bundle and install files inside the package (see the script).
  "$root/sdk/python/scripts/build.sh" "$out/python"
else
  echo 'skip: sdk/python (not present yet)'
fi

packages=$(find "$root/sdk" "$root/tools" -maxdepth 4 -name package.json -not -path '*/node_modules/*' 2>/dev/null | sort || true)
for package in $packages; do
  dir=$(dirname "$package")
  if [ "$(node -p 'require(process.argv[1]).private === true' "$package")" = true ]; then
    continue
  fi
  echo "== ${dir#"$root"/}"
  (
    cd "$dir"
    if [ -f package-lock.json ]; then
      npm ci --no-audit --no-fund --silent
    else
      npm install --no-audit --no-fund --silent
    fi
    npm run --if-present --silent build
    mkdir -p "$out/npm"
    npm pack --silent --pack-destination "$out/npm" >/dev/null
  )
done
[ -n "$packages" ] || echo 'skip: npm packages (none under sdk/ or tools/ yet)'

if [ -f "$root/cli/packaging/build.sh" ]; then
  echo '== cli'
  "$root/cli/packaging/build.sh" "$out"
fi

cd "$out"
# Skips the .gitignore that uv build writes into its output directory.
files=$(find python npm wheels -type f ! -name '.*' 2>/dev/null | LC_ALL=C sort || true)
if [ -z "$files" ]; then
  : >SHA256SUMS
  echo 'nothing to build yet'
  exit 0
fi
# shellcheck disable=SC2086 # one file name per word: the names have no spaces
sha256 $files >SHA256SUMS
cat SHA256SUMS
