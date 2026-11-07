#!/usr/bin/env bash
# Print one SHA256SUMS for every file the release dry run's artifacts hold: <dir> holds one
# directory per downloaded artifact, and every name comes out relative to <dir> ("<checksum>
# <artifact>/<file>"), artifacts and then files in byte order. Each file is hashed as it is, so a
# file its job's SHA256SUMS doesn't list (an SBOM written after the packages' list, CLI Astra
# review 5, S1) is listed and signed too; a file whose checksum disagrees with that list fails
# the run. The checksums job lists them; the sign job signs every file they name and attests them
# as its subjects.
#   .github/scripts/collect-checksums.sh <dir>
set -euo pipefail

dir=${1:?usage: collect-checksums.sh <dir>}
cd "$dir"
sha256() { if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1; }
for artifact in $(find . -mindepth 1 -maxdepth 1 -type d | sed 's|^\./||' | LC_ALL=C sort); do
  files=$(cd "$artifact" && find . -type f ! -path ./SHA256SUMS | sed 's|^\./||' | LC_ALL=C sort)
  if [ -f "$artifact/SHA256SUMS" ]; then
    while read -r checksum name; do
      [ -n "$checksum" ] || continue
      name=${name#\*}
      if [ ! -f "$artifact/$name" ] || [ "$(sha256 "$artifact/$name")" != "$checksum" ]; then
        echo "collect-checksums.sh: $artifact/$name doesn't match its job's SHA256SUMS" >&2
        exit 1
      fi
    done <"$artifact/SHA256SUMS"
  fi
  while IFS= read -r name; do
    [ -n "$name" ] || continue
    printf '%s  %s/%s\n' "$(sha256 "$artifact/$name")" "$artifact" "$name"
  done <<<"$files"
done
