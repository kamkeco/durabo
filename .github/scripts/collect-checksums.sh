#!/usr/bin/env bash
# Print one SHA256SUMS for every artifact the release dry run built, from the SHA256SUMS each of
# its jobs wrote: <dir> holds one directory per downloaded artifact, and every name comes out
# relative to <dir> ("<checksum>  <artifact>/<file>"), in a fixed order. The checksums job lists
# them; the sign job signs every file they name and attests them as its subjects.
#   .github/scripts/collect-checksums.sh <dir>
set -euo pipefail

dir=${1:?usage: collect-checksums.sh <dir>}
cd "$dir"
for sums in $(find . -mindepth 2 -maxdepth 2 -name SHA256SUMS | LC_ALL=C sort); do
  artifact=${sums#./}
  artifact=${artifact%/SHA256SUMS}
  while read -r checksum name; do
    [ -n "$checksum" ] || continue
    printf '%s  %s/%s\n' "$checksum" "$artifact" "${name#\*}"
  done <"$sums"
done
