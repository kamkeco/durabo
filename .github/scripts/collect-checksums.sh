#!/usr/bin/env bash
# Print one SHA256SUMS for every file the release dry run's artifacts hold: <dir> holds one
# directory per downloaded artifact, and every name comes out relative to <dir> ("<checksum>
# <artifact>/<file>"), artifacts and then files in byte order. The checksums job lists them; the
# sign job signs every file they name and attests them as its subjects.
#
# Each artifact's own SHA256SUMS, written by the job that built it, says what the artifact is (the
# workflow appends the SBOMs to it), and the run fails, before printing anything, unless the files
# present are exactly the files it lists, each with its listed checksum (CLI Astra review 6, B1):
# an artifact without a list, a file it doesn't list, a listed file that isn't there, a name listed
# twice, an unsafe name (absolute, with a "." or ".." part, or holding a newline) and anything but
# a directory or a regular file (a symlink, say) each fail it.
#   .github/scripts/collect-checksums.sh <dir>
set -euo pipefail

dir=${1:?usage: collect-checksums.sh <dir>}
cd "$dir"
export LC_ALL=C
nl=$'\n'
fail() { echo "collect-checksums.sh: $*" >&2; exit 1; }
sha256() { if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1; }
line_re='^([0-9a-f]{64}) [ *](.+)$'

odd=$(find . -name "*$nl*")
[ -z "$odd" ] || fail "a name in $dir holds a newline"
odd=$(find . -mindepth 1 -maxdepth 1 ! -type d | sed 's|^\./||')
[ -z "$odd" ] || fail "${odd%%"$nl"*} isn't an artifact's directory"

out=
artifacts=$(find . -mindepth 1 -maxdepth 1 -type d | sed 's|^\./||' | sort)
while IFS= read -r artifact; do
  [ -n "$artifact" ] || continue
  odd=$(find "$artifact" -mindepth 1 ! -type f ! -type d)
  [ -z "$odd" ] || fail "${odd%%"$nl"*} isn't a regular file (a symlink, say)"
  [ -f "$artifact/SHA256SUMS" ] || fail "$artifact has no SHA256SUMS to say what its job built"

  # The list's names, normalized ("./" and a binary-mode "*" dropped) and checked for safety.
  sums=
  while IFS= read -r line || [ -n "$line" ]; do
    [ -n "$line" ] || continue
    [[ $line =~ $line_re ]] || fail "$artifact/SHA256SUMS holds a line that isn't a checksum and a name: $line"
    checksum=${BASH_REMATCH[1]}
    name=${BASH_REMATCH[2]#./}
    case "/$name/" in
      *//* | */./* | */../*) fail "$artifact/SHA256SUMS lists an unsafe name, $name" ;;
    esac
    [ "$name" != SHA256SUMS ] || fail "$artifact/SHA256SUMS lists itself"
    sums+="$checksum $name$nl"
  done <"$artifact/SHA256SUMS"
  sums=$(printf '%s' "$sums" | sort -t ' ' -k2)
  listed=$(printf '%s\n' "$sums" | sed -e '/^$/d' -e 's/^[0-9a-f]* //')
  present=$(cd "$artifact" && find . -type f ! -path ./SHA256SUMS | sed 's|^\./||' | sort)

  twice=$(printf '%s\n' "$listed" | uniq -d)
  [ -z "$twice" ] || fail "$artifact/${twice%%"$nl"*} is listed twice in its job's SHA256SUMS"
  extra=$(comm -13 <(printf '%s\n' "$listed") <(printf '%s\n' "$present") | sed '/^$/d')
  [ -z "$extra" ] || fail "$artifact/${extra%%"$nl"*} isn't listed in its job's SHA256SUMS"
  missing=$(comm -23 <(printf '%s\n' "$listed") <(printf '%s\n' "$present") | sed '/^$/d')
  [ -z "$missing" ] || fail "$artifact/${missing%%"$nl"*} is listed in its job's SHA256SUMS but isn't there"

  while IFS= read -r line; do
    [ -n "$line" ] || continue
    checksum=${line%% *}
    name=${line#* }
    actual=$(sha256 "$artifact/$name")
    [ "$actual" = "$checksum" ] || fail "$artifact/$name doesn't match its job's SHA256SUMS"
    out+="$actual  $artifact/$name$nl"
  done <<<"$sums"
done <<<"$artifacts"
printf '%s' "$out"
