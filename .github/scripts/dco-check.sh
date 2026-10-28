#!/usr/bin/env bash
# Check the DCO sign-off of commits: every commit except merges needs a Signed-off-by trailer with
# its author's email, as CONTRIBUTING.md asks.
#   .github/scripts/dco-check.sh <base> <head>   the commits in head that aren't in base
#   .github/scripts/dco-check.sh <commit>        that commit only
# CI runs it on every pull request and push, and prints an error annotation per unsigned commit.
set -euo pipefail

case $# in
  1) commits=$(git rev-list --no-merges -n 1 "$1") ;;
  2) commits=$(git rev-list --no-merges "$1..$2") ;;
  *)
    sed -n '2,6s/^# \{0,1\}//p' "$0" >&2
    exit 2
    ;;
esac

# Workflow commands need %, CR and LF escaped.
escape() {
  local pct='%' cr=$'\r' lf=$'\n' s=$1
  s=${s//$pct/%25}
  s=${s//$cr/%0D}
  printf '%s' "${s//$lf/%0A}"
}

checked=0
unsigned=0
for sha in $commits; do
  checked=$((checked + 1))
  email=$(git show -s --format=%ae "$sha")
  summary=$(git show -s --format='%h %s' "$sha")
  if git show -s --format='%(trailers:key=Signed-off-by,valueonly)' "$sha" | grep -iqF "<$email>"; then
    echo "ok: $summary"
  else
    unsigned=$((unsigned + 1))
    echo "::error title=Missing DCO sign-off::$(escape "$summary") has no Signed-off-by trailer with its author's email <$(escape "$email")>"
  fi
done

if [ "$checked" -eq 0 ]; then
  echo 'no commits to check'
elif [ "$unsigned" -gt 0 ]; then
  cat >&2 <<EOF
$unsigned of $checked commits aren't signed off. Sign off each commit with git commit -s; to fix a
branch, run git rebase --signoff <base branch> (or git commit --amend -s --no-edit for the last
commit) and force-push. CONTRIBUTING.md explains the Developer Certificate of Origin.
EOF
  exit 1
else
  echo "checked $checked commit(s): every one is signed off"
fi
