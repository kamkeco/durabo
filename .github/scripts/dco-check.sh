#!/usr/bin/env bash
# Check each non-merge commit for a Signed-off-by trailer with its author's email. The 46 historical
# exceptions are signed off in DCO-RETROACTIVE.md. Every edit to that file needs its own sign-off.
#   .github/scripts/dco-check.sh <base> <head>   the commits in head that aren't in base
#   .github/scripts/dco-check.sh <head>          every commit head reaches
#   .github/scripts/dco-check.sh --github        the commits a CI run has to check, from its event
# CI runs it with --github on every pull request and push, and prints an error annotation per
# unsigned commit. A pull request checks the commits in its head that aren't in its base, and a
# push the commits since the previous head. With no usable base (a new branch, a force push whose
# old head is gone, a manual run) it checks every commit, apart from those already on the default
# branch when the run is for another branch. The runner sets GITHUB_EVENT_NAME, GITHUB_SHA,
# GITHUB_REF_TYPE and GITHUB_REF_NAME; the workflow passes PR_BASE, PR_HEAD, PUSH_BEFORE,
# PUSH_AFTER and DEFAULT_BRANCH from the event.
set -euo pipefail

usage() { sed -n '2,13s/^# \{0,1\}//p' "$0" >&2; }

# Whether $1 names a commit in this clone. GitHub sends a SHA of zeros for "none".
have_commit() { [ -n "${1//0/}" ] && git cat-file -e "$1^{commit}" 2>/dev/null; }

if [ "${1:-}" = --github ]; then
  if [ $# -ne 1 ]; then
    usage
    exit 2
  fi
  event=${GITHUB_EVENT_NAME:?--github reads the event from GitHub Actions variables}
  head=${PUSH_AFTER:-${GITHUB_SHA:?}}
  default=${DEFAULT_BRANCH:-}
  if [ "$event" = pull_request ]; then
    set -- "${PR_BASE:?}" "${PR_HEAD:?}"
  elif [ "$event" = push ] && have_commit "${PUSH_BEFORE:-}"; then
    set -- "$PUSH_BEFORE" "$head"
  elif [ "${GITHUB_REF_TYPE:-}" = branch ] && [ -n "$default" ] &&
    [ "${GITHUB_REF_NAME:-}" != "$default" ] && have_commit "refs/remotes/origin/$default"; then
    echo "no usable base: checking every commit that isn't on $default"
    set -- "refs/remotes/origin/$default" "$head"
  else
    echo 'no usable base: checking every commit'
    set -- "$head"
  fi
fi

case $# in
  1) head=$1; range=$1 ;;
  2) head=$2; range=$1..$2 ;;
  *)
    usage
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

# Audit the certificate's entire history, even for a base..head check. A combined diff (-c)
# names the file on a merge only if the merge changed it relative to every parent. Ordinary
# merges that just carry a signed version forward need no trailer.
certificate=DCO-RETROACTIVE.md
edits=$(git log --full-history --root -c --no-renames --format=%H --name-only "$head" -- ":(top)$certificate" |
  awk -v file="$certificate" '/^[0-9a-f]+$/ {sha=$0} $0 == file {print sha}')
for sha in $edits; do
  author=$(git show -s --format='%an <%ae>' "$sha")
  if ! git show -s --format='%(trailers:key=Signed-off-by,valueonly,unfold)' "$sha" | grep -ixF -- "$author" >/dev/null; then
    echo "::error title=Missing DCO sign-off::$sha changes $certificate without a Signed-off-by trailer matching its author"
    exit 1
  fi
done

# Read the requested tip, which can differ from the checkout on a pull request. Match a
# complete table row, and limit the remedy to the history examined in the original review.
reviewed=39c776acf546336b2bb6be97c01761022cb2767d
document=''
if git cat-file -e "$head:$certificate" 2>/dev/null; then
  document=$(git cat-file blob "$head:$certificate")
fi
certified() {
  local sha=$1 row author
  [ -n "$document" ] || return 1
  row=$(git show -s --format="| \`%H\` | %as | %s |" "$sha")
  author=$(git show -s --format='%an <%ae>' "$sha")
  grep -Fxq -- "$row" <<<"$document" &&
    grep -Fxq -- "Signed-off-by: $author" <<<"$document" &&
    have_commit "$reviewed" && git merge-base --is-ancestor "$sha" "$reviewed"
}

check_commits() {
  local checked=0 unsigned=0 retroactive=0 sha summary email signoffs
  shopt -s nocasematch
  while IFS= read -r -d '' sha && IFS= read -r -d '' summary &&
    IFS= read -r -d '' email && IFS= read -r -d '' signoffs; do
    checked=$((checked + 1))
    if [[ $signoffs == *" <$email>"$'\n'* ]]; then
      echo "ok: $summary"
    elif certified "$sha"; then
      retroactive=$((retroactive + 1))
      echo "ok: $sha certified in $certificate"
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
    return 1
  else
    echo "checked $checked commit(s): every one is signed off ($retroactive retroactively)"
  fi
}

# One history walk, with NULs separating fields even for multiple trailers or unusual subjects.
git log -z --no-merges --format='%H%x00%h %s%x00%ae%x00%(trailers:key=Signed-off-by,valueonly,unfold)' "$range" -- |
  check_commits
