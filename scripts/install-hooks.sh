#!/usr/bin/env bash
# Install a local commit-msg hook that checks every commit message before the commit is made:
#   - the subject follows Conventional Commits: type(scope)!: description
#   - a Signed-off-by trailer matches the author's email (the DCO sign-off that git commit -s adds)
# Merge commits and fixup!/squash!/amend! commits are let through; git revert's subjects only
# need the sign-off.
#   scripts/install-hooks.sh              install the hook, or update it
#   scripts/install-hooks.sh --force      replace a commit-msg hook that isn't this one
#   scripts/install-hooks.sh --uninstall  remove it
# The hook lives in the clone's hooks directory, which all of its worktrees share. Skip it for one
# commit with git commit --no-verify; CI checks the sign-off on every commit anyway.
set -euo pipefail

usage() { sed -n '2,11s/^# \{0,1\}//p' "$0"; }

mode=install
case ${1:-} in
  '') ;;
  --force) mode=force ;;
  --uninstall) mode=uninstall ;;
  -h | --help)
    usage
    exit 0
    ;;
  *)
    usage >&2
    exit 2
    ;;
esac

cd "$(dirname "$0")/.."
# --git-path follows core.hooksPath when it's set.
hooks_dir=$(git rev-parse --path-format=absolute --git-path hooks)
hook=$hooks_dir/commit-msg
marker='# ripresa-commit-msg-hook'

ours() { [ -f "$hook" ] && grep -qF "$marker" "$hook"; }

if [ "$mode" = uninstall ]; then
  if ours; then
    rm "$hook"
    echo "removed $hook"
  else
    echo "no Ripresa commit-msg hook in $hooks_dir"
  fi
  exit 0
fi

if [ -e "$hook" ] && ! ours && [ "$mode" != force ]; then
  echo "$hook already exists and isn't Ripresa's. Move it away, or replace it with --force." >&2
  exit 1
fi

mkdir -p "$hooks_dir"
tmp=$(mktemp "$hooks_dir/.commit-msg.XXXXXX")
cat >"$tmp" <<'HOOK'
#!/bin/sh
# ripresa-commit-msg-hook, installed by scripts/install-hooks.sh: run that again to update it.
# Checks that the commit message follows Conventional Commits and carries a DCO sign-off by the
# commit's author. Skip it once with git commit --no-verify; CI still checks the sign-off.
set -eu

msg_file=$1
c=$(git config --get core.commentChar 2>/dev/null || true)
case $c in '' | auto) c='#' ;; esac

# The message as git will record it: no comment lines, nothing below the scissors line.
message=$(sed -e "/^$c -\{24\} >8 -\{24\}\$/,\$d" -e "/^$c/d" "$msg_file")
subject=$(printf '%s\n' "$message" | sed -n '/[^[:space:]]/{p;q;}')

problems=''
problem() {
  problems="$problems
  - $1"
}

case $subject in
  'Merge '*) exit 0 ;;                               # written by git merge; CI skips merges too
  'fixup! '* | 'squash! '* | 'amend! '*) exit 0 ;;   # folded into another commit before merging
  'Revert "'*) ;;                                    # written by git revert: only the sign-off counts
  *)
    # spec: the specification and the TLA+ models (docs/spec, specs/).
    types='build|chore|ci|docs|feat|fix|perf|refactor|revert|spec|style|test'
    if ! printf '%s\n' "$subject" | grep -Eq "^($types)(\([a-z0-9][a-z0-9._/-]*(, ?[a-z0-9][a-z0-9._/-]*)*\))?!?: [^[:space:]]"; then
      problem "the subject isn't a Conventional Commit, \"type(scope): description\", where the
    type is one of build, chore, ci, docs, feat, fix, perf, refactor, revert, spec, style or test,
    and several scopes are separated by commas"
    fi
    ;;
esac

author=$(git var GIT_AUTHOR_IDENT 2>/dev/null | sed 's/ [0-9]* [-+][0-9]*$//' || true)
email=$(printf '%s\n' "$author" | sed -n 's/.*<\(.*\)>.*/\1/p')
signoffs=$(printf '%s\n' "$message" | git interpret-trailers --parse | sed -n 's/^Signed-off-by: //p')
if [ -z "$signoffs" ]; then
  problem "there's no DCO sign-off: git commit -s adds \"Signed-off-by: $author\""
elif ! printf '%s\n' "$signoffs" | grep -iqF "<$email>"; then
  problem "no Signed-off-by trailer has the author's email, <$email>"
fi

if [ -n "$problems" ]; then
  printf 'commit-msg hook: the commit message needs fixing:%s\n' "$problems" >&2
  printf 'Your message is saved in %s: edit it and commit again with\n  git commit -s -e -F %s\n' "$msg_file" "$msg_file" >&2
  printf 'CONTRIBUTING.md explains the rules.\n' >&2
  exit 1
fi
HOOK
chmod +x "$tmp"
mv "$tmp" "$hook"
echo "installed $hook (shared by every worktree of this clone)"
