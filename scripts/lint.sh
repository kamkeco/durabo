#!/usr/bin/env bash
# Lint every component that exists, and skip the ones that don't exist yet:
#   shell scripts        ShellCheck; scripts with a shebang must be executable
#   sql/durabo           engine files are named NNN_area.sql
#   .ael                 architecture and verifier bindings when ael is installed
#   Python               Ruff (lint and format) on sdk/python, e2e/workers/python, bench and site, with the
#                        version sdk/python/uv.lock pins; mypy --strict and pyright (strict) on the
#                        SDK and its examples, from its locked dev group
#   TypeScript           the package's lint and typecheck scripts, or tsc, in e2e and sdk/typescript
#   .github/workflows    actionlint, installed or through Docker
#   the old name         none outside scripts/old-name.allow
# Every check runs even when an earlier one fails; the exit status says whether all of them passed.
# scripts/check.sh runs this before the e2e suite, and so does CI.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"

# Used when sdk/python doesn't lock a Ruff version of its own.
ruff_version=${DURABO_RUFF_VERSION:-0.17.3}
actionlint_image=${DURABO_ACTIONLINT_IMAGE:-rhysd/actionlint:1.7.12}

failures=0
section() { printf '\n== %s\n' "$1"; }
skip() { printf 'skip: %s\n' "$1"; }
fail() {
  printf 'FAIL: %s\n' "$1" >&2
  failures=$((failures + 1))
}
# check <description> <command...>: run a check and record a failure without stopping.
check() {
  local what=$1
  shift
  if "$@"; then printf 'ok: %s\n' "$what"; else fail "$what"; fi
}
in_dir() {
  local dir=$1
  shift
  (cd "$dir" && "$@")
}

# The Node version the e2e suite runs on (see scripts/e2e.sh).
use_node() {
  if node -e 'const [a, b, c] = process.versions.node.split(".").map(Number); process.exit(a >= 25 || (a === 24 && b >= 8) || (a === 22 && (b > 22 || (b === 22 && c >= 3))) ? 0 : 1)' 2>/dev/null; then
    return 0
  fi
  local nvm_dir=${NVM_DIR:-$HOME/.nvm}
  if [ -s "$nvm_dir/nvm.sh" ]; then
    # shellcheck disable=SC1091
    . "$nvm_dir/nvm.sh" >/dev/null
    nvm use --silent 24 >/dev/null && return 0
  fi
  echo 'Node ^22.22.3 or >=24.8.0 is required: nvm install 24' >&2
  return 1
}

# Install a package's dependencies when they're missing or older than its lockfile.
npm_install() {
  local dir=$1
  if [ -d "$dir/node_modules" ] && ! [ "$dir/package-lock.json" -nt "$dir/node_modules" ]; then
    return 0
  fi
  if [ -f "$dir/package-lock.json" ]; then
    in_dir "$dir" npm ci --no-audit --no-fund --silent
  else
    in_dir "$dir" npm install --no-audit --no-fund --silent
  fi
}

section 'Shell scripts'
scripts=()
while IFS= read -r f; do
  [ -f "$f" ] && scripts+=("$f")
done < <(git ls-files --cached --others --exclude-standard -- '*.sh' ':!:research/*')
if [ ${#scripts[@]} -eq 0 ]; then
  skip 'no shell scripts'
elif ! command -v shellcheck >/dev/null; then
  fail 'ShellCheck is required: https://www.shellcheck.net'
else
  check "shellcheck (${#scripts[@]} scripts)" shellcheck "${scripts[@]}"
  not_executable=0
  for f in "${scripts[@]}"; do
    if [ "$(head -c 2 "$f")" = '#!' ] && [ ! -x "$f" ]; then
      echo "$f has a shebang but isn't executable: chmod +x $f" >&2
      not_executable=1
    fi
  done
  check 'scripts with a shebang are executable' test "$not_executable" -eq 0
fi

section 'Engine SQL'
if [ -d sql/durabo ]; then
  misnamed=0
  for f in sql/durabo/*.sql; do
    [ -e "$f" ] || continue
    case ${f##*/} in
      [0-9][0-9][0-9]_*.sql) ;;
      *)
        echo "$f: engine files are named NNN_area.sql and applied in lexical order" >&2
        misnamed=1
        ;;
    esac
  done
  check 'sql/durabo file names' test "$misnamed" -eq 0
else
  skip 'sql/durabo (not present yet)'
fi

section 'Architecture'
if command -v ael >/dev/null; then
  check 'ael check' ael check --no-daemon --yes --strict --depth
else
  skip 'ael: install it to check the architecture'
fi

section 'Python'
python_paths=()
[ -f sdk/python/pyproject.toml ] && python_paths+=(sdk/python)
[ -d e2e/workers/python ] && python_paths+=(e2e/workers/python)
[ -f bench/pyproject.toml ] && python_paths+=(bench)
[ -f site/pyproject.toml ] && python_paths+=(site)
if [ ${#python_paths[@]} -eq 0 ]; then
  skip 'sdk/python and e2e/workers/python (not present yet)'
elif ! command -v uv >/dev/null; then
  fail 'uv is required to lint the Python code: https://docs.astral.sh/uv/'
else
  locked=''
  if [ -f sdk/python/uv.lock ]; then
    locked=$(awk '$0 == "name = \"ruff\"" { getline; gsub(/version = |"/, ""); print; exit }' sdk/python/uv.lock)
  fi
  if [ -n "$locked" ]; then
    # The SDK's own Ruff, from its locked dev group, so local runs and CI agree.
    ruff=(uv run --quiet --frozen --project sdk/python ruff)
    ruff_label="ruff $locked (sdk/python/uv.lock)"
  else
    ruff=(uvx --quiet "ruff@$ruff_version")
    ruff_label="ruff $ruff_version"
  fi
  # Ruff reads each file's settings from the nearest pyproject.toml or ruff.toml.
  check "$ruff_label check" "${ruff[@]}" check "${python_paths[@]}"
  check "$ruff_label format --check" "${ruff[@]}" format --check "${python_paths[@]}"
  if [ -f sdk/python/uv.lock ]; then
    # Both type checkers, each with the settings sdk/python/pyproject.toml gives it (E12): the package
    # and the examples, which use the API the way an application does.
    check 'mypy --strict (sdk/python)' in_dir sdk/python uv run --quiet --frozen mypy
    check 'pyright, strict (sdk/python)' in_dir sdk/python uv run --quiet --frozen pyright
  fi
fi

section 'TypeScript'
for dir in e2e sdk/typescript; do
  if [ ! -f "$dir/package.json" ]; then
    skip "$dir (not present yet)"
    continue
  fi
  if ! use_node; then
    fail "$dir: no suitable Node.js"
    continue
  fi
  if ! npm_install "$dir"; then
    fail "$dir: npm install"
    continue
  fi
  package_scripts=" $(in_dir "$dir" node -p 'Object.keys(require("./package.json").scripts ?? {}).join(" ")') "
  ran=0
  for script in lint typecheck; do
    case $package_scripts in
      *" $script "*)
        check "$dir: npm run $script" in_dir "$dir" npm run --silent "$script"
        ran=1
        ;;
    esac
  done
  if [ "$ran" -eq 0 ] && [ -f "$dir/tsconfig.json" ]; then
    check "$dir: tsc --noEmit" in_dir "$dir" npx --no-install tsc --noEmit -p .
  fi
done

section 'GitHub workflows'
if [ ! -d .github/workflows ]; then
  skip '.github/workflows (not present yet)'
elif command -v actionlint >/dev/null; then
  check 'actionlint' actionlint
elif command -v docker >/dev/null && docker info >/dev/null 2>&1; then
  check "actionlint ($actionlint_image)" docker run --rm -v "$root:/repo" -w /repo "$actionlint_image"
else
  skip 'actionlint: install it, or Docker, to lint the workflows'
fi

section 'The old name'
# Check tracked paths as well as text. Historical exceptions match a whole file,
# a directory prefix or an exact line in a particular file.
old_name=$(printf '%s' 'rip' 'resa')
old_name_hits() {
  {
    git ls-files -- ":(icase)*$old_name*" | sed 's/$/:0:old name in path/' || return 1
    git grep --no-color --no-column -nIi -e "$old_name" -- . ':!:scripts/old-name.allow' || test "$?" -eq 1
  } | awk -F: '
    FILENAME != "-" {
      if (/^#/ || !NF) next
      if (NF == 1 && /\/$/) dirs[$0] = 1
      else allowed[$0] = 1
      next
    }
    {
      text = substr($0, length($1) + length($2) + 3)
      if ($1 in allowed || ($1 ":" text) in allowed) next
      for (d in dirs) if (index($1, d) == 1) next
      print
      bad = 1
    }
    END { exit bad }
  ' scripts/old-name.allow -
}
check 'no old name outside scripts/old-name.allow' old_name_hits

echo
if [ "$failures" -gt 0 ]; then
  echo "lint: $failures check(s) failed" >&2
  exit 1
fi
echo 'lint: every check passed'
