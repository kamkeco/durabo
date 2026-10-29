#!/usr/bin/env bash
# Run the benchmark suite (bench/README.md), one benchmark at a time, then render the newest result
# of each as markdown.
#   scripts/bench.sh                      every benchmark: claims drain enqueue tick recovery wake
#   scripts/bench.sh claims tick          some of them
# Each benchmark takes the bench lock for its own run and releases it when it ends, so runs from
# other worktrees can go in between. A benchmark's own options come from RIPRESA_BENCH_<NAME>_ARGS:
#   RIPRESA_BENCH_CLAIMS_ARGS='--sizes 10000,100000' scripts/bench.sh claims
#
# Environment:
#   RIPRESA_BENCH_ADMIN_URL=<url>  the server (default: the durable dev server, 127.0.0.1:55442)
#   RIPRESA_BENCH_ENV=<name>       dev (default), ci or reference: recorded with every result
#   RIPRESA_BENCH_OUT=<dir>        where results go (default: bench/results)
set -euo pipefail

cd "$(dirname "$0")/.."
command -v uv >/dev/null || { echo 'uv is required: https://docs.astral.sh/uv/' >&2; exit 1; }

all='claims drain enqueue tick recovery wake'
names=${*:-$all}
for name in $names; do
  case " $all " in
    *" $name "*) ;;
    *) echo "unknown benchmark: $name (known: $all)" >&2; exit 2 ;;
  esac
done

for name in $names; do
  upper=$(printf '%s' "$name" | tr '[:lower:]' '[:upper:]')
  extra=$(printenv "RIPRESA_BENCH_${upper}_ARGS" || true)
  echo "== $name $extra" >&2
  # shellcheck disable=SC2086 # the extra options are meant to be split into words
  uv run --quiet --frozen --project bench python "bench/$name.py" $extra
done
uv run --quiet --frozen --project bench python bench/render.py
