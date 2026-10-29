#!/usr/bin/env bash
# The benchmark regression gate (bench/README.md, "The CI regression gate"): a small, fast run of
# the steadiest numbers, checked against bench/gate-baseline.json. Exits 1 when one regressed.
#   scripts/bench-gate.sh                    measure and check
#   scripts/bench-gate.sh --write-baseline   measure and rewrite the baseline (commit it with the
#                                            change that moved the numbers)
# RIPRESA_BENCH_ADMIN_URL names the server: CI's PostgreSQL service, or by default the durable dev
# server at 127.0.0.1:55442, under the bench lock.
set -euo pipefail

cd "$(dirname "$0")/.."
command -v uv >/dev/null || { echo 'uv is required: https://docs.astral.sh/uv/' >&2; exit 1; }
exec uv run --quiet --frozen --project bench python bench/gate.py "$@"
