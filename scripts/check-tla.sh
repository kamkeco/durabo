#!/usr/bin/env bash
# Model-check the TLA+ specifications in specs/ with TLC.
#
# Every correct model must check with no violation, and every deliberately
# broken variant must fail with exactly the violation it was built to show,
# so a model that has gone vacuous (checks nothing) fails this script too.
# Exits 0 only when both hold.
#
# TLC runs in Docker on a public JRE image, so no local Java is needed.
#
# Usage:
#   scripts/check-tla.sh                  # every check
#   scripts/check-tla.sh LeaseFencing ... # only the named configs
#
# Environment:
#   RIPRESA_TLC_IMAGE  JRE image (default eclipse-temurin:21-jre)
#   RIPRESA_TLC_LOCAL  1 to run the local `java` instead of Docker
#   TLA2TOOLS_URL      where to fetch tla2tools.jar when specs/.tools has none
#                      (the download must match the pinned SHA-256)
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
specs="$root/specs"
outdir="$specs/.out"
jar="$specs/.tools/tla2tools.jar"
# TLA+ Tools "2.0 2024-08-08" (TLC 2.19).
jar_sha256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
image=${RIPRESA_TLC_IMAGE:-eclipse-temurin:21-jre}
url=${TLA2TOOLS_URL:-https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar}

# config, module, expected outcome: "pass", the name of the invariant TLC
# must report violated, or "temporal" for a violated temporal property (each
# such config lists exactly one property).
checks=(
  "LeaseFencing            LeaseFencing pass"
  "LeaseFencingNoLock      LeaseFencing CheckpointsFenced"
  "LeaseFencingNoFence     LeaseFencing CheckpointsFenced"
  "WaitMailbox             WaitMailbox  pass"
  "WaitMailboxWaiterNoLock WaitMailbox  NoLostWakeup"
  "WaitMailboxSenderNoLock WaitMailbox  NoLostWakeup"
  "ChildCancel             ChildCancel  pass"
  "ChildCancelChildNoLock  ChildCancel  NoLostChildWakeup"
  "ChildCancelNoCascade    ChildCancel  temporal"
  "FlowSlots               FlowSlots    pass"
  "FlowSlotsNoKeyLock      FlowSlots    SlotsNeverOverAllocated"
  "FlowSlotsReapLeaks      FlowSlots    EligibleSlotFreedInPass"
)

sha256() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -d' ' -f1
  else shasum -a 256 "$1" | cut -d' ' -f1; fi
}

ensure_jar() {
  if [[ ! -f "$jar" ]]; then
    echo "check-tla: fetching tla2tools.jar from $url" >&2
    mkdir -p "$(dirname "$jar")"
    curl -fsSL -o "$jar.tmp" "$url"
    mv "$jar.tmp" "$jar"
  fi
  local got
  got=$(sha256 "$jar")
  if [[ "$got" != "$jar_sha256" ]]; then
    echo "check-tla: $jar has SHA-256 $got, expected $jar_sha256" >&2
    echo "check-tla: remove it, or put the pinned TLA+ Tools jar there" >&2
    exit 2
  fi
}

# -deadlock turns deadlock checking OFF: finished behaviours (every task
# terminal) have no successor by design. Liveness properties catch real stalls.
tlc_args=(-workers auto -deadlock)

run_tlc() { # module config
  local module=$1 config=$2
  if [[ "${RIPRESA_TLC_LOCAL:-0}" == 1 ]]; then
    (cd "$specs" && java -XX:+UseParallelGC -cp "$jar" tlc2.TLC "${tlc_args[@]}" \
      -metadir "$(mktemp -d)" -config "$config.cfg" "$module.tla")
  else
    docker run --rm -v "$specs":/specs:ro -w /specs "$image" \
      java -XX:+UseParallelGC -cp /specs/.tools/tla2tools.jar tlc2.TLC "${tlc_args[@]}" \
      -metadir "/tmp/tlc-$config" -config "$config.cfg" "$module.tla"
  fi
}

wanted() { # config: selected on the command line, or no selection
  [[ ${#selection[@]} -eq 0 ]] && return 0
  local c
  for c in "${selection[@]}"; do [[ "$c" == "$1" ]] && return 0; done
  return 1
}

main() {
  selection=("$@")
  if [[ "${RIPRESA_TLC_LOCAL:-0}" != 1 ]] && ! command -v docker >/dev/null 2>&1; then
    echo "check-tla: docker not found (or set RIPRESA_TLC_LOCAL=1 to use java)" >&2
    exit 2
  fi
  ensure_jar
  mkdir -p "$outdir"

  local bad=0 ran=0 entry config module expected out code secs states result start
  printf '%-24s %-24s %-7s %10s %6s\n' config expected result states secs
  for entry in "${checks[@]}"; do
    read -r config module expected <<<"$entry"
    wanted "$config" || continue
    ran=$((ran + 1))
    start=$(date +%s)
    set +e
    out=$(run_tlc "$module" "$config" 2>&1)
    code=$?
    set -e
    secs=$(( $(date +%s) - start ))
    printf '%s\n' "$out" >"$outdir/$config.out"
    states=$(printf '%s\n' "$out" | sed -n 's/.* \([0-9][0-9]*\) distinct states found.*/\1/p' | tail -1)
    case "$expected" in
      pass)
        if [[ $code -eq 0 ]] && grep -q "No error has been found" <<<"$out"; then
          result=ok; else result=FAILED; fi ;;
      temporal)
        if [[ $code -eq 13 ]] && grep -q "Temporal properties were violated" <<<"$out"; then
          result=caught; else result=MISSED; fi ;;
      *)
        if [[ $code -eq 12 ]] && grep -q "Invariant $expected is violated" <<<"$out"; then
          result=caught; else result=MISSED; fi ;;
    esac
    printf '%-24s %-24s %-7s %10s %6s\n' "$config" "$expected" "$result" "${states:-?}" "$secs"
    if [[ "$result" == FAILED || "$result" == MISSED ]]; then
      bad=$((bad + 1))
      echo "  TLC exit $code; output in specs/.out/$config.out:" >&2
      grep -E "Error|violated|Exception" "$outdir/$config.out" | head -5 | sed 's/^/    /' >&2 || true
    fi
  done

  if [[ $ran -eq 0 ]]; then
    echo "check-tla: no config matched: $*" >&2
    exit 2
  fi
  if [[ $bad -gt 0 ]]; then
    echo "check-tla: $bad of $ran checks failed" >&2
    exit 1
  fi
  echo "check-tla: all $ran checks behaved as expected"
}

main "$@"
