#!/usr/bin/env bash
# Smoke-test one of the CLI's packages as a user installs it, away from the repository:
#
#   cli/packaging/smoke.sh npm <durabo-cli-*.tgz>       npm install --global into a scratch prefix
#   cli/packaging/smoke.sh wheel <durabo_cli-*.whl>     pip install into a scratch virtualenv
#   cli/packaging/smoke.sh image <image reference>       docker run
#
# Each runs `durabo version --json`, whose JSON must name the engine's sources. With DURABO_URL set
# it also runs `durabo migrate` and `durabo doctor --json` against that database: both must exit 0,
# with doctor's engine check ok. The database may be empty (migrate installs the engine) or hold this
# version's engine already. For the image, DURABO_URL must be reachable from the container, and
# DURABO_DOCKER_RUN_ARGS (by default --network host) go to docker run. The npm package needs Node 22
# or later on PATH; the wheel needs python3.
set -euo pipefail

kind=${1:-}
artifact=${2:-}
if [ -z "$kind" ] || [ -z "$artifact" ] || [ $# -ne 2 ]; then
  echo 'usage: cli/packaging/smoke.sh npm|wheel|image <package file or image reference>' >&2
  exit 2
fi
fail() {
  echo "smoke test ($kind) failed: $1" >&2
  exit 1
}
# version connects when a database is given: only migrate and doctor get it.
url=${DURABO_URL:-}
unset DURABO_URL
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
absolute() { echo "$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"; }

case $kind in
  npm)
    [ -f "$artifact" ] || fail "no such file: $artifact"
    npm install --global --prefix "$work/prefix" --offline --no-audit --no-fund --silent "$(absolute "$artifact")" ||
      fail 'npm install exited non-zero'
    run=("$work/prefix/bin/durabo")
    ;;
  wheel)
    [ -f "$artifact" ] || fail "no such file: $artifact"
    python3 -m venv "$work/venv"
    "$work/venv/bin/python" -m pip install --quiet --no-index --no-deps --disable-pip-version-check "$(absolute "$artifact")" ||
      fail 'pip install exited non-zero'
    run=("$work/venv/bin/durabo")
    # The module runs the same executable, for an environment whose scripts aren't on PATH.
    module=$(cd "$work" && "$work/venv/bin/python" -m durabo_cli version) || fail "python -m durabo_cli version exited $?"
    case $module in "durabo "*) ;; *) fail "python -m durabo_cli version printed: $module" ;; esac
    ;;
  image)
    extra=()
    read -r -a extra <<<"${DURABO_DOCKER_RUN_ARGS---network host}"
    run=(docker run --rm ${extra[@]+"${extra[@]}"} -e DURABO_URL "$artifact")
    ;;
  *)
    echo "smoke.sh: unknown package kind $kind (npm, wheel or image)" >&2
    exit 2
    ;;
esac

cd "$work"
json=$("${run[@]}" version --json) || fail "\`durabo version --json\` exited $?"
case $json in *'"engine_sources": "'*) ;; *) fail "\`durabo version --json\` printed: $json" ;; esac
echo "$kind: $(printf '%s' "$json" | tr -d '\n' | tr -s ' ')"

if [ -n "$url" ]; then
  DURABO_URL=$url "${run[@]}" migrate >"$work/migrate.out" 2>&1 || fail "\`durabo migrate\` exited $?: $(cat "$work/migrate.out")"
  status=0
  DURABO_URL=$url "${run[@]}" doctor --json >"$work/doctor.json" 2>"$work/doctor.err" || status=$?
  [ "$status" = 0 ] || fail "\`durabo doctor --json\` exited $status: $(cat "$work/doctor.json" "$work/doctor.err")"
  engine=$(python3 -c 'import json, sys; print({c["check"]: c["status"] for c in json.load(sys.stdin)["checks"]}.get("engine"))' <"$work/doctor.json")
  [ "$engine" = ok ] || fail "doctor's engine check is $engine: $(cat "$work/doctor.json")"
  echo "$kind: migrate and doctor passed"
fi
echo "smoke test ($kind) passed"
