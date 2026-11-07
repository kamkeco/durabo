#!/usr/bin/env bash
# Build the Ripresa CLI as one executable file, with Node's single executable applications: the
# bundle `npm run build` makes in cli/ (dist/ripresa.cjs: the CLI, the TypeScript SDK's client
# parts, node-postgres and the engine's SQL) injected into a copy of this Node 24 binary.
#
#   scripts/build-cli.sh            cli/dist/ripresa
#   scripts/build-cli.sh --smoke    and run its smoke test: version, help, JSON output, and a usage
#                                   and a connection error with their exit codes and no stack trace
#
# CI runs it with --smoke, then the CLI's e2e tests against the executable
# (RIPRESA_CLI_BIN=cli/dist/ripresa scripts/e2e.sh tests/cli).
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
smoke=0
for arg in "$@"; do
  case "$arg" in
    --smoke) smoke=1 ;;
    *) echo "usage: scripts/build-cli.sh [--smoke]" >&2; exit 2 ;;
  esac
done

# The executable is a copy of the Node that builds it: Node 24, as scripts/e2e.sh picks it.
if ! node -e 'process.exit(Number(process.versions.node.split(".")[0]) === 24 ? 0 : 1)' 2>/dev/null; then
  nvm_dir=${NVM_DIR:-$HOME/.nvm}
  if [ -s "$nvm_dir/nvm.sh" ]; then
    # shellcheck disable=SC1091
    . "$nvm_dir/nvm.sh" >/dev/null
    nvm use --silent 24 >/dev/null || { echo "build-cli: Node 24 is required: nvm install 24" >&2; exit 1; }
  else
    echo "build-cli: Node 24 is required" >&2
    exit 1
  fi
fi

# Dependencies: the CLI's, and the SDK's (its types, for the typecheck in npm run build). npm writes
# node_modules/.package-lock.json only once an install completes.
for dir in "$root/sdk/typescript" "$root/cli"; do
  if [ ! -f "$dir/node_modules/.package-lock.json" ] || [ "$dir/package-lock.json" -nt "$dir/node_modules/.package-lock.json" ]; then
    (cd "$dir" && npm ci --no-audit --no-fund --silent)
  fi
done

cd "$root/cli"
npm run build --silent

out=dist/ripresa
blob=dist/ripresa.blob
# No code cache: V8's differs from one build to the next, so with it two builds of one commit
# differ, and the packages that carry the executable (the wheels, the image) aren't reproducible.
# Without it the executable is the Node binary plus the bundle, byte for byte.
cat >dist/sea-config.json <<EOF
{
  "main": "dist/ripresa.cjs",
  "output": "$blob",
  "disableExperimentalSEAWarning": true,
  "useSnapshot": false,
  "useCodeCache": false
}
EOF
node --experimental-sea-config dist/sea-config.json
rm -f "$out"
cp "$(command -v node)" "$out"
chmod u+w "$out"
fuse=NODE_SEA_FUSE_fce680ab2cc467b6e072b8b5df1996b2
case "$(uname -s)" in
  Darwin)
    codesign --remove-signature "$out"
    npx --no-install postject "$out" NODE_SEA_BLOB "$blob" --sentinel-fuse "$fuse" --macho-segment-name NODE_SEA >/dev/null
    codesign --sign - "$out"
    ;;
  Linux)
    npx --no-install postject "$out" NODE_SEA_BLOB "$blob" --sentinel-fuse "$fuse" >/dev/null
    ;;
  *)
    echo "build-cli: $(uname -s) isn't supported yet (Linux and macOS are)" >&2
    exit 1
    ;;
esac
rm -f "$blob" dist/sea-config.json
echo "built $root/cli/$out ($(du -h "$out" | cut -f1))"

[ "$smoke" = 1 ] || exit 0

# The smoke test runs the executable alone: no Node, no node_modules, no repository on its path.
fail() {
  echo "build-cli: smoke test failed: $1" >&2
  exit 1
}
bin="$root/cli/$out"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"
version=$(env -i HOME="$work" "$bin" version) || fail "version exited $?"
case "$version" in "ripresa "*"(protocol 1, "*) ;; *) fail "version printed: $version" ;; esac
env -i HOME="$work" "$bin" help >/dev/null || fail "help exited $?"
json=$(env -i HOME="$work" "$bin" version --json)
case "$json" in *'"engine_sources": "'*) ;; *) fail "version --json printed: $json" ;; esac
check_exit() {
  local want=$1
  shift
  local status=0
  env -i HOME="$work" "$bin" "$@" >"$work/out" 2>"$work/err" || status=$?
  [ "$status" = "$want" ] || fail "\`ripresa $*\` exited $status, not $want: $(cat "$work/err")"
  if grep -Eq '^\s+at .+[:(][0-9]+|node:internal' "$work/out" "$work/err"; then fail "\`ripresa $*\` printed a stack trace"; fi
  grep -q '^  fix: ' "$work/err" || fail "\`ripresa $*\` gave no fix"
}
check_exit 2 frobnicate
check_exit 2 tasks show not-a-uuid --url postgresql://nobody@127.0.0.1:1/none
check_exit 3 status --url postgresql://nobody@127.0.0.1:1/none
echo "smoke test passed: $version"
