#!/usr/bin/env bash
# Build the documentation site (site/) with MkDocs and the Material theme, strictly and offline:
#   scripts/build-docs.sh              build into site/build
#   scripts/build-docs.sh <dir>        build into <dir>
# First it installs site/'s locked dependencies (uv sync --frozen: from uv's cache, or the package
# index when the cache lacks one). The build itself runs with uv offline and fetches nothing: no web
# fonts, no analytics, no remote assets. Any warning fails it (mkdocs build --strict): a broken link,
# a page missing from the nav, a docstring mkdocstrings can't read.
# Nothing is published: publishing waits for a decision (E21).
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
out=${1:-$root/site/build}
case $out in /*) ;; *) out=$PWD/$out ;; esac

cd "$root/site"
uv sync --frozen --quiet
# Material prints a banner about MkDocs 2 on every build; it isn't a warning of the build.
NO_MKDOCS_2_WARNING=1 UV_OFFLINE=1 uv run --frozen --offline --no-sync mkdocs build --strict --clean --site-dir "$out"
echo "docs: built into $out"
