#!/usr/bin/env bash
# Make sure the shared development PostgreSQL that the e2e suite uses is there.
#
# Whatever answers at 127.0.0.1:$RIPRESA_DEV_PG_PORT (default 55440) is used, wherever it runs: a
# server installed on the machine, the ripresa-dev-pg container, anything else listening there.
# Only when nothing answers, and Docker is available, does this start the ripresa-dev-pg container
# (PostgreSQL 17, user and password ripresa); with neither, it says so and fails. One server serves
# every worktree: each test creates and drops its own database in it.
#
# With RIPRESA_TEST_ADMIN_URL set, the suite uses that server instead (CI's service containers,
# or your own PostgreSQL), so there is nothing to check or start and this script does nothing.
set -euo pipefail

if [ -n "${RIPRESA_TEST_ADMIN_URL:-}" ]; then
  exit 0
fi

name=ripresa-dev-pg
host=127.0.0.1
port=${RIPRESA_DEV_PG_PORT:-55440}
image=${RIPRESA_DEV_PG_IMAGE:-postgres:17-alpine}

# Something accepts connections there: use it. The e2e preflight checks it really is PostgreSQL.
if (exec 3<>"/dev/tcp/$host/$port") 2>/dev/null; then
  exit 0
fi

if ! command -v docker >/dev/null 2>&1 || ! docker info >/dev/null 2>&1; then
  echo "dev-postgres: nothing answers at $host:$port, and Docker isn't available to start $name there." >&2
  echo "              Start PostgreSQL 16+ on that port (user and password ripresa), or set RIPRESA_TEST_ADMIN_URL." >&2
  exit 1
fi

if [ "$(docker inspect -f '{{.State.Running}}' "$name" 2>/dev/null || true)" = true ]; then
  exit 0
fi
if docker inspect "$name" >/dev/null 2>&1; then
  docker start "$name" >/dev/null
else
  # Durability settings are off on purpose: this database only ever holds disposable test data.
  docker run -d --name "$name" --restart unless-stopped --memory 1536m \
    -p "$host:$port:5432" \
    -e POSTGRES_USER=ripresa -e POSTGRES_PASSWORD=ripresa -e POSTGRES_DB=ripresa \
    "$image" \
    -c shared_buffers=256MB -c max_connections=400 -c work_mem=4MB \
    -c fsync=off -c synchronous_commit=off -c full_page_writes=off >/dev/null
fi
for _ in $(seq 1 60); do
  if docker exec "$name" pg_isready -U ripresa -q 2>/dev/null; then
    exit 0
  fi
  sleep 0.5
done
echo "$name did not become ready" >&2
exit 1
