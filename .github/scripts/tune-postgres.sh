#!/usr/bin/env bash
# Give a CI service container the settings of the dev database (scripts/dev-postgres.sh): enough
# connections for parallel tests, and durability off because the data is disposable. Service
# containers can't take server flags, so this uses ALTER SYSTEM, then restarts the container.
#   .github/scripts/tune-postgres.sh <container> [user]
set -euo pipefail

container=${1:?usage: tune-postgres.sh <container> [user]}
user=${2:-durabo}

# The Python failure tests check translated server errors (FEHLER) on the Debian images.
docker exec "$container" sed -i 's/^# *de_DE\.UTF-8/de_DE.UTF-8/' /etc/locale.gen
docker exec "$container" locale-gen de_DE.UTF-8

docker exec "$container" psql -U "$user" -d postgres -v ON_ERROR_STOP=1 -q \
  -c 'ALTER SYSTEM SET max_connections = 400' \
  -c "ALTER SYSTEM SET shared_buffers = '256MB'" \
  -c "ALTER SYSTEM SET work_mem = '4MB'" \
  -c 'ALTER SYSTEM SET fsync = off' \
  -c 'ALTER SYSTEM SET synchronous_commit = off' \
  -c 'ALTER SYSTEM SET full_page_writes = off'
docker restart "$container" >/dev/null

for _ in $(seq 1 60); do
  if docker exec "$container" pg_isready -U "$user" -d postgres -q 2>/dev/null; then
    docker exec "$container" psql -U "$user" -d postgres -Atc \
      "SELECT version() || ', max_connections ' || current_setting('max_connections')"
    exit 0
  fi
  sleep 1
done
echo "PostgreSQL in container $container didn't come back after the restart" >&2
docker logs --tail 50 "$container" >&2
exit 1
