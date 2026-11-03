#!/usr/bin/env bash
# A streaming hot standby of a CI service container (E11: drain_status' 25006 and the export on a
# standby, e2e/tests/versioning), as scripts/dev-standby.sh makes one of the dev database: a
# physical slot reserved first, then pg_basebackup -R streaming its WAL through it, then the copy
# started on a port of its own. It runs in a container of the same image on the host's network, so
# it reaches the service on 127.0.0.1. The service's pg_hba.conf gets one line for replication
# connections (the image allows only ordinary ones from outside), the one change made to it.
# Prints the URL for RIPRESA_E2E_STANDBY_URL. PRIMARY_PORT is the service's port on the host (5432).
#   .github/scripts/start-standby.sh <service container> <image> [port] [user]
set -euo pipefail

service=${1:?usage: start-standby.sh <service container> <image> [port] [user]}
image=${2:?usage: start-standby.sh <service container> <image> [port] [user]}
port=${3:-5433}
user=${4:-ripresa}
slot=ripresa_ci_standby
primary_port=${PRIMARY_PORT:-5432}

docker exec "$service" sh -c 'echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"'
docker exec "$service" psql -p "$primary_port" -U "$user" -d postgres -v ON_ERROR_STOP=1 -Atq \
  -c 'select pg_reload_conf()' \
  -c "select pg_create_physical_replication_slot('$slot', true)" >/dev/null

docker run -d --name ripresa-standby --network host --user postgres -e PGPASSWORD=ripresa \
  --entrypoint sh "$image" -c "
    set -e
    pg_basebackup -h 127.0.0.1 -p $primary_port -U $user -D /var/lib/postgresql/standby -R -X stream -S $slot -c fast --no-sync
    chmod 700 /var/lib/postgresql/standby
    exec postgres -D /var/lib/postgresql/standby -p $port -c listen_addresses=127.0.0.1 -c hot_standby=on
  " >/dev/null

for _ in $(seq 1 120); do
  if [ "$(docker exec ripresa-standby psql -h 127.0.0.1 -p "$port" -U "$user" -d postgres -Atc 'select pg_is_in_recovery()' 2>/dev/null || true)" = t ]; then
    echo "postgres://$user:ripresa@127.0.0.1:$port/postgres"
    exit 0
  fi
  if [ "$(docker inspect -f '{{.State.Running}}' ripresa-standby 2>/dev/null || true)" != true ]; then
    break
  fi
  sleep 1
done
echo "the standby didn't come up in recovery" >&2
docker logs --tail 50 ripresa-standby >&2
exit 1
