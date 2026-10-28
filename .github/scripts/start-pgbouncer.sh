#!/usr/bin/env bash
# Start PgBouncer in transaction mode on 127.0.0.1:6432, in front of the PostgreSQL on
# 127.0.0.1:<postgres-port>, for CI's PgBouncer job on an Ubuntu runner. Installs PgBouncer from apt
# when it's missing, and runs it as the current user. Every database name is passed through, so the
# e2e suite can create a database per test. Config and log: $RUNNER_TEMP/pgbouncer.
# PGBOUNCER_LISTEN_ADDR changes the listen address, for trying it out in a container.
#   .github/scripts/start-pgbouncer.sh [postgres-port] [user] [password]
set -euo pipefail

pg_port=${1:-5432}
user=${2:-ripresa}
password=${3:-ripresa}
dir=${RUNNER_TEMP:-/tmp}/pgbouncer
mkdir -p "$dir"

if ! command -v pgbouncer >/dev/null && [ ! -x /usr/sbin/pgbouncer ]; then
  sudo apt-get update -qq
  sudo apt-get install -y -qq --no-install-recommends pgbouncer >/dev/null
  # The package starts its own instance on port 6432.
  sudo systemctl stop pgbouncer 2>/dev/null || true
fi
pgbouncer=$(command -v pgbouncer || echo /usr/sbin/pgbouncer)

printf '"%s" "%s"\n' "$user" "$password" >"$dir/userlist.txt"
cat >"$dir/pgbouncer.ini" <<EOF
[databases]
* = host=127.0.0.1 port=$pg_port

[pgbouncer]
listen_addr = ${PGBOUNCER_LISTEN_ADDR:-127.0.0.1}
listen_port = 6432
unix_socket_dir =
auth_type = scram-sha-256
auth_file = $dir/userlist.txt
admin_users = $user
pool_mode = transaction
max_client_conn = 2000
default_pool_size = 20
; Stay below the server's max_connections (400, see tune-postgres.sh).
max_user_connections = 350
ignore_startup_parameters = extra_float_digits
logfile = $dir/pgbouncer.log
pidfile = $dir/pgbouncer.pid
EOF

"$pgbouncer" -d "$dir/pgbouncer.ini"
for _ in $(seq 1 30); do
  if PGPASSWORD=$password psql -h 127.0.0.1 -p 6432 -U "$user" -d postgres -Atqc 'SELECT 1' >/dev/null 2>&1; then
    echo "$("$pgbouncer" --version | head -n 1) is up on port 6432, in transaction mode"
    exit 0
  fi
  sleep 1
done
echo "PgBouncer didn't accept connections" >&2
cat "$dir/pgbouncer.log" >&2 || true
exit 1
