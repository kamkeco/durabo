#!/usr/bin/env bash
# Create (or update) the login role that processes reach PostgreSQL with through a transaction
# pooler, carrying the session settings Ripresa's SDKs need. A transaction pooler drops the startup
# options the SDKs send them in (PgBouncer: ignore_startup_parameters = extra_float_digits, options),
# so the role sets them instead, for the shortest lease of the workers that use it (core contract,
# "Poll-only mode"; sdk/python/README.md, "Behind PgBouncer"):
#   default_transaction_isolation       read committed
#   statement_timeout                   0.8 x lease / 3 (at least 200 ms; at most lease / 3)
#   idle_in_transaction_session_timeout 4 x statement_timeout, at least 10 s
# A worker or producer client that finds them missing refuses to start, naming them.
# For CI's PgBouncer job, the role is a superuser like the suite's own; the SQL is the operator's.
#   .github/scripts/pgbouncer-role.sh <admin-url> <role> <password> <shortest-lease-ms>
set -euo pipefail

admin=${1:?usage: pgbouncer-role.sh <admin-url> <role> <password> <shortest-lease-ms>}
role=${2:?role}
secret=${3:?password}
lease_ms=${4:?shortest lease in ms}

statement_ms=$((lease_ms * 8 / 30))
[ "$statement_ms" -ge 200 ] || statement_ms=200
idle_ms=$((statement_ms * 4))
[ "$idle_ms" -ge 10000 ] || idle_ms=10000

psql "$admin" -v ON_ERROR_STOP=1 -q -v role="$role" -v secret="$secret" \
  -v statement="${statement_ms}ms" -v idle="${idle_ms}ms" <<'SQL'
select format('create role %I login superuser', :'role')
  where not exists (select from pg_roles where rolname = :'role') \gexec
select format('alter role %I password %L', :'role', :'secret') \gexec
select format('alter role %I set default_transaction_isolation = %L', :'role', 'read committed') \gexec
select format('alter role %I set statement_timeout = %L', :'role', :'statement') \gexec
select format('alter role %I set idle_in_transaction_session_timeout = %L', :'role', :'idle') \gexec
SQL
echo "role $role: read committed, statement_timeout ${statement_ms}ms, idle_in_transaction_session_timeout ${idle_ms}ms (shortest lease ${lease_ms} ms)"
