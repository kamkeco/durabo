#!/usr/bin/env bash
# A streaming hot standby of the shared development PostgreSQL (scripts/dev-postgres.sh), for the
# tests that need one: drain_status' 25006 and the export on a standby (e2e/tests/versioning).
#
#   scripts/dev-standby.sh [start|stop|status|url|rebuild]   (default: start)
#
# start copies the primary with pg_basebackup -R (a base backup that streams its WAL, then writes
# primary_conninfo, primary_slot_name and standby.signal) into a data directory under
# ~/.local/share/ripresa/, and starts it on a port of its own. It changes no setting of the primary,
# and no pg_hba.conf line: when the primary refuses replication connections, start stops and says
# so. It creates one physical replication slot there, ripresa_dev_standby, before the backup starts:
# the shared server writes WAL fast and keeps few segments, so without a slot the backup's first
# segment is often gone before its stream asks for it, and a standby that falls behind can't catch
# up. A slot keeps WAL on the primary for as long as it exists, so stop drops it with the standby's
# copy (a stopped standby must not hold the primary's WAL), and the next start takes a new copy.
# hot_standby_feedback stays off: the standby holds back nothing of the primary's vacuum, and a
# query the replay conflicts with is cancelled after max_standby_streaming_delay (30 s).
# Then point the tests at it:
#
#   export RIPRESA_E2E_STANDBY_URL=$(scripts/dev-standby.sh url)
#
# Settings: RIPRESA_DEV_PG_PORT (the primary, 55440), RIPRESA_DEV_STANDBY_PORT (55441),
# RIPRESA_DEV_STANDBY_DIR (~/.local/share/ripresa/dev-standby), RIPRESA_PG_BIN (the directory of
# pg_basebackup and pg_ctl, of the primary's major version; default: found on PATH, else Homebrew's
# postgresql@<major>). User and password ripresa, as on the primary.
set -euo pipefail

host=127.0.0.1
primary_port=${RIPRESA_DEV_PG_PORT:-55440}
port=${RIPRESA_DEV_STANDBY_PORT:-55441}
dir=${RIPRESA_DEV_STANDBY_DIR:-$HOME/.local/share/ripresa/dev-standby}
user=ripresa
slot=ripresa_dev_standby
export PGPASSWORD=${PGPASSWORD:-ripresa}
command=${1:-start}

url() { echo "postgres://$user:$PGPASSWORD@$host:$port/postgres"; }

# The binaries of the primary's major version: a standby must match it.
bin_dir() {
  if [ -n "${RIPRESA_PG_BIN:-}" ]; then
    echo "$RIPRESA_PG_BIN"
    return
  fi
  local psql major
  psql=$(command -v psql || echo /opt/homebrew/opt/postgresql@17/bin/psql)
  major=$("$psql" -h "$host" -p "$primary_port" -U "$user" -d postgres -Atc 'show server_version_num' | cut -c1-2)
  if [ -x "/opt/homebrew/opt/postgresql@$major/bin/pg_basebackup" ]; then
    echo "/opt/homebrew/opt/postgresql@$major/bin"
  elif [ -x "/usr/lib/postgresql/$major/bin/pg_basebackup" ]; then
    echo "/usr/lib/postgresql/$major/bin"
  else
    dirname "$(command -v pg_basebackup)"
  fi
}

running() { [ -f "$dir/postmaster.pid" ] && "$(bin_dir)/pg_ctl" -D "$dir" status >/dev/null 2>&1; }

start() {
  local bin
  bin=$(bin_dir)
  if running; then
    url
    return
  fi
  if [ ! -f "$dir/standby.signal" ]; then
    rm -rf "$dir"
    mkdir -p "$(dirname "$dir")"
    local log
    log=$(mktemp)
    drop_slot
    # The slot reserves WAL from now, before the backup's checkpoint (pg_basebackup -C would create
    # it only once the backup had begun, too late on a server that recycles segments within seconds).
    "$bin/psql" -h "$host" -p "$primary_port" -U "$user" -d postgres -Atqc \
      "select pg_create_physical_replication_slot('$slot', true)" >/dev/null
    if ! "$bin/pg_basebackup" -h "$host" -p "$primary_port" -U "$user" -D "$dir" -R -X stream -S "$slot" -c fast --no-sync 2>"$log"; then
      drop_slot
      if grep -qiE 'pg_hba.conf entry for replication|replication connection|must be superuser or replication|max_wal_senders|wal_level' "$log"; then
        echo "dev-standby: the primary at $host:$primary_port refuses replication connections; this script doesn't change its configuration:" >&2
      else
        echo "dev-standby: pg_basebackup from $host:$primary_port failed:" >&2
      fi
      cat "$log" >&2
      rm -f "$log"
      rm -rf "$dir"
      exit 2
    fi
    rm -f "$log"
    # The standby's own port and log; everything else as the primary's copied configuration has it.
    {
      echo "# scripts/dev-standby.sh"
      echo "port = $port"
      echo "listen_addresses = '$host'"
      echo "hot_standby = on"
      echo "logging_collector = off"
    } >>"$dir/postgresql.auto.conf"
  fi
  "$bin/pg_ctl" -D "$dir" -l "$dir/standby.log" -w -t 120 start >/dev/null
  local recovering
  recovering=$("$bin/psql" -h "$host" -p "$port" -U "$user" -d postgres -Atc 'select pg_is_in_recovery()')
  if [ "$recovering" != t ]; then
    echo "dev-standby: the server at $host:$port isn't in recovery" >&2
    exit 1
  fi
  url
}

# The primary's slot for this standby, if there is one; its WAL goes with it.
drop_slot() {
  "$(bin_dir)/psql" -h "$host" -p "$primary_port" -U "$user" -d postgres -Atqc \
    "select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_name = '$slot' and not active" >/dev/null
}

stop() {
  if running; then
    "$(bin_dir)/pg_ctl" -D "$dir" -m fast -w stop >/dev/null
  fi
  drop_slot
  rm -rf "$dir"
}

case "$command" in
  start) start ;;
  stop) stop ;;
  rebuild)
    stop
    start
    ;;
  status)
    if running; then
      echo "running at $host:$port ($dir)"
      "$(bin_dir)/psql" -h "$host" -p "$port" -U "$user" -d postgres -Atc \
        "select 'replay lag: ' || coalesce((now() - pg_last_xact_replay_timestamp())::text, 'none yet')"
      "$(bin_dir)/psql" -h "$host" -p "$primary_port" -U "$user" -d postgres -Atc \
        "select 'WAL the primary keeps for it: ' || pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) from pg_replication_slots where slot_name = '$slot'"
    else
      echo "not running ($dir)"
      exit 1
    fi
    ;;
  url) url ;;
  *)
    echo "usage: scripts/dev-standby.sh [start|stop|status|url|rebuild]" >&2
    exit 64
    ;;
esac
