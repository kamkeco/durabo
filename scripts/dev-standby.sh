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
# so. It creates one physical replication slot there before the backup starts: the shared server
# writes WAL fast and keeps few segments, so without a slot the backup's first segment is often gone
# before its stream asks for it, and a standby that falls behind can't catch up. Each start names
# its slot for itself, ripresa_dev_standby_<pid>_<random>, kept in the copy (dev-standby.slot, and
# primary_slot_name in postgresql.auto.conf). A slot keeps WAL on the primary for as long as it
# exists, so stop drops the copy's slot with the copy (a stopped standby must not hold the primary's
# WAL), and the next start takes a new copy.
# A start that fails or is interrupted (INT, TERM) undoes what it made (E11 engine round 1b review,
# B1, and round 1c's): it stops a standby it started, partly or wholly, drops its slot, removes the
# copy, and checks the slot is gone, failing loudly when it isn't (an active slot can't be dropped).
# It records its slot's name before it asks the primary for the slot, so the undo drops that name
# whether or not the request had returned when the signal came (the primary may have created the
# slot already); never another run's. Only a standby that answers pg_is_in_recovery() keeps them.
# An inactive ripresa_dev_standby slot of another run (a start in progress, or one cut off by
# SIGKILL) is reported by start and stop with the statement that drops it; neither drops it. One
# start at a time makes a copy: a second refuses while the first holds <dir>.lock.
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
# e2e/tests/versioning/dev-standby.e2e.ts runs it against a primary of its own.
set -euo pipefail

host=127.0.0.1
primary_port=${RIPRESA_DEV_PG_PORT:-55440}
port=${RIPRESA_DEV_STANDBY_PORT:-55441}
dir=${RIPRESA_DEV_STANDBY_DIR:-$HOME/.local/share/ripresa/dev-standby}
user=ripresa
slot=
lock=$dir.lock
export PGPASSWORD=${PGPASSWORD:-ripresa}
command=${1:-start}
bin=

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

# One statement on the primary.
primary() { "$bin/psql" -h "$host" -p "$primary_port" -U "$user" -d postgres -v ON_ERROR_STOP=1 -Atqc "$1"; }

running() { [ -f "$dir/postmaster.pid" ] && "$bin/pg_ctl" -D "$dir" status >/dev/null 2>&1; }

# What this run of start made, for undo: the lock, its slot (from just before it asked the primary
# for it), the copy, a standby it launched (pg_ctl start begun, so perhaps a postmaster), the
# command it is waiting for, and its log.
locked=false
reserved=false
made_copy=false
launched=false
child=
log=

# Runs a command in the background and waits for it. Bash runs a trap only once a foreground
# command has ended, so INT or TERM during a backup or a start would wait for it; this way undo
# runs at once and ends the command itself.
waited() {
  "$@" &
  child=$!
  local status=0
  wait "$child" || status=$?
  child=
  return "$status"
}

# The slot a copy streams from: its dev-standby.slot, else its primary_slot_name (a copy whose start
# was cut off before it wrote the file, or an older script's), only a name this script makes.
dir_slot() {
  local name=
  if [ -f "$dir/dev-standby.slot" ]; then
    name=$(cat "$dir/dev-standby.slot")
  elif [ -f "$dir/postgresql.auto.conf" ]; then
    name=$(sed -n "s/^primary_slot_name = '\(.*\)'\$/\1/p" "$dir/postgresql.auto.conf" | tail -n 1)
  fi
  if [[ $name =~ ^ripresa_dev_standby(_[a-z0-9_]+)?$ ]]; then
    echo "$name"
  fi
}

# Reports, and leaves, the inactive slots of other runs: another start's that hasn't begun its
# backup yet, or one cut off before its undo could run.
report_others() {
  local others name
  others=$(primary "select slot_name from pg_replication_slots where not active and (slot_name = 'ripresa_dev_standby' or slot_name like 'ripresa\_dev\_standby\_%') and slot_name <> '${slot:-}' order by slot_name" 2>/dev/null) || return 0
  for name in $others; do
    echo "dev-standby: the primary at $host:$primary_port has the inactive slot $name of another run (a start in progress, or one that was cut off), keeping its WAL; this run leaves it. Once no start is running, drop it: $bin/psql -h $host -p $primary_port -U $user -d postgres -c \"select pg_drop_replication_slot('$name')\"" >&2
  done
}

# One start at a time makes a copy in $dir: a second would remove the first's copy under it.
take_lock() {
  mkdir -p "$(dirname "$dir")"
  if ! mkdir "$lock" 2>/dev/null; then
    local holder
    holder=$(cat "$lock/pid" 2>/dev/null || true)
    if [ -z "$holder" ] || kill -0 "$holder" 2>/dev/null; then
      echo "dev-standby: another start (pid ${holder:-unknown}) is making the standby in $dir; this run leaves it (remove $lock if none is running)" >&2
      exit 1
    fi
    rm -rf "$lock"
    if ! mkdir "$lock" 2>/dev/null; then
      echo "dev-standby: another start took $lock; this run leaves it" >&2
      exit 1
    fi
  fi
  locked=true
  echo $$ >"$lock/pid"
}

release_lock() {
  if $locked; then
    rm -rf "$lock"
    locked=false
  fi
}

# Stops a postmaster running on the copy, at once: the copy is thrown away.
stop_copy() {
  if [ -f "$dir/postmaster.pid" ]; then
    "$bin/pg_ctl" -D "$dir" -m immediate -w -t 60 stop >/dev/null 2>&1 || true
  fi
}

# Drops the primary's slot $slot, its WAL with it, and checks it is gone. An active slot can't be
# dropped. With `owned` (this run reserved the name, so whatever streams from it is this run's: its
# copy, or a backup's WAL stream outliving pg_basebackup) a request still creating it is let finish,
# or ended after 2 s, so the slot can't appear after this looked; then the copy is stopped and the
# slot's walsender ended. Else it waits for the slot's user to let go. After 30 s it says what is
# left and fails: it never reports a slot dropped that isn't.
drop_slot() {
  local owned=${1:-} state=unknown creating i
  if [ -n "$owned" ]; then
    for i in $(seq 1 60); do
      creating=$(primary "select count(*) from pg_stat_activity where pid <> pg_backend_pid() and backend_type = 'client backend' and state = 'active' and query like '%' || '$slot' || '%'" 2>/dev/null) || break
      [ "$creating" != 0 ] || break
      if [ "$i" -gt 4 ]; then
        primary "select pg_terminate_backend(pid) from pg_stat_activity where pid <> pg_backend_pid() and backend_type = 'client backend' and query like '%' || '$slot' || '%'" >/dev/null 2>&1 || true
      fi
      sleep 0.5
    done
  fi
  for _ in $(seq 1 60); do
    state=$(primary "select coalesce((select case when active then 'active, pid ' || coalesce(active_pid::text, '?') else 'inactive' end from pg_replication_slots where slot_name = '$slot'), 'gone')" 2>/dev/null) || state='unknown: the primary did not answer'
    case $state in
      gone) return 0 ;;
      inactive)
        # It may turn active meanwhile: the next round looks again.
        primary "select pg_drop_replication_slot('$slot')" >/dev/null 2>&1 && continue
        ;;
      active*)
        if [ -n "$owned" ]; then
          stop_copy
          primary "select pg_terminate_backend(active_pid) from pg_replication_slots where slot_name = '$slot' and active" >/dev/null 2>&1 || true
        fi
        ;;
    esac
    sleep 0.5
  done
  echo "dev-standby: the replication slot $slot on $host:$primary_port is still there ($state), keeping the primary's WAL; drop it once nothing streams from it: select pg_drop_replication_slot('$slot')" >&2
  return 1
}

# start's EXIT trap: undoes what this run made, a standby it started first, then its slot, then the
# copy. Disarmed once the standby answers in recovery. Another INT or TERM doesn't cut it short.
undo() {
  local status=$?
  trap - EXIT
  trap '' INT TERM
  set +e
  if [ -n "$child" ]; then
    kill -TERM "$child" 2>/dev/null
    for _ in $(seq 1 40); do
      kill -0 "$child" 2>/dev/null || break
      sleep 0.25
    done
    kill -KILL "$child" 2>/dev/null
    wait "$child" 2>/dev/null
  fi
  if $launched; then
    stop_copy
  fi
  if $reserved; then
    if drop_slot owned; then
      echo "dev-standby: start failed or was interrupted; its slot $slot is gone from the primary" >&2
    else
      status=1
    fi
  fi
  if $made_copy; then
    rm -rf "$dir"
  fi
  release_lock
  if [ -n "$log" ]; then
    rm -f "$log"
  fi
  [ "$status" -ne 0 ] || status=1
  exit "$status"
}

start() {
  if running; then
    url
    return
  fi
  trap undo EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
  take_lock
  if [ ! -f "$dir/standby.signal" ]; then
    rm -rf "$dir"
    log=$(mktemp)
    report_others
    # The slot reserves WAL from now, before the backup's checkpoint (pg_basebackup -C would create
    # it only once the backup had begun, too late on a server that recycles segments within seconds).
    # Its name is this run's alone, recorded (reserved) before the request: the primary may create
    # the slot before psql returns, and a signal then must still find the name to drop.
    slot=ripresa_dev_standby_$$_$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')
    reserved=true
    if ! primary "select pg_create_physical_replication_slot('$slot', true)" >/dev/null 2>"$log"; then
      cat "$log" >&2
      exit 1
    fi
    made_copy=true
    if ! waited "$bin/pg_basebackup" -h "$host" -p "$primary_port" -U "$user" -D "$dir" -R -X stream -S "$slot" -c fast --no-sync 2>"$log"; then
      if grep -qiE 'pg_hba.conf entry for replication|replication connection|must be superuser or replication|max_wal_senders|wal_level' "$log"; then
        echo "dev-standby: the primary at $host:$primary_port refuses replication connections; this script doesn't change its configuration:" >&2
      else
        echo "dev-standby: pg_basebackup from $host:$primary_port failed:" >&2
      fi
      cat "$log" >&2
      exit 2
    fi
    echo "$slot" >"$dir/dev-standby.slot"
    # The standby's own port and log; everything else as the primary's copied configuration has it.
    {
      echo "# scripts/dev-standby.sh"
      echo "port = $port"
      echo "listen_addresses = '$host'"
      echo "hot_standby = on"
      echo "logging_collector = off"
    } >>"$dir/postgresql.auto.conf"
  fi
  launched=true
  if ! waited "$bin/pg_ctl" -D "$dir" -l "$dir/standby.log" -w -t 120 start >/dev/null; then
    echo "dev-standby: the standby didn't start on $host:$port; its log:" >&2
    tail -n 20 "$dir/standby.log" >&2 || true
    exit 1
  fi
  local recovering
  recovering=$("$bin/psql" -h "$host" -p "$port" -U "$user" -d postgres -Atc 'select pg_is_in_recovery()')
  if [ "$recovering" != t ]; then
    echo "dev-standby: the server at $host:$port isn't in recovery" >&2
    exit 1
  fi
  trap - EXIT INT TERM
  release_lock
  if [ -n "$log" ]; then
    rm -f "$log"
  fi
  url
}

# Stops the standby and drops the slot its copy names, never another; reports other runs' slots.
stop() {
  if running; then
    "$bin/pg_ctl" -D "$dir" -m fast -w stop >/dev/null
  fi
  local status=0
  slot=$(dir_slot)
  if [ -n "$slot" ]; then
    drop_slot || status=1
  fi
  rm -rf "$dir"
  report_others
  return "$status"
}

case "$command" in
  start | stop | rebuild | status) bin=$(bin_dir) ;;
esac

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
      "$bin/psql" -h "$host" -p "$port" -U "$user" -d postgres -Atc \
        "select 'replay lag: ' || coalesce((now() - pg_last_xact_replay_timestamp())::text, 'none yet')"
      slot=$(dir_slot)
      "$bin/psql" -h "$host" -p "$primary_port" -U "$user" -d postgres -Atc \
        "select 'WAL the primary keeps for $slot: ' || pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) from pg_replication_slots where slot_name = '$slot'"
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
