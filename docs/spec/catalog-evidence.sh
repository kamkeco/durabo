#!/usr/bin/env bash
# Runs the invariant catalog (docs/spec/invariant-catalog.ts) against real engine installs: each
# legal workload must leave every query empty, and each injected corruption must make its query
# return rows, with no query raising. The evidence for the catalog's soundness claims
# (docs/spec/invariants.md, "Executable form").
#
#   docs/spec/catalog-evidence.sh [core-ref] [e06-ref] [control-ref] [flow-ref]
#
# Defaults: main (the engine core with the hot path, whose claim samples its times after each row
# lock), main again for E06's workload (merged in 7e510b7; name another ref to try an E06 change), and
# a870110, the engine core before the hot path merged, whose claim used
# the statement's start: the negative control of the claim race (invariants.md I4), and main for flow
# control's workload (E09; name another ref to try a flow-control change). Each ref's sql/ripresa/*.sql is installed, in lexical order and in one
# transaction, into a fresh database of its own, dropped at the end. Server: PGHOST, PGPORT, PGUSER,
# PGPASSWORD (default 127.0.0.1:55440, ripresa). Needs psql, node (to read the catalog) and git.
# CATALOG names another catalog file to run instead, such as an older revision's, to see which
# expectations it fails.
# Exit 0 when every expectation holds, the negative control's row included.
set -uo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)
core_ref=${1:-main}
e06_ref=${2:-main}
control_ref=${3:-a870110}
flow_ref=${4:-main}
export PGHOST=${PGHOST:-127.0.0.1} PGPORT=${PGPORT:-55440} PGUSER=${PGUSER:-ripresa}
export PGPASSWORD=${PGPASSWORD:-ripresa}
PSQL=${PSQL:-psql}
worker=00000000-0000-4000-8000-000000000001
caps='[{"task":"test","version":1}]'
work=$(mktemp -d)
dbs=()
bad=0

cleanup() {
  for d in ${dbs[@]+"${dbs[@]}"}; do "$PSQL" -X -q -d postgres -c "drop database if exists $d" >/dev/null 2>&1; done
  rm -rf "$work"
}
trap cleanup EXIT

# The catalog's queries, one file each (I1.1.sql, ...), and each entry's required tables.
node - "${CATALOG:-$root/docs/spec/invariant-catalog.ts}" "$work/q" <<'JS' || exit 2
const fs = require('fs');
const [src, out] = [fs.readFileSync(process.argv[2], 'utf8'), process.argv[3]];
fs.mkdirSync(out, { recursive: true });
const re = /id: '([^']+)'[\s\S]*?violations: ([\s\S]*?),\s*requires: (\[[^\]]*\])/g;
for (const m of src.matchAll(re)) {
  [...m[2].matchAll(/`([^`]+)`/g)].forEach((q, i) => fs.writeFileSync(`${out}/${m[1]}.${i + 1}.sql`, q[1]));
  fs.writeFileSync(`${out}/${m[1]}.requires`, [...m[3].matchAll(/'([^']+)'/g)].map(r => r[1]).join(' '));
}
JS

db=
layout=
sql() { "$PSQL" -X -q -At -v ON_ERROR_STOP=1 -d "$db" -c "$1"; }

# E17's history layout moves a finished task to ripresa.finished (or its overflow table) and its
# history to the members' twins. On an engine that has it, every query reads each relation with a
# finished place over both places, as the e2e harness does (overBothPlaces): through the temp views
# the invariants page creates first (its both-places sample), each created in the checking
# transaction.
awk '/^```sql \{data-test="both-places"\}/ { on = 1; next } on && /^```/ { exit } on' "$root/docs/spec/invariants.md" >"$work/views.sql"
[[ -s $work/views.sql ]] || { echo "no both-places sample in docs/spec/invariants.md"; exit 2; }
both_names=
rewrite() { if [[ -z $both_names ]]; then cat; else BOTH=$both_names perl -pe 's/(?<![\w.\$])ripresa\.($ENV{BOTH})\b/pg_temp.$1/g'; fi; }
# A read over both places on a layout engine, a plain read on any other.
both() { if [[ -n $layout ]]; then sql "$(cat "$work/views.sql") $(rewrite <<<"$1")"; else sql "$1"; fi; }
# Where the task's rows of a live table are now, for an injection to corrupt them in place: the live
# table, or once the task finished into a bucket, ripresa.finished (overflow: finished_overflow) and
# each member's twin.
place() { # live-table task
  local key=task_id; [[ $1 == tasks ]] && key=id
  if [[ -z $layout || $(sql "select exists (select from ripresa.$1 where $key = '$2')") == t ]]; then echo "ripresa.$1"
  elif [[ $1 == tasks ]]; then
    sql "select case when exists (select from ripresa.finished where id = '$2') then 'ripresa.finished' else 'ripresa.finished_overflow' end"
  else
    sql "select 'ripresa.' || w.relname from ripresa.history_tables h join pg_class l on l.oid = h.live join pg_class w on w.oid = h.twin where l.relname = '$1'"
  fi
}

# A database with ref's engine, and countall.sql: one count per query whose tables exist. Installed
# as a test install (ripresa.install_test, as the e2e harness does), so ripresa.fake_now is honoured
# (OI-8): the workloads that set it run on that clock reading.
install() { # name ref
  db=bspec_ev_${1}_$$
  dbs+=("$db")
  "$PSQL" -X -q -d postgres -c "create database $db" >/dev/null || exit 2
  local f
  {
    echo "select set_config('ripresa.install_test', 'on', true);"
    for f in $(git -C "$root" ls-tree --name-only "$2" sql/ripresa/ | grep '\.sql$' | sort); do
      git -C "$root" show "$2:$f"
    done
  } >"$work/$1.sql"
  "$PSQL" -X -q -v ON_ERROR_STOP=1 -1 -d "$db" -f "$work/$1.sql" >/dev/null 2>"$work/$1.err" \
    || { echo "install of $2 failed:"; cat "$work/$1.err"; exit 2; }
  layout=; both_names=
  if [[ $(sql "select to_regclass('ripresa.finished') is not null") == t ]]; then
    layout=1
    both_names=$(sql "select string_agg(n, '|') from (select 'tasks' as n union all select l.relname::text from ripresa.history_tables h join pg_class l on l.oid = h.live) as x")
    cp "$work/views.sql" "$work/$1.count.sql"
  else
    : >"$work/$1.count.sql"
  fi
  local q id t ok tables
  while IFS= read -r q; do
    id=$(basename "$q" .sql)
    ok=1
    read -ra tables <"$work/q/${id%.*}.requires"
    for t in ${tables[@]+"${tables[@]}"}; do
      [[ $(sql "select to_regclass('$t') is not null") == t ]] || ok=0
    done
    [[ $ok == 1 ]] && printf "select '%s=' || count(*) from (%s) q;\n" "$id" "$(rewrite <"$q")" >>"$work/$1.count.sql"
  done < <(printf '%s\n' "$work/q"/*.sql | sort -V)
  echo "== $2 ($(git -C "$root" rev-parse --short "$2")) as $db: $(grep -c "^select '" "$work/$1.count.sql") queries apply${layout:+, over both places (${both_names//|/, })}"
  count="$work/$1.count.sql"
}

# Runs every applicable query, after an optional injection, in one rolled-back transaction; each
# query in its own savepoint, so one that raises doesn't hide the others. Prints id=count lines.
counts() { # [injection sql]
  { echo '\set ON_ERROR_ROLLBACK on'; echo 'begin;'; [[ -n ${1:-} ]] && echo "$1;"; cat "$count"; echo 'rollback;'; } |
    "$PSQL" -X -q -At -d "$db" 2>&1
}

legal() { # label: every query returns nothing
  local out; out=$(counts)
  if grep -qv '=0$' <<<"$out"; then
    bad=$((bad + 1)); echo "  FAIL legal $1: $(grep -v '=0$' <<<"$out" | tr '\n' ' ')"
  else echo "  ok   legal $1: $(grep -c . <<<"$out") queries, no rows"; fi
}

inject() { # label check sql [implied]: check returns rows, and so does the check it implies, nothing raises
  local out n m; out=$(counts "$3")
  n=$(sed -n "s/^$2=//p" <<<"$out")
  m=1; [[ -z ${4:-} ]] || m=$(sed -n "s/^$4=//p" <<<"$out")
  if [[ -z $n || $n == 0 || -z $m || $m == 0 ]] || grep -qv '^[A-Za-z0-9]*\.[0-9]*=[0-9]*$' <<<"$out"; then
    bad=$((bad + 1)); echo "  FAIL inject $1: $2=${n:-?}${4:+, $4=${m:-?}} $(grep -v '^[A-Za-z0-9]*\.[0-9]*=[0-9]*$' <<<"$out" | head -3 | tr '\n' ' ')"
  else echo "  ok   inject $1: $2=$n, others ran: $(grep -v '=0$' <<<"$out" | grep -v "^$2=" | tr '\n' ' ')"; fi
}

enq() { local o=${2:-}; [[ -n $o ]] || o='{}'; sql "select task_id from ripresa_v1.enqueue('$1', 'test', '{}', '$o')"; }
# Whether the engine has E17's expire_at (I9 finds nothing on one without it: nothing to corrupt).
has_expire_at() { [[ $(sql "select count(*) from pg_attribute where attrelid = 'ripresa.tasks'::regclass and attname = 'expire_at' and not attisdropped") == 1 ]]; }
# Whether the engine has E18's metric deltas (M1 is skipped on one without them).
has_metric_deltas() { [[ $(sql "select count(*) from pg_class where oid = to_regclass('ripresa.metric_deltas')") == 1 ]]; }
# Whether the engine has E11's patched (I10 finds nothing on one without it: no patch to corrupt).
has_patched() { [[ $(sql "select count(*) from pg_proc where proname = 'patched' and pronamespace = 'ripresa_v1'::regnamespace") == 1 ]]; }
claim() { sql "select task_id || ' ' || epoch || ' ' || lease_token from ripresa_v1.claim('$worker', '$1', '$caps', 1, 30000)"; }
lease() { echo "'$1', $2, '$3'"; } # task epoch token, as SQL arguments

core_workload() {
  local t e k
  enq q >/dev/null; read -r t e k <<<"$(claim q)"
  sql "select status from ripresa_v1.put_checkpoint($(lease "$t" "$e" "$k"), 0, 'step', 'one', '{\"ok\": 1}')" >/dev/null
  legal running
  inject 'duplicate running attempt' I1.1 "insert into ripresa.attempts (task_id, epoch, worker_id, started_at, outcome) select task_id, epoch + 1, worker_id, started_at, 'running' from ripresa.attempts where task_id = '$t'"
  inject 'checkpoint of no attempt' I2.1 "update ripresa.checkpoints set epoch = 100 where task_id = '$t'"
  sql "select status from ripresa_v1.sleep($(lease "$t" "$e" "$k"), 1, 'nap', null, 0)" >/dev/null
  read -r t e k <<<"$(claim q)"
  sql "select status from ripresa_v1.put_checkpoint($(lease "$t" "$e" "$k"), 2, 'step', 'after', '{\"ok\": 2}')" >/dev/null
  sql "select ripresa_v1.complete($(lease "$t" "$e" "$k"), '1')" >/dev/null
  legal 'sleep, reclaim, complete'
  if has_expire_at; then
    inject 'final task without expire_at' I9.1 "update $(place tasks "$t") set expire_at = null where id = '$t'"
    inject 'expire_at before finished_at' I9.1 "update $(place tasks "$t") set expire_at = finished_at - interval '1 millisecond' where id = '$t'"
  fi
  if has_metric_deltas; then
    inject 'a delta lost' M1.1 "delete from ripresa.metric_deltas where id = (select max(id) from ripresa.metric_deltas where op = 'c')"
    inject 'a state changed without the trigger' M1.1 "set session_replication_role = replica; update $(place tasks "$t") set state = 'quarantined', error = '{}' where id = '$t'"
  fi
  # F11: a corrupt stored wake time is a violation row, and no query raises.
  local cp tk; cp=$(place checkpoints "$t"); tk=$(place tasks "$t")
  inject 'sleep wake_at not a timestamp' I4.4 "update $cp set value = '{\"wake_at\": \"not-a-timestamp\"}' where task_id = '$t' and kind = 'sleep'"
  inject 'sleep wake_at without a zone' I4.4 "update $cp set value = '{\"wake_at\": \"2026-10-29\"}' where task_id = '$t' and kind = 'sleep'"
  inject 'sleep value with another key' I4.4 "update $cp set value = value || '{\"x\": 1}' where task_id = '$t' and kind = 'sleep'"
  inject 'checkpoint of a later attempt before the wake' I4.2 "update $cp set value = jsonb_build_object('wake_at', ripresa.iso(clock_timestamp() + interval '1 hour')) where task_id = '$t' and kind = 'sleep'"
  inject 'success before the wake' I4.3 "update $tk set finished_at = clock_timestamp() - interval '1 day' where id = '$t'"
  enq r >/dev/null; read -r t e k <<<"$(claim r)"
  sql "select status from ripresa_v1.fail($(lease "$t" "$e" "$k"), '{\"type\": \"x\", \"message\": \"x\"}', false)" >/dev/null
  sql "select ripresa_v1.resume('$t')" >/dev/null
  read -r t e k <<<"$(claim r)"
  legal 'fail, resume, reclaim'
  if has_expire_at; then
    inject 'expire_at kept by a resumed task' I9.1 "update ripresa.tasks set expire_at = clock_timestamp() where id = '$t'"
  fi
  inject 'failures after resume' I5.2 "update ripresa.tasks set failures = 2 where id = '$t'"
  inject 'losses after resume' I5.2 "update ripresa.tasks set losses = 1 where id = '$t'"
  inject 'a resume that left reset_epoch behind' I5.2 "update ripresa.tasks set reset_epoch = 0 where id = '$t'"
  inject 'reset_epoch past the epoch' I5.2 "update ripresa.tasks set reset_epoch = epoch + 1 where id = '$t'"
  # A lease reaped after a cancellation request, before tick enforces it (one lease after the
  # request): the task ends cancelled and the loss isn't charged (contract section 2, expire), so
  # I5's check 2 doesn't count that lost attempt (found by the e2e suite's teardown check).
  local t0 t20 t31
  t0=$(sql "select ripresa.iso(clock_timestamp() + interval '2 days')")
  t20=$(sql "select ripresa.iso('$t0'::timestamptz + interval '20 seconds')")
  t31=$(sql "select ripresa.iso('$t0'::timestamptz + interval '31 seconds')")
  export PGOPTIONS="-c ripresa.fake_now=$t0"
  enq reap >/dev/null; read -r t e k <<<"$(claim reap)"
  export PGOPTIONS="-c ripresa.fake_now=$t20"
  sql "select ripresa_v1.cancel('$t')" >/dev/null
  export PGOPTIONS="-c ripresa.fake_now=$t31"
  sql "select next_due_at from ripresa_v1.tick()" >/dev/null
  unset PGOPTIONS
  if [[ $(both "select t.state || ' ' || t.failures || ' ' || t.losses || ' ' || a.outcome from ripresa.tasks t join ripresa.attempts a on a.task_id = t.id where t.id = '$t'") != 'cancelled 0 0 lost' ]]; then
    bad=$((bad + 1)); echo "  FAIL lease reaped after a cancel request: the task isn't cancelled, uncharged, its attempt lost"
  fi
  legal 'lease reaped after a cancel request'
  inject 'a reap after a cancel request charged' I5.2 "update $(place tasks "$t") set failures = 1 where id = '$t'"
  inject 'a reap after a cancel request charged a loss' I5.2 "update $(place tasks "$t") set losses = 1 where id = '$t'"
  # A plain lost lease (the recovery budget, revised OI-14): one loss, no failure, retried at once.
  export PGOPTIONS="-c ripresa.fake_now=$t0"
  enq lose '{"max_attempts": 1, "retry": {"kind": "none"}}' >/dev/null; read -r t e k <<<"$(claim lose)"
  export PGOPTIONS="-c ripresa.fake_now=$t31"
  sql "select next_due_at from ripresa_v1.tick()" >/dev/null
  unset PGOPTIONS
  if [[ $(sql "select state || ' ' || failures || ' ' || losses from ripresa.tasks where id = '$t'") != 'ready 0 1' ]]; then
    bad=$((bad + 1)); echo "  FAIL a lost lease: the task isn't ready again with one loss and no failure"
  fi
  legal 'a lost lease, retried'
  inject 'a lost lease charged as a failure' I5.2 "update ripresa.tasks set failures = 1, losses = 0 where id = '$t'"
  inject 'a runnable task past its recovery budget' I5.3 "update ripresa.tasks set max_losses = 1 where id = '$t'"
}

# Polls a query until it returns the expected value, for up to 10 s.
until_sql() { # query expected
  local i
  for ((i = 0; i < 100; i++)); do [[ $(sql "$1") == "$2" ]] && return 0; sleep 0.1; done
  return 1
}

# F5: a claim whose statement began before its task was due, and took the task after tick promoted
# it. The order comes from an advisory lock this script holds, not from sleeps: the claim's statement
# starts and waits on the lock; then the task is enqueued, becomes due and is promoted; only then is
# the lock released. Every step is checked, so the race can't pass without having happened.
claim_race() { # label expected(rows of I4.1) [word printed on success]
  local key=20261029 t='' n i why='' held
  held="select count(*) from pg_locks where locktype = 'advisory' and objid = $key
          and database = (select oid from pg_database where datname = current_database()) and granted ="
  rm -f "$work/hold" "$work/race.out"; mkfifo "$work/hold"
  "$PSQL" -X -q -At -d "$db" <"$work/hold" >/dev/null 2>&1 &
  exec 3>"$work/hold"
  echo "select pg_advisory_lock($key);" >&3
  until_sql "$held true" 1 || why='the script never took the lock'
  sql "with s as materialized (select pg_advisory_lock($key) as z) select c.task_id from s cross join lateral ripresa_v1.claim('$worker', 'race' || left(s.z::text, 0), '$caps', 1, 30000) c" >"$work/race.out" 2>&1 3>&- &
  [[ -n $why ]] || until_sql "$held false" 1 || why='the claim never waited on the lock'
  [[ -n $why ]] || t=$(enq race '{"delay_ms": 200}')
  [[ -n $why ]] || [[ $(sql "select a.query_start < t.run_at from pg_stat_activity a, ripresa.tasks t
      where t.id = '$t' and a.datname = current_database() and a.wait_event_type = 'Lock'
        and a.wait_event = 'advisory'") == t ]] || why="the claim's statement didn't begin before the task was due"
  [[ -n $why ]] || until_sql "select run_at <= clock_timestamp() from ripresa.tasks where id = '$t'" t \
    || why='the task never became due'
  if [[ -z $why ]]; then
    why='tick never promoted the task'
    for ((i = 0; i < 10; i++)); do
      sql "select next_due_at from ripresa_v1.tick()" >/dev/null
      [[ $(sql "select state from ripresa.tasks where id = '$t'") == ready ]] && { why=; break; }
      sleep 0.1
    done
  fi
  exec 3>&- # ends the script's session, which releases the lock (the claim mustn't inherit fd 3)
  wait
  [[ -n $why || $(cat "$work/race.out") == "$t" ]] || why="the claim returned '$(tr '\n' ' ' <"$work/race.out")', not the task"
  n=$(sed -n 's/^I4\.1=//p' <<<"$(counts)")
  if [[ -n $why ]]; then bad=$((bad + 1)); echo "  FAIL claim race $1: the race didn't happen: $why"
  elif [[ $n == "$2" ]]; then
    echo "  ${3:-ok}   claim race $1: the claim's statement began before the task was due, and took it after tick promoted it; I4.1=$n"
  else bad=$((bad + 1)); echo "  FAIL claim race $1: I4.1=$n, expected $2"; fi
}

e06_workload() {
  local t e k w p c m r fixed
  # A receive registered, then resolved by a send.
  w=$(enq wait); read -r t e k <<<"$(claim wait)"
  sql "select status from ripresa_v1.receive($(lease "$t" "$e" "$k"), 0, 'recv', 'topic')" >/dev/null
  legal 'open receive'
  inject 'wait of another epoch' I3.1 "update ripresa.waits set epoch = 99 where task_id = '$w'"
  inject 'queued message beside its receive' I3.2 "insert into ripresa.messages (task_id, topic, position, payload, sent_at) values ('$w', 'topic', 99, '1', clock_timestamp())"
  sql "select * from ripresa_v1.send(jsonb_build_object('task_id', '$w'::uuid), 'topic', '42')" >/dev/null
  legal 'receive resolved by send'
  # F3: provenance.
  inject 'resolver row made a step at another seq' I2r.1 "update ripresa.checkpoints set kind = 'step', seq = 999 where task_id = '$w'"
  inject 'resolver kind not the registering operation' I2r.1 "update ripresa.checkpoints set kind = 'wait' where task_id = '$w'"
  inject 'resolver row of another epoch' I2r.1 "update ripresa.checkpoints set epoch = 99 where task_id = '$w'"
  inject 'resolver row at a seq the registration did not name' I2r.1 "update ripresa.checkpoints set seq = 5 where task_id = '$w'"
  inject 'resolver row under a name the registration did not give' I2r.1 "update ripresa.checkpoints set name = 'other' where task_id = '$w'"
  inject 'null wait outcome' I3.3 "update ripresa.checkpoints set value = '{\"outcome\": null}' where task_id = '$w'"
  inject 'resolver row deleted' I3.4 "delete from ripresa.checkpoints where task_id = '$w'"
  # F6, B: the step at seq 1 commits before the receive at seq 0 registers.
  enq order >/dev/null; read -r t e k <<<"$(claim order)"
  sql "select status from ripresa_v1.put_checkpoint($(lease "$t" "$e" "$k"), 1, 'step', 'later', '{\"ok\": 1}')" >/dev/null
  sql "select status from ripresa_v1.receive($(lease "$t" "$e" "$k"), 0, 'recv', 'topic')" >/dev/null
  sql "select * from ripresa_v1.send(jsonb_build_object('task_id', '$t'::uuid), 'topic', '7')" >/dev/null
  legal 'seq 1 committed before receive 0, then resolved'
  # F6, A: drop and resume at one fixed clock reading.
  fixed=$(sql "select ripresa.iso(clock_timestamp() + interval '1 day')")
  export PGOPTIONS="-c ripresa.fake_now=$fixed"
  r=$(enq drop); read -r t e k <<<"$(claim drop)"
  sql "select status from ripresa_v1.receive($(lease "$t" "$e" "$k"), 0, 'recv', 'never')" >/dev/null
  sql "select ripresa.quarantine_row('$r', 'evidence', 'XX000', 'dropped', ripresa.fence_now())" >/dev/null
  sql "select ripresa_v1.resume('$r')" >/dev/null
  legal 'drop and resume at one clock reading'
  read -r t e k <<<"$(claim drop)"
  sql "select status from ripresa_v1.receive($(lease "$t" "$e" "$k"), 0, 'recv', 'never')" >/dev/null
  legal 're-registered after the resume, same reading'
  unset PGOPTIONS
  inject 'two unresolved registrations, one resume' I3.4 "delete from ripresa.waits where task_id = '$r'; update ripresa.tasks set state = 'ready' where id = '$r'"
  # Children: a parent waits on its child, which then completes.
  p=$(enq parent); read -r t e k <<<"$(claim parent)"
  c=$(sql "select child_id from ripresa_v1.spawn($(lease "$t" "$e" "$k"), 0, 'spawn', 'test', '{}', '{\"queue\": \"child\"}')")
  sql "select status from ripresa_v1.wait_tasks($(lease "$t" "$e" "$k"), 1, 'kids', array['$c']::uuid[])" >/dev/null
  legal 'open child wait'
  # With E17's expire_at, the final update carries it, so the layout's move (a trigger of its own)
  # takes the child out as a final transition does; only E06's wake is lost.
  local fin="finished_at = clock_timestamp()"; has_expire_at && fin="$fin, expire_at = clock_timestamp() + interval '1 day'"
  inject 'child finished, parent still waiting' I3.2 "alter table ripresa.tasks disable trigger tasks_wait; update ripresa.tasks set state = 'succeeded', $fin where id = '$c'"
  read -r t e k <<<"$(claim child)"
  sql "select ripresa_v1.complete($(lease "$t" "$e" "$k"), '\"done\"')" >/dev/null
  legal 'child wait resolved'
  inject 'child result row deleted' I3.5 "delete from ripresa.wait_results where task_id = '$p'"
  inject 'recorded child not a child' I3.5 "update ripresa.wait_results set child_id = '$w' where task_id = '$p'"
  inject 'recorded result unsafe number' I8w.1 "update ripresa.wait_results set result = '9007199254740992' where task_id = '$p'"
  inject 'recorded error malformed' I8w.2 "update ripresa.wait_results set error = '{}' where task_id = '$p'"
  # A first-wait: its one winner is recorded.
  p=$(enq parent1); read -r t e k <<<"$(claim parent1)"
  c=$(sql "select child_id from ripresa_v1.spawn($(lease "$t" "$e" "$k"), 0, 'spawn', 'test', '{}', '{\"queue\": \"child1\"}')")
  sql "select status from ripresa_v1.wait_tasks($(lease "$t" "$e" "$k"), 1, 'kids', array['$c']::uuid[], 'first')" >/dev/null
  read -r t e k <<<"$(claim child1)"
  sql "select ripresa_v1.complete($(lease "$t" "$e" "$k"), '\"done\"')" >/dev/null
  legal 'first-wait resolved'
  inject 'first-wait winner row deleted' I3.5 "delete from ripresa.wait_results where task_id = '$p'"
  inject 'first-wait outcome without its count' I3.5 "update ripresa.checkpoints set value = value #- '{value,count}' where task_id = '$p' and kind = 'wait'"
  # A queued message.
  m=$(enq mbox)
  sql "select * from ripresa_v1.send(jsonb_build_object('task_id', '$m'::uuid), 'news', '1')" >/dev/null
  legal 'queued message'
  inject 'queued payload unsafe number' I8w.1 "update ripresa.messages set payload = '9007199254740992' where task_id = '$m'"
  inject 'queued payload too deep for its envelope' I8w.1 "update ripresa.messages set payload = (repeat('[', 64) || '0' || repeat(']', 64))::jsonb where task_id = '$m'"
  # F6 addendum: continue_as_new after a failed attempt resets failures.
  r=$(enq can '{"retry": {"kind": "fixed", "delay_ms": 0}, "max_attempts": 5}'); read -r t e k <<<"$(claim can)"
  sql "select status from ripresa_v1.fail($(lease "$t" "$e" "$k"), '{\"type\": \"x\", \"message\": \"x\"}', true)" >/dev/null
  read -r t e k <<<"$(claim can)"
  sql "select status from ripresa_v1.continue_as_new($(lease "$t" "$e" "$k"), '{}')" >/dev/null
  legal 'retry, then continue_as_new'
  inject 'failures after continue_as_new' I5.2 "update ripresa.tasks set failures = 1 where id = '$r'"
  read -r t e k <<<"$(claim can)"
  sql "select status from ripresa_v1.fail($(lease "$t" "$e" "$k"), '{\"type\": \"x\", \"message\": \"x\"}', false)" >/dev/null
  sql "select ripresa_v1.resume('$r')" >/dev/null
  legal 'continue_as_new, fail, resume'
  inject 'failures above the count since the reset' I5.2 "update ripresa.tasks set failures = 2 where id = '$r'"
}

# E09: limits whose slots attempts take, keep through a sleep and a wait, and give back, and a limit
# lowered while its slots are held, so it owes one. Each I7 check gets a corruption of its own, and
# each that makes check 3 return rows makes check 1 return them too: check 1 implies check 3 (N2).
flow_workload() {
  local t e k t2 e2 k2 q
  sql "select * from ripresa_v1.put_queue('flow', '{\"max_running\": 2, \"max_running_per_key\": 1, \"keep_slots\": true, \"keep_slots_per_key\": true}')" >/dev/null
  enq flow '{"concurrency_key": "a"}' >/dev/null; read -r t e k <<<"$(claim flow)"
  enq flow '{"concurrency_key": "b"}' >/dev/null; read -r t2 e2 k2 <<<"$(claim flow)"
  enq flow '{"concurrency_key": "a"}' >/dev/null; claim flow >/dev/null
  legal 'two holders under a queue limit and two key limits, a third task held'
  q=$(sql "select id from ripresa.flow_keys where queue = 'flow' and key is null")
  inject 'a token too many' I7.1 "insert into ripresa.flow_free (key_id) values ($q)"
  inject 'a slot both a token and a holder' I7.1 "insert into ripresa.flow_free (key_id, slot) select key_id, slot from ripresa.flow_slots where key_id = $q and task_id = '$t'"
  inject 'a holder of another epoch' I7.2 "update ripresa.flow_slots set epoch = epoch + 1 where task_id = '$t'"
  inject 'a holder whose task is gone' I7.2 "update ripresa.flow_slots set task_id = '00000000-0000-4000-8000-0000000000ff' where task_id = '$t2'"
  inject 'a limit over-allocated' I7.3 "update ripresa.flow_keys set max_running = 1 where id = $q" I7.1
  sql "select status from ripresa_v1.sleep($(lease "$t" "$e" "$k"), 0, 'nap', null, 600000)" >/dev/null
  sql "select status from ripresa_v1.receive($(lease "$t2" "$e2" "$k2"), 0, 'recv', 'topic')" >/dev/null
  legal 'slots kept through a sleep and a wait'
  inject 'a kept slot of a task that ran again' I7.2 "update ripresa.attempts set outcome = 'succeeded' where task_id = '$t'"
  sql "select * from ripresa_v1.put_queue('flow', '{\"max_running\": 1, \"max_running_per_key\": 1, \"keep_slots\": true, \"keep_slots_per_key\": true}')" >/dev/null
  legal 'a limit lowered below its holders owes a slot'
  inject 'a debt forgotten' I7.3 "delete from ripresa.flow_owed where key_id = $q" I7.1
  sql "select * from ripresa_v1.send(jsonb_build_object('task_id', '$t2'::uuid), 'topic', '1')" >/dev/null
  read -r t2 e2 k2 <<<"$(claim flow)"
  sql "select ripresa_v1.complete($(lease "$t2" "$e2" "$k2"), '1')" >/dev/null
  legal 'a woken task takes its kept slot over, completes and pays the debt'
}

# E11: a run's patches (I10), on an engine that has patched: two patches around a step, then a
# corruption for each query (the first past the checkpoints CHECK, dropped in the rolled-back
# transaction).
e11_workload() {
  local t e k
  has_patched || { echo "  skip E11's patches: this engine has no patched"; return 0; }
  enq patch >/dev/null; read -r t e k <<<"$(claim patch)"
  sql "select status from ripresa_v1.patched($(lease "$t" "$e" "$k"), 0, 'p1')" >/dev/null
  sql "select status from ripresa_v1.put_checkpoint($(lease "$t" "$e" "$k"), 0, 'step', 'a', '{\"ok\": 0}')" >/dev/null
  sql "select status from ripresa_v1.patched($(lease "$t" "$e" "$k"), 1, 'p2')" >/dev/null
  legal 'two patches around a step'
  inject 'a patch at seq 0 or more' I10.1 "alter table ripresa.checkpoints drop constraint checkpoints_seq_check; update ripresa.checkpoints set seq = 5 where task_id = '$t' and seq = -2"
  inject 'a gap in the patches' I10.2 "update ripresa.checkpoints set seq = -3 where task_id = '$t' and seq = -2"
  inject 'a change id recorded twice' I10.3 "update ripresa.checkpoints set name = 'p1' where task_id = '$t' and seq = -2"
}

install core "$core_ref"
core_workload
e11_workload
claim_race "post-lock claim" 0
install e06 "$e06_ref"
core_workload
e06_workload
install flow "$flow_ref"
flow_workload
install control "$control_ref"
claim_race "statement-time claim (negative control)" 1 control

if [[ $bad -gt 0 ]]; then echo "catalog-evidence: $bad expectations failed"; exit 1; fi
echo "catalog-evidence: every expectation held"
