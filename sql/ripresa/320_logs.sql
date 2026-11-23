-- Message logs (E22; contract section "Durable AI agents (E22)", design docs/design/agents.md 2.2).
-- A task has up to 16 named logs, each an append-only sequence of JSON entries at positions 0, 1,
-- 2, ... with no gap. Appends are lease-owned durable operations of kind log whose checkpoint holds
-- the positions they took ({"from", "count"}), never the values. continue_as_new and resume keep a
-- task's logs; retention and purge delete them with its history.
--
-- History members (E17's layout, 070_history.sql; docs/design/upgrades-and-history.md, B "History
-- tables are a list"): the entries are a rows member, the directory and the count head members. A
-- final transition moves them out of these tables into their finished twins' bucket partitions
-- (the heads whole with the task row, the entries within the move's bound, the rest by job 72),
-- Resume moves them back, the row-delete cursor and purge delete them in every place, the heads
-- only with the task row. So no foreign key names ripresa.tasks (the move deletes the task row
-- first), and every writer locks the task's active row first (log_append, lease-owned). Under the
-- lease the reads stay on these tables; an observer's read of a finished task reads both places.
--
-- Positions under the row lock: log_append takes the task row lock (lock_lease), then, in a later
-- statement, the log's greatest position plus one, and inserts ON CONFLICT DO NOTHING. Every append
-- of a task holds that lock until it commits, so under READ COMMITTED the later statement sees every
-- append committed before the lock was granted: positions are dense and commit in position order,
-- and every snapshot holds a prefix of each log. A REPEATABLE READ or SERIALIZABLE appender whose
-- snapshot predates another append conflicts with a position it can't see and raises 40001
-- (contract section 3, Snapshots). The log is never trimmed, so its own rows fence its positions.

-- One entry per row. value is a JSON value of the profile (1 MiB); run and seq name the append that
-- wrote it; created_at is that append's fence time.
create table ripresa.log_entries (
  task_id uuid not null,
  log text not null check (octet_length(log) between 1 and 255),
  position bigint not null check (position >= 0),
  run int not null check (run >= 1),
  seq int not null check (seq >= 0),
  value jsonb not null,
  created_at timestamptz not null,
  -- The row's stored size as the value profile measures it (E17: the move's bounds).
  stored_size int not null generated always as (octet_length(value::text)) stored,
  primary key (task_id, log, position)
);

-- The directory: one row per log a task holds, inserted by the log's first append.
create table ripresa.logs (
  task_id uuid not null,
  log text not null check (octet_length(log) between 1 and 255),
  -- A head carries no value (E17: its rows count in the move's row bound, never past it).
  stored_size int not null generated always as (0) stored,
  primary key (task_id, log)
);

-- The count's witness: the number of logs a task holds, one row per task that has one. A log's
-- first append adds one under this row's conflict rules, so a stale REPEATABLE READ snapshot can't
-- admit a seventeenth log (a count(*) over the directory could: the task row lock refreshes no
-- snapshot of the set of log names).
create table ripresa.log_counts (
  task_id uuid primary key,
  logs int not null check (logs between 1 and 16),
  stored_size int not null generated always as (0) stored
);

-- The members (070_history.sql): the entries by log and position, the oldest first; the directory
-- and the count as heads, which the move takes first and whole. Positions after E06's wait results
-- (40) and before attempts (90), which stay last.
select ripresa.history_add_member('ripresa.logs', 'finished_logs', '{log}', 'stored_size', 'head', 51);
select ripresa.history_add_member('ripresa.log_counts', 'finished_log_counts', '{logs}', 'stored_size', 'head', 52);
select ripresa.history_add_member('ripresa.log_entries', 'finished_log_entries', '{log,position}', 'stored_size', 'rows', 50);

-- Entries per log, a queue setting like max_task_messages (500_waits.sql), set the same way.
alter table ripresa.queues
  add column max_log_entries int not null default 100000
    check (max_log_entries between 1 and 10000000);

-- The engine writes log checkpoints itself (log_append); put_checkpoint still writes only steps.
alter table ripresa.checkpoints
  drop constraint checkpoints_kind_check,
  add constraint checkpoints_kind_check check (kind in (
    'step', 'sleep', 'wait', 'spawn', 'send', 'receive', 'patch', 'transaction', 'log'));

-- Logs per task.
create function ripresa.max_task_logs() returns int
language sql immutable parallel safe
as $$ select 16 $$;

-- A log checkpoint's value, {"from": <position>, "count": <1 to 100>} and nothing else: raises 22023
-- otherwise. check_checkpoint_value's log branch (850_patches.sql, the last replacement).
create function ripresa.check_log_checkpoint(p_field text, p_value jsonb) returns void
language plpgsql stable parallel safe
as $$
begin
  if jsonb_typeof(p_value) is distinct from 'object'
     or not (p_value ? 'from' and p_value ? 'count' and p_value - 'from' - 'count' = '{}'::jsonb) then
    perform ripresa.invalid(p_field, 'must be {"from": <position>, "count": <1 to 100>}');
  end if;
  perform ripresa.json_int(p_field || '.from', p_value -> 'from', 0, 9007199254740991);
  perform ripresa.json_int(p_field || '.count', p_value -> 'count', 1, 100);
end $$;

-- A log's name and its entries: a JSON array of 1 to 100 values of the profile, 8 MiB in all.
create function ripresa.check_log_entries(p_entries jsonb) returns int
language plpgsql stable parallel safe
as $$
declare
  v_n int;
  v_entry record;
begin
  if jsonb_typeof(p_entries) is distinct from 'array' then
    perform ripresa.invalid('entries', 'must be a JSON array of 1 to 100 values');
  end if;
  v_n := jsonb_array_length(p_entries);
  if v_n < 1 or v_n > 100 then
    perform ripresa.invalid('entries', 'must be a JSON array of 1 to 100 values');
  end if;
  if octet_length(p_entries::text) > 8388608 then
    perform ripresa.invalid('entries', 'must be at most 8388608 bytes as JSON text');
  end if;
  for v_entry in select e.value, e.n from jsonb_array_elements(p_entries) with ordinality as e (value, n) loop
    perform ripresa.check_json(format('entries[%s]', v_entry.n - 1), v_entry.value);
  end loop;
  return v_n;
end $$;

-- RP003, naming the bound in the error's CONSTRAINT field, where SDKs read it.
create function ripresa.log_bound(p_task_id uuid, p_bound text, p_max int) returns void
language plpgsql
as $$
begin
  raise exception 'task %: %', p_task_id,
    case p_bound when 'max_log_entries' then format('at most %s entries per log', p_max)
                 else format('at most %s logs per task', p_max) end
    using errcode = 'RP003', constraint = p_bound,
          hint = case p_bound when 'max_log_entries' then 'Raise the queue''s max_log_entries, or start another log.'
                 else 'Write to one of the task''s logs.' end;
end $$;

-- Appends p_entries to the task's log p_log as durable operation p_seq (kind log, named p_log).
-- Status: stored (the entries are at first_position .. first_position + count - 1), exists (p_seq
-- already holds this append: its stored positions, whatever entries the repeat sent; nothing is
-- appended again), conflict (p_seq holds another operation; positions NULL), quarantined (p_seq's
-- checkpoint is corrupt: the task is quarantined) or lease_lost. RP003 when the log would pass its
-- queue's max_log_entries (CONSTRAINT max_log_entries), or a new log would be the task's
-- seventeenth (max_task_logs); nothing is written.
create function ripresa_v1.log_append(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_seq int, p_log text, p_entries jsonb)
returns table (status text, first_position bigint, count int)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_lock record;
  v_now timestamptz;
  v_task ripresa.tasks;
  v_replay record;
  v_n int;
  v_next bigint;
  v_max int;
  v_written int;
begin
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  perform ripresa.check_seq(p_seq);
  perform ripresa.check_text('log', p_log, 255);
  v_n := ripresa.check_log_entries(p_entries);

  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  v_now := v_lock.o_now;
  if v_task.id is null then
    -- A repeat of the call that quarantined the task over a corrupt checkpoint gets that response
    -- again; the entries are hashed only when such a call ended the attempt.
    if exists (select 1 from ripresa.attempts as a
               where a.task_id = p_task_id and a.epoch = p_epoch and a.lease_token = p_lease_token
                 and a.operation = 'log_append') then
      status := (ripresa.recorded_response(p_task_id, p_epoch, p_lease_token, 'log_append',
        ripresa.request_hash(jsonb_build_array(p_seq, p_log, p_entries)))).o_status;
    end if;
    status := coalesce(status, 'lease_lost');
    return next;
    return;
  end if;
  v_replay := ripresa.replayed(p_task_id, p_seq, 'log', p_log);
  if v_replay.o_status = 'corrupt' then
    perform ripresa.quarantine_corrupt(v_task, v_replay.o_error, v_now, p_lease_token, 'log_append',
      ripresa.request_hash(jsonb_build_array(p_seq, p_log, p_entries)));
    status := 'quarantined';
    return next;
    return;
  end if;
  if v_replay.o_status = 'exists' then
    status := 'exists';
    first_position := (v_replay.o_value ->> 'from')::bigint;
    count := (v_replay.o_value ->> 'count')::int;
    return next;
    return;
  end if;
  if v_replay.o_status is not null then
    status := v_replay.o_status;
    return next;
    return;
  end if;

  -- The next position, in a statement after the lock's: the log's greatest plus one, one probe of
  -- the primary key from its end.
  v_next := coalesce((select e.position + 1 from ripresa.log_entries as e
                      where e.task_id = p_task_id and e.log = p_log
                      order by e.position desc limit 1), 0);
  -- The bound in force (review D2): under REPEATABLE READ or SERIALIZABLE queue_fresh raises 40001
  -- when a put_queue changed the queue since the snapshot or is changing it now.
  perform ripresa.queue_fresh(v_task.queue);
  v_max := (select q.max_log_entries from ripresa.queues as q where q.name = v_task.queue);
  if v_next + v_n > v_max then
    perform ripresa.log_bound(p_task_id, 'max_log_entries', v_max);
  end if;
  if v_next = 0 then
    -- The log's first append: its directory row, then one more on the task's count, unless the
    -- task already holds max_task_logs. A stale snapshot conflicts with a row it can't see on
    -- either insert (40001); READ COMMITTED's update acts on the count's latest version.
    insert into ripresa.logs as l (task_id, log) values (p_task_id, p_log)
    on conflict do nothing;
    get diagnostics v_written = row_count;
    if v_written = 1 then
      insert into ripresa.log_counts as c (task_id, logs) values (p_task_id, 1)
      on conflict (task_id) do update set logs = c.logs + 1 where c.logs < ripresa.max_task_logs();
      get diagnostics v_written = row_count;
      if v_written = 0 then
        perform ripresa.log_bound(p_task_id, 'max_task_logs', ripresa.max_task_logs());
      end if;
    end if;
  end if;
  insert into ripresa.log_entries (task_id, log, position, run, seq, value, created_at)
  select p_task_id, p_log, v_next + e.n - 1, v_task.run, p_seq, e.value, v_now
  from jsonb_array_elements(p_entries) with ordinality as e (value, n)
  on conflict do nothing;
  get diagnostics v_written = row_count;
  perform ripresa.assert_written('log_entries', v_written, v_n);
  perform ripresa.store_checkpoint(v_task, p_seq, 'log', p_log,
    jsonb_build_object('from', v_next, 'count', v_n), v_now);
  status := 'stored';
  first_position := v_next;
  count := v_n;
  return next;
end $$;

-- The reads' arguments.
create function ripresa.check_log_read(p_task_id uuid, p_log text, p_limit int) returns void
language plpgsql stable parallel safe
as $$
begin
  if p_task_id is null then
    perform ripresa.invalid('task_id', 'must not be null');
  end if;
  perform ripresa.check_text('log', p_log, 255);
  perform ripresa.check_int('limit', p_limit, 1, 1000);
end $$;

-- Where a log's entries are read (E17, P1, Read): a live task's are live (an agent's own reads, under
-- its lease, never open the finished tables); a finished one's are in its bucket's partitions of
-- finished_log_entries (a keep-move's source's too, while its batches run) and, while its move left
-- some pending (or it is in the overflow table), the live table, each row in one place. The reads
-- below compose them under the caller's one snapshot (STABLE), as checkpoints() does (310), the twin
-- through its parent: B, "Partitions and reads" (28 + 3P relation locks at most; tests/layout/reads).
-- PL/pgSQL, which keeps its plan: a SQL function with a FROM is planned afresh on every call before
-- PostgreSQL 18 (history_route, 070_history.sql).
create function ripresa.log_live(p_task_id uuid) returns boolean
language plpgsql stable
as $$
begin
  return (select t.id from ripresa.tasks as t where t.id = p_task_id) is not null;
end $$;

-- A log's next position, over the places p_live says: its greatest stored position plus one, or 0.
-- One probe of each place's key from the log's end.
create function ripresa.log_next(p_task_id uuid, p_log text, p_live boolean) returns bigint
language plpgsql stable
as $$
begin
  if p_live then
    return coalesce((select e.position + 1 from ripresa.log_entries as e
                     where e.task_id = p_task_id and e.log = p_log
                     order by e.position desc limit 1), 0);
  end if;
  return greatest(
    coalesce((select e.position + 1 from ripresa.log_entries as e
              where e.task_id = p_task_id and e.log = p_log
              order by e.position desc limit 1), 0),
    coalesce((select e.position + 1 from ripresa.finished_log_entries as e
              where e.task_id = p_task_id and e.log = p_log
              order by e.position desc limit 1), 0));
end $$;

-- A log's entries after position p_after, in position order, at most p_limit, over the places
-- p_live says: by keyset, a merge of each place's key in position order, without a sort.
create function ripresa.log_page(p_task_id uuid, p_log text, p_after bigint, p_limit int, p_live boolean)
returns table ("position" bigint, run int, seq int, value jsonb, created_at timestamptz)
language plpgsql stable
as $$
begin
  if p_live then
    return query
      select e.position, e.run, e.seq, e.value, e.created_at
      from ripresa.log_entries as e
      where e.task_id = p_task_id and e.log = p_log and e.position > p_after
      order by e.position
      limit p_limit;
    return;
  end if;
  return query
    select e.position, e.run, e.seq, e.value, e.created_at from (
      select e.position, e.run, e.seq, e.value, e.created_at
      from ripresa.log_entries as e
      where e.task_id = p_task_id and e.log = p_log and e.position > p_after
      union all
      select e.position, e.run, e.seq, e.value, e.created_at
      from ripresa.finished_log_entries as e
      where e.task_id = p_task_id and e.log = p_log and e.position > p_after
    ) as e
    order by e.position
    limit p_limit;
end $$;

-- A log's entries after position p_after, in position order, at most p_limit (1 to 1,000). Read
-- without a lease, by keyset on the primary key: every snapshot holds a prefix of the log, so a
-- reader that asks for the positions after its last neither skips nor repeats one. A finished
-- task's are read over both places (log_page), so they read the same before and after its move.
create function ripresa_v1.log_entries(
  p_task_id uuid, p_log text, p_after bigint default -1, p_limit int default 100)
returns table ("position" bigint, run int, seq int, value jsonb, created_at timestamptz)
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
begin
  perform ripresa.check_log_read(p_task_id, p_log, p_limit);
  perform ripresa.check_int('after', p_after, -1, 9007199254740991);
  return query
    select * from ripresa.log_page(p_task_id, p_log, p_after, p_limit, ripresa.log_live(p_task_id));
end $$;

-- A log's last p_limit entries (1 to 1,000), in position order. No lease. A log has no gap, so
-- they are the positions from its next one less p_limit: one probe of the primary key from the
-- log's end, then a forward keyset range, both in the calling statement's snapshot (a stable
-- function's), without sorting what it reads; a finished task's over both places (log_next,
-- log_page).
create function ripresa_v1.log_tail(p_task_id uuid, p_log text, p_limit int default 100)
returns table ("position" bigint, run int, seq int, value jsonb, created_at timestamptz)
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_live boolean;
  v_next bigint;
begin
  perform ripresa.check_log_read(p_task_id, p_log, p_limit);
  v_live := ripresa.log_live(p_task_id);
  v_next := ripresa.log_next(p_task_id, p_log, v_live);
  if v_next = 0 then
    return;
  end if;
  return query
    select * from ripresa.log_page(p_task_id, p_log, v_next - p_limit - 1, p_limit, v_live);
end $$;

-- A log's next position: 0 for an empty or unknown log. One probe of the primary key (a finished
-- task's, of each place: log_next). No lease.
create function ripresa_v1.log_head(p_task_id uuid, p_log text)
returns bigint
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
begin
  perform ripresa.check_log_read(p_task_id, p_log, 1);
  return ripresa.log_next(p_task_id, p_log, ripresa.log_live(p_task_id));
end $$;
