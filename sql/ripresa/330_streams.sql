-- Streams (E22; contract section "Durable AI agents (E22)", design docs/design/agents.md 2.3). A
-- task has one stream: chunks of JSON at positions 0, 1, 2, ... with no gap, continuing across runs,
-- appended by the lease holder (from inside a step's function: an append is lease-owned and fenced,
-- but takes no seq of its own, writes no checkpoint and isn't replayed), read from a cursor without
-- a lease, and kept as a ring of the queue's stream_keep newest chunks. continue_as_new and resume
-- keep a task's stream. Nothing cascades from the task row: retention and purge drain these tables
-- first (retention_rows, 430_tick_retention.sql), the chunks then the head.
--
-- Positions from the head: stream_append takes the task row lock (lock_lease), then, in a later
-- statement, its positions from the task's stream_heads row (an upsert adding the chunk count), and
-- inserts the chunks there with a plain INSERT. Every append of a task holds the row lock until it
-- commits, so under READ COMMITTED the head's update acts on the latest version: positions are
-- dense and commit in position order, and every snapshot holds a prefix of the positions still
-- stored. A REPEATABLE READ or SERIALIZABLE appender whose snapshot predates another append finds
-- the head updated since and raises 40001 (contract section 3, Snapshots), whether or not the ring
-- has deleted that append's chunks: the head is never trimmed, so it fences the positions the
-- chunks no longer can.

-- One row per task that ever streamed, created by its first append and never trimmed: the next
-- position. A table of its own, not a column of ripresa.tasks (every append would write a new
-- version of the engine's hottest row); next_position is in no index and the table leaves room on
-- its pages, so the update is HOT.
create table ripresa.stream_heads (
  task_id uuid primary key references ripresa.tasks (id),
  next_position bigint not null check (next_position >= 1)
) with (fillfactor = 50);

-- One chunk per row. (run, seq, epoch, try) is the chunk's stream identity: the call is (run, seq),
-- and (epoch, try) orders its tries. value is a JSON value of at most 64 KiB; created_at is the
-- append's fence time.
create table ripresa.stream_chunks (
  task_id uuid not null references ripresa.tasks (id),
  position bigint not null check (position >= 0),
  epoch bigint not null check (epoch >= 1),
  run int not null check (run >= 1),
  seq int not null check (seq >= 0),
  try int not null check (try >= 1),
  value jsonb not null,
  created_at timestamptz not null,
  primary key (task_id, position)
);

-- Watches (contract "Notifications" as E22 extends it): one row per watched task, until when a
-- reader asked for notifications of its appends, upserted by watch_stream with the greater until. A
-- hint, not history: no foreign key to tasks (E17's layout moves a finished task's rows out of
-- ripresa.tasks, which one would block), and nothing deletes it at the final transition (a finished
-- task can't append, so its watch notifies nothing); tick's stream_watches job deletes watches whose
-- until has passed, through the index on until.
create table ripresa.stream_watches (
  task_id uuid primary key,
  until timestamptz not null
);
create index stream_watches_until on ripresa.stream_watches (until, task_id);

-- The ring: chunks kept per stream, a queue setting like max_log_entries (320_logs.sql), set the
-- same way. An append deletes the chunks older than the newest stream_keep in its own transaction,
-- at most stream_trim_extra() of them beyond its own count, so that after the setting is lowered the
-- excess drains over the next appends instead of in one statement.
alter table ripresa.queues
  add column stream_keep int not null default 10000
    check (stream_keep between 1 and 1000000);

-- The chunks an append deletes at most beyond the ones it adds: 1,000.
create function ripresa.stream_trim_extra() returns int
language sql immutable parallel safe
as $$ select 1000 $$;

-- A task's stream channel: ripresa_stream_<the task's id as 32 hex digits>.
create function ripresa.stream_channel_name(p_task_id uuid) returns text
language sql immutable parallel safe
as $$ select 'ripresa_stream_' || replace(p_task_id::text, '-', '') $$;

-- Whether stream notifications go out for a queue now (the installation's alone for NULL): the
-- streams switch of ripresa.notify_settings, a column 610_notify_api.sql adds, both scopes on.
create function ripresa.streams_enabled(p_queue text) returns boolean
language plpgsql stable
as $$
begin
  return (select coalesce(bool_and(s.streams), true) from ripresa.notify_settings as s
          where s.scope = any (array['*', p_queue]));
end $$;

-- An append's chunks: a JSON array of 1 to 1,000 values, each of the profile and at most 64 KiB as
-- JSON text, 1 MiB in all. Raises 22023 otherwise; returns the count.
create function ripresa.check_stream_chunks(p_chunks jsonb) returns int
language plpgsql stable parallel safe
as $$
declare
  v_n int;
  v_chunk record;
begin
  if jsonb_typeof(p_chunks) is distinct from 'array' then
    perform ripresa.invalid('chunks', 'must be a JSON array of 1 to 1000 values');
  end if;
  v_n := jsonb_array_length(p_chunks);
  if v_n < 1 or v_n > 1000 then
    perform ripresa.invalid('chunks', 'must be a JSON array of 1 to 1000 values');
  end if;
  if octet_length(p_chunks::text) > 1048576 then
    perform ripresa.invalid('chunks', 'must be at most 1048576 bytes as JSON text');
  end if;
  for v_chunk in select c.value, c.n from jsonb_array_elements(p_chunks) with ordinality as c (value, n) loop
    perform ripresa.check_json(format('chunks[%s]', v_chunk.n - 1), v_chunk.value, 65536);
  end loop;
  return v_n;
end $$;

-- Appends p_chunks to the task's stream, as chunks of the call p_seq's try p_try (from 1, within
-- the attempt). Status: stored (the chunks are at first_position .. last_position) or lease_lost
-- (nothing written). In one transaction: lock_lease; the head's upsert, in a later statement; the
-- chunks, with a plain INSERT (the head never goes back, so a conflict is a bug and fails loudly);
-- the ring's trim; the watch probe, which notifies the task's channel (empty payload) while a watch's
-- until is after the append's fence time, the streams switches are on and PostgreSQL's notification
-- queue is below notify_queue_limit(). One primary-key probe when nobody watches.
create function ripresa_v1.stream_append(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_seq int, p_try int, p_chunks jsonb)
returns table (status text, first_position bigint, last_position bigint)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_lock record;
  v_now timestamptz;
  v_task ripresa.tasks;
  v_n int;
  v_first bigint;
  v_keep int;
  v_written int;
begin
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  perform ripresa.check_seq(p_seq);
  perform ripresa.check_int('try', p_try, 1, 2147483647);
  v_n := ripresa.check_stream_chunks(p_chunks);

  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  v_now := v_lock.o_now;
  if v_task.id is null then
    status := 'lease_lost';
    return next;
    return;
  end if;

  -- The positions, in a statement after the lock's: the head's latest version at READ COMMITTED;
  -- 40001 at REPEATABLE READ and SERIALIZABLE when another append updated it since the snapshot.
  insert into ripresa.stream_heads as h (task_id, next_position) values (p_task_id, v_n)
  on conflict (task_id) do update set next_position = h.next_position + v_n
  returning h.next_position - v_n into v_first;
  insert into ripresa.stream_chunks (task_id, position, epoch, run, seq, try, value, created_at)
  select p_task_id, v_first + c.n - 1, p_epoch, v_task.run, p_seq, p_try, c.value, v_now
  from jsonb_array_elements(p_chunks) with ordinality as c (value, n);
  get diagnostics v_written = row_count;
  perform ripresa.assert_written('stream_chunks', v_written, v_n);
  -- The ring: one range delete by key of the chunks older than the newest stream_keep, and older than
  -- the oldest stored (one probe of the key's head) plus this append's count plus
  -- stream_trim_extra(). Stored positions are dense (appends add them in order, the ring deletes the
  -- oldest), so the delete takes at most v_n + 1,000 rows: what its own chunks push out of a full
  -- ring, and, after the setting is lowered, 1,000 more of the excess, which the next appends drain.
  -- stream_read's first_position is the oldest stored meanwhile, so readers stay right.
  v_keep := (select q.stream_keep from ripresa.queues as q where q.name = v_task.queue);
  if v_first + v_n > v_keep then
    delete from ripresa.stream_chunks as c
    where c.task_id = p_task_id and c.position < v_first + v_n - v_keep
      and c.position < (select o.position from ripresa.stream_chunks as o
                        where o.task_id = p_task_id order by o.position limit 1)
                       + v_n + ripresa.stream_trim_extra();
  end if;
  -- The watch probe, in a statement after the lock's: at READ COMMITTED it sees every watch that
  -- committed before the lock was granted (watch_stream locks the task row FOR SHARE first).
  if (select w.until > v_now from ripresa.stream_watches as w where w.task_id = p_task_id)
     and ripresa.streams_enabled(v_task.queue)
     and pg_notification_queue_usage() < ripresa.notify_queue_limit() then
    perform pg_notify(ripresa.stream_channel_name(p_task_id), '');
  end if;
  status := 'stored';
  first_position := v_first;
  last_position := v_first + v_n - 1;
  return next;
end $$;

-- A stream's chunks after position p_after (-1 to 2^53 - 1), in position order, at most p_limit (1
-- to 1,000), each with its stream identity, and first_position, the oldest chunk still stored (the
-- same on every row): a reader whose cursor is behind it reports the gap cursor + 1 ..
-- first_position - 1, which the ring trimmed. Read without a lease, the page and first_position in
-- one statement, so from one snapshot: every snapshot holds a prefix of the positions still stored,
-- so a reader that asks for the positions after its last neither skips nor repeats one.
create function ripresa_v1.stream_read(p_task_id uuid, p_after bigint default -1, p_limit int default 100)
returns table ("position" bigint, run int, seq int, epoch bigint, try int, value jsonb,
               created_at timestamptz, first_position bigint)
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
begin
  if p_task_id is null then
    perform ripresa.invalid('task_id', 'must not be null');
  end if;
  perform ripresa.check_int('after', p_after, -1, 9007199254740991);
  perform ripresa.check_int('limit', p_limit, 1, 1000);
  return query
    select c.position, c.run, c.seq, c.epoch, c.try, c.value, c.created_at,
           (select o.position from ripresa.stream_chunks as o
            where o.task_id = p_task_id order by o.position limit 1)
    from ripresa.stream_chunks as c
    where c.task_id = p_task_id and c.position > p_after
    order by c.position
    limit p_limit;
end $$;

-- The channel to LISTEN on before watching a task's stream, and whether stream notifications are on
-- for its queue now (for an unknown task, for the installation).
create function ripresa_v1.stream_channel(p_task_id uuid)
returns table (channel text, enabled boolean)
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
begin
  if p_task_id is null then
    perform ripresa.invalid('task_id', 'must not be null');
  end if;
  return query
    select ripresa.stream_channel_name(p_task_id),
           ripresa.streams_enabled((select t.queue from ripresa.tasks as t where t.id = p_task_id));
end $$;

-- Asks for notifications of a task's appends for p_ms (1,000 to 600,000) from now: locks the task
-- row FOR SHARE, which waits for an append in flight, then records the watch until fence_now() plus
-- p_ms, or keeps a later one. A reader LISTENs on stream_channel and commits that, watches, then
-- reads from its cursor: an append that committed before the watch is in that read, and a later
-- one, whose lock waits for the watch's commit, reads the watch in a later statement and notifies
-- (at READ COMMITTED, the level SDKs append at; an appender whose REPEATABLE READ snapshot predates
-- the watch doesn't see it, and the reader's poll bounds the delay). Renewed every p_ms / 2.
-- Returns the task's state (a final one records nothing: a finished task appends nothing), or
-- not_found.
create function ripresa_v1.watch_stream(p_task_id uuid, p_ms int)
returns text
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_state text;
  v_until timestamptz;
begin
  if p_task_id is null then
    perform ripresa.invalid('task_id', 'must not be null');
  end if;
  perform ripresa.check_int('ms', p_ms, 1000, 600000);
  select t.state into v_state from ripresa.tasks as t where t.id = p_task_id for share;
  if not found then
    return 'not_found';
  end if;
  if v_state in ('succeeded', 'failed', 'cancelled') then
    return v_state;
  end if;
  v_until := ripresa.add_ms(ripresa.fence_now(), p_ms);
  insert into ripresa.stream_watches as w (task_id, until) values (p_task_id, v_until)
  on conflict (task_id) do update set until = excluded.until where w.until < excluded.until;
  return v_state;
end $$;

-- Job 100, stream_watches (contract section 8, E22's block): deletes the watches whose until has
-- passed. A watch is a hint that names no other row, so a batch touches only the watches it takes:
-- tick_batch_size() of them at most, from the head of stream_watches_until, FOR UPDATE SKIP LOCKED
-- (a watch_stream renewing one holds it; it's passed over and goes in a later tick), then deleted by
-- key. A delete can't raise a row's own error, so the job opens no exception scope, and it isn't in
-- tick_jobs(), whose names each keep a minimum share of scopes from the jobs before them: it runs
-- last, after retention, on one line of ripresa_v1.tick (490_tick_api.sql). It reads the index's
-- head first, which is its next due time: idle (nothing expired), that one probe is all it reads,
-- and the oldest due watch otherwise, its lag. This file comes before
-- the runner's types (400_tick.sql, 401_tick_run.sql), so the job holds its ripresa.tick_run in a
-- record, typed by tick_start's result when the job runs.
create function ripresa.stream_watches_next_due() returns timestamptz
language sql stable
as $$
  select w.until from ripresa.stream_watches as w order by w.until, w.task_id limit 1
$$;

create function ripresa.tick_stream_watches(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
set plan_cache_mode = force_generic_plan
as $$
declare
  v_run record;
  v_next timestamptz;
  v_ids uuid[];
  v_n int;
begin
  v_next := ripresa.stream_watches_next_due();
  if not ripresa.tick_lock(100) then
    return ripresa.tick_skipped(v_next);
  end if;
  v_run := ripresa.tick_start(100, 'stream_watches', p_subxacts, false, p_now, '{"deleted": 0}');
  if v_next is null or v_next > p_now then
    return ripresa.tick_report(v_run, v_next, null);
  end if;
  v_run.oldest := v_next;
  loop
    -- The first batch always runs, so the job gets its share of a tick (490_tick_api.sql).
    if v_run.batches > 0 and clock_timestamp() >= p_budget_end then
      v_run.more := true;
      exit;
    end if;
    v_ids := array(
      select w.task_id from ripresa.stream_watches as w
      where w.until <= p_now
      order by w.until, w.task_id
      limit ripresa.tick_batch_size()
      for update skip locked);
    exit when cardinality(v_ids) = 0;
    delete from ripresa.stream_watches as w
    where w.task_id = any (v_ids) and (select w.until <= p_now);
    get diagnostics v_n = row_count;
    v_run.counts := ripresa.tick_add_counts(v_run.counts, jsonb_build_object('deleted', v_n));
    v_run.batches := v_run.batches + 1;
    exit when cardinality(v_ids) < ripresa.tick_batch_size();
  end loop;
  return ripresa.tick_report(v_run, ripresa.stream_watches_next_due(), null);
end $$;
