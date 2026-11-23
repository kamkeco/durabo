-- The history layout, L2 (E17; docs/design/upgrades-and-history.md, B "The history layout" and its
-- "Recommendation", P1 to P3; adr/0010-history-layout.md).
--
-- ripresa.tasks and the live history tables hold the tasks that aren't final. A final transition
-- moves its task, and as much of its history as fits its bound, into the bucket that holds its
-- expire_at: one partition of ripresa.finished and of each member's finished twin, all partitioned
-- by bucket_at, so removing a bucket of history is a partition drop (P2). The rest of the history is
-- left pending and moved by tick's job 72 (P3). Resume moves a task and its history back.
--
-- This file holds the tables, the buckets' partitions and the move itself (P1). Nothing here names a
-- task with a foreign key: every writer of a member locks the task's active row first, and a
-- foreign key would refuse (or, cascading, take) the history a move leaves pending (P1, "No foreign
-- keys to ripresa.tasks").

-- The buckets. Row zero is the maintainer's record (its last run, B4); every other row is a bucket
-- [lo, hi) with an id of its own, never reused: a range needed again after a clock jump gets a new
-- bucket. A bucket goes open → closing → sealed → retiring → (emptied, without a maintainer) →
-- detached, and its row stays while its partitions do (P2). The marks are xids (P2): close_mark the
-- closing's, moved_mark the last move out of the bucket, retire_mark the retiring's.
create table ripresa.history_buckets (
  id bigint primary key check (id >= 0),
  lo timestamptz,
  hi timestamptz,
  state text not null check (state in (
    'maintainer', 'open', 'closing', 'sealed', 'retiring', 'emptied', 'detached')),
  close_mark xid8,
  moved_mark xid8,
  retire_mark xid8,
  -- The seal's horizon (P2, step 2; "Every result belongs to its bucket's generation"): the xid
  -- the barrier against close_mark took, recorded by the tick that took it when the barrier must
  -- wait, so the next tick resumes at the xid step (440_tick_buckets.sql, tick_seal).
  seal_horizon xid8,
  -- The keep scan's progress (P2, step 3; 440_tick_buckets.sql): the last task id of the sealed
  -- bucket the scan has asked the keep rule about, and whether it has asked about every one.
  keep_after uuid,
  keep_scanned boolean not null default false,
  -- The fallback's progress without a maintainer (B, "Without a maintainer"; 430_tick_retention.sql):
  -- the last task id of the retiring bucket the retention job has emptied up to.
  empty_after uuid,
  -- When it was marked retiring (440, on tick's clock): due for the maintainer's detach since then
  -- (history_status, 975).
  retired_at timestamptz,
  created_at timestamptz not null,
  -- Row zero: when the maintainer last ran (B4).
  maintained_at timestamptz,
  constraint history_buckets_zero check ((id = 0) = (state = 'maintainer')),
  constraint history_buckets_range check ((id = 0) = (lo is null) and (lo is null) = (hi is null) and lo < hi)
);
-- A final transition's lookup (P1, step 3): the open bucket holding expire_at, else the first open
-- one after it, by its end.
create index history_buckets_open on ripresa.history_buckets (hi) where state = 'open';
create sequence ripresa.history_bucket_ids as bigint start with 1 no cycle;
insert into ripresa.history_buckets (id, state, created_at) values (0, 'maintainer', clock_timestamp());

-- The bucket signal (P2, step 2): a closing takes nextval and writes it into the ack row, so a final
-- transition at REPEATABLE READ or SERIALIZABLE whose snapshot predates a closing sees the two
-- differ and raises 40001. CACHE 1, so every session reads the last value taken.
create sequence ripresa.bucket_signal as bigint cache 1 no cycle;
create table ripresa.bucket_ack (
  one boolean primary key default true check (one),
  signal bigint not null default 0
);
insert into ripresa.bucket_ack default values;

-- The history members (B, "History tables are a list, not a fixed set"): each live table, its
-- finished twin partitioned by bucket_at, its ordering key (moves go oldest first and resume where a
-- batch stopped), its stored-size column, and its kind (rows: many a task, moved within the bounds;
-- head: a few rows a task, moved whole with the task row). The move (P1), job 72, keep-moves, tick's
-- bucket job, the maintainer's detach, the row-delete cursor, purge and the readers iterate it
-- through ripresa.history_members(). A new member is ripresa.history_add_member: its twin, a
-- partition for each bucket that exists, its row.
create table ripresa.history_tables (
  live regclass primary key,
  twin regclass not null unique,
  order_key text[] not null check (cardinality(order_key) >= 1),
  size_column text not null,
  kind text not null check (kind in ('rows', 'head')),
  -- The order the move takes members in: heads first, then rows (P1, step 5).
  position int not null unique
);

-- The members in the order the move takes them: heads first, then rows, each by position.
create function ripresa.history_members()
returns table (live regclass, twin regclass, order_key text[], size_column text, kind text)
language sql stable
as $$
  select h.live, h.twin, h.order_key, h.size_column, h.kind
  from ripresa.history_tables as h
  order by h.kind = 'rows', h.position
$$;

-- ripresa.finished and the overflow table are made below, once the functions that make twins are.

-- The cursor's due list (B, "Retention per queue inside a bucket"; round 4, S1-R3): a row per
-- row_delete task, written by its final transition or keep-move and deleted with it.
create table ripresa.retention_due (
  expire_at timestamptz not null,
  task_id uuid not null,
  primary key (expire_at, task_id)
);

-- Moves under way (round 4, S1-R3; round 5, B1-R4): a row while a task has history pending (bucket
-- is the task's) or a keep-move's batches under way (from_bucket its source), written by the
-- transaction that leaves history behind, deleted by the batch that moves (or, for a task being
-- deleted, the cursor's batch that deletes) the last. Job 72 and the retiring's pin read it.
create table ripresa.history_moves (
  task_id uuid primary key,
  bucket bigint,
  from_bucket bigint
);
create index history_moves_bucket on ripresa.history_moves (bucket);
create index history_moves_from on ripresa.history_moves (from_bucket, task_id) where from_bucket is not null;

-- The owner's pin (round 5, B2-R4): a finished task in a bucket that owns a task or tree budget. Its
-- bucket doesn't retire while the row is there; the cursor's batch that deletes the task and its
-- budgets deletes it, Resume deletes it, a keep-move moves it.
create table ripresa.budget_owners (
  bucket bigint not null,
  task_id uuid not null,
  primary key (bucket, task_id)
);

-- The row-delete cursor (B, "The horizon"; round 4, B3-R3): one row. The cursor (expire_at, id), the
-- settled fence (the seek deletes nothing past it), the published fence with its mark (the
-- publishing transaction's xid) and the barrier's horizon, and the retention signal the publication
-- took, which a final transition at REPEATABLE READ or SERIALIZABLE compares with the sequence.
create table ripresa.retention_cursor (
  one boolean primary key default true check (one),
  cursor_expire_at timestamptz,
  cursor_id uuid,
  settled_fence timestamptz,
  published_fence timestamptz,
  mark xid8,
  horizon xid8,
  signal bigint not null default 0
);
insert into ripresa.retention_cursor default values;
create sequence ripresa.retention_signal as bigint cache 1 no cycle;

-- Tasks the cursor set aside or a transition registered (B, "The registration"), with when to look
-- again; the pass takes the due ones first, oldest first. backoff_ms: a kept or failing task's last
-- wait, which doubles from a minute to an hour (430_tick_retention.sql, retention_defer).
create table ripresa.retention_deferred (
  task_id uuid primary key,
  recheck_at timestamptz not null,
  backoff_ms int not null default 0
);
create index retention_deferred_due on ripresa.retention_deferred (recheck_at, task_id);

-- Final parents whose open children the cascade still has to cancel (E06), written by the final
-- transition of a task with cascade_pending, so the cascade job finds them without scanning the
-- partitions (B, "Recommendation"). Its row goes when the cascade is done or the task resumes.
create table ripresa.final_parents (
  task_id uuid primary key,
  finished_at timestamptz not null
);
create index final_parents_due on ripresa.final_parents (finished_at, task_id);

-- The check that no final row stays in ripresa.tasks (D; P1, B2 of round 3; review F9). Deferred:
-- every final transition sets its state on the active row first, so E06's, E07's, flow control's
-- and E18's triggers fire on that update as before, then moves the task out in the same
-- transaction, and the check runs at commit (or when the caller next sets constraints immediate;
-- each engine path that finishes sets it DEFERRED itself first, so a caller's SET CONSTRAINTS ALL
-- IMMEDIATE can't move it between the update and the move). It asks for the task's current row and
-- refuses only a final one, so a finish and a resume in one transaction pass (the row is ready
-- again). SECURITY DEFINER with a fixed search_path: a deferred trigger runs as whoever the session
-- is at commit, which needn't be able to read ripresa.tasks.
create function ripresa.tasks_final_moved() returns trigger
language plpgsql security definer set search_path = pg_catalog, pg_temp
as $$
begin
  if exists (select 1 from ripresa.tasks as t
             where t.id = new.id and t.state in ('succeeded', 'failed', 'cancelled')) then
    raise exception using errcode = '23514',
      message = format('task %s: a final task must leave ripresa.tasks in its transaction', new.id),
      constraint = 'tasks_final_moved';
  end if;
  return null;
end $$;

create constraint trigger tasks_final_moved after update of state on ripresa.tasks
deferrable initially deferred
for each row when (new.state in ('succeeded', 'failed', 'cancelled'))
execute function ripresa.tasks_final_moved();

-- The partition cap (B, "Partitions and reads", round 4): the largest P whose widest hot read path,
-- 29 + 3P relation locks, fits max_locks_per_transaction with 16 left for the rest of the caller's
-- transaction. 6 at the default 64, 27 at 128, 49 at 192.
create function ripresa.history_cap() returns int
language sql stable
as $$ select greatest((current_setting('max_locks_per_transaction')::int - 16 - 29) / 3, 3) $$;

-- The longest retention any queue has, or the default's (7 days) when that is longer: one probe of
-- the end of queues_retention (440), ORDER BY ... LIMIT 1 (rule g; tick's bucket job asks it every
-- call, and max() was planned on 15 and 16 as an aggregate over a full index-only scan of queues).
create function ripresa.history_longest_ms() returns bigint
language plpgsql stable
as $$
begin
  -- PL/pgSQL keeps the plan (history_attached, 440_tick_buckets.sql): a SQL function with a subquery
  -- is planned afresh on every call before PostgreSQL 18.
  return greatest(coalesce((select q.retention_ms from ripresa.queues as q where q.retention_ms is not null
                            order by q.retention_ms desc limit 1), 0), 604800000);
end $$;

-- The bucket width: a day, widened until the longest retention plus two buckets fits the cap (B,
-- "Recommendation"): 2 days for 7 days' retention at the default, 23 for 90.
create function ripresa.history_width() returns interval
language sql stable
as $$
  select make_interval(days => greatest(1, -floor(
    -ripresa.history_longest_ms()::numeric / 86400000 / (ripresa.history_cap() - 2))::int))
$$;

-- A finished table with only bucket_at, partitioned by it or not; history_mirror then adds every
-- column of its live table. Called by this file and history_add_member only, with a constant name.
create function ripresa.history_create_twin(p_twin text, p_partitioned boolean) returns void
language plpgsql
as $$
begin
  if p_partitioned then
    execute format('create table ripresa.%I (bucket_at timestamptz not null) partition by range (bucket_at)', p_twin);
  else
    execute format('create table ripresa.%I (bucket_at timestamptz not null)', p_twin);
  end if;
end $$;

-- A partition of p_twin for bucket p_bucket, named after the table and the bucket's id.
create function ripresa.history_create_partition(p_twin regclass, p_bucket bigint, p_lo timestamptz, p_hi timestamptz)
returns void
language plpgsql
as $$
declare
  v_name text := (select c.relname from pg_catalog.pg_class as c where c.oid = p_twin) || '_' || p_bucket;
  v_lo text := p_lo::text;
  v_hi text := p_hi::text;
begin
  execute format('create table ripresa.%I partition of %s for values from (%L) to (%L)', v_name, p_twin, v_lo, v_hi);
end $$;

-- Creates bucket [p_lo, p_hi): its row and a partition of ripresa.finished and of every member's
-- twin.
create function ripresa.history_create_bucket(p_lo timestamptz, p_hi timestamptz) returns bigint
language plpgsql
as $$
declare
  v_id bigint := nextval('ripresa.history_bucket_ids');
  v_twin regclass;
begin
  insert into ripresa.history_buckets (id, lo, hi, state, created_at)
  values (v_id, p_lo, p_hi, 'open', clock_timestamp());
  for v_twin in select 'ripresa.finished'::regclass union all select m.twin from ripresa.history_members() as m loop
    perform ripresa.history_create_partition(v_twin, v_id, p_lo, p_hi);
  end loop;
  return v_id;
end $$;

-- Buckets from the one holding p_now to the horizon, the longest retention plus two buckets (B,
-- "Recommendation"). The install makes them for its own day; tick's bucket job (B3) makes them
-- ahead from then on. A new bucket starts where the last one ends, or, after a jump of the clock
-- past every bucket, at p_now's bucket boundary (counted from the epoch in widths). Returns how
-- many it created.
-- p_cap, when given, stops it once that many buckets are attached. The install passes the partition
-- cap: counted from now, the horizon takes one bucket more than the width allows for when now falls
-- late in its bucket (7 at the default's cap of 6, past the middle of a 2-day bucket), and the
-- widest read path's locks would pass their bound; the buckets the cap leaves out are made by tick's
-- bucket job as the oldest retire, before they are reached ((cap - 1) widths exceed the longest
-- retention). Tests that move the clock past every bucket call it without a cap.
create function ripresa.history_ensure_buckets(p_now timestamptz, p_cap int default null) returns int
language plpgsql
as $$
declare
  v_width interval := ripresa.history_width();
  v_secs double precision := extract(epoch from v_width);
  v_until timestamptz;
  v_start timestamptz;
  v_made int := 0;
begin
  v_until := least(p_now + make_interval(secs => ripresa.history_longest_ms() / 1000.0) + 2 * v_width,
                   timestamptz '9999-12-31 00:00:00+00');
  v_start := greatest(
    (select max(b.hi) from ripresa.history_buckets as b where b.id > 0),
    timestamptz '1970-01-01 00:00:00+00' + make_interval(secs => floor(extract(epoch from p_now) / v_secs) * v_secs));
  while v_start < v_until
        and (p_cap is null
             or (select count(*) from ripresa.history_buckets as b where b.id > 0 and b.state <> 'detached') < p_cap) loop
    perform ripresa.history_create_bucket(v_start, v_start + v_width);
    v_start := v_start + v_width;
    v_made := v_made + 1;
  end loop;
  return v_made;
end $$;

-- Adds a history member (B, "History tables are a list"): its finished twin, the live table's
-- columns and bucket_at, partitioned by it, with one index, on (task_id, its ordering key); a
-- partition for every bucket that has them; its row. Generated and identity columns are copied as
-- plain ones: a moved row keeps what it had. An install or upgrade step calls it, with constants.
create function ripresa.history_add_member(
  p_live regclass, p_twin text, p_order_key text[], p_size_column text, p_kind text, p_position int)
returns void
language plpgsql
as $$
declare
  v_index text := p_twin || '_key';
  v_keys text := (select string_agg(format('%I', u.k), ', ' order by u.n)
                  from unnest(p_order_key) with ordinality as u(k, n));
  v_b record;
begin
  perform ripresa.history_create_twin(p_twin, true);
  insert into ripresa.history_tables (live, twin, order_key, size_column, kind, position)
  values (p_live, format('ripresa.%I', p_twin)::regclass, p_order_key, p_size_column, p_kind, p_position);
  perform ripresa.history_mirror();
  execute format('create index %I on ripresa.%I (task_id, %s)', v_index, p_twin, v_keys);
  for v_b in select b.id, b.lo, b.hi from ripresa.history_buckets as b
             where b.id > 0 and b.state <> 'detached' order by b.id loop
    perform ripresa.history_create_partition(format('ripresa.%I', p_twin)::regclass, v_b.id, v_b.lo, v_b.hi);
  end loop;
end $$;

-- Adds to ripresa.finished, the overflow table and every member's twin each column its live table
-- gained after the twin was made (an engine file after this one, or an upgrade's step), with its
-- type and default, NOT NULL where it has a default, as a plain column. Run by 990_finish.sql at
-- the end of every install and upgrade, so a twin holds every live column the move copies.
create function ripresa.history_mirror() returns int
language plpgsql
as $$
declare
  v_live regclass;
  v_twin regclass;
  v_name text;
  v_type text;
  v_default text;
  v_added int := 0;
begin
  for v_live, v_twin in
    select 'ripresa.tasks'::regclass, 'ripresa.finished'::regclass
    union all select 'ripresa.tasks'::regclass, 'ripresa.finished_overflow'::regclass
    union all select m.live, m.twin from ripresa.history_members() as m
  loop
    for v_name, v_type, v_default in
      select a.attname::text, pg_catalog.format_type(a.atttypid, a.atttypmod),
             case when d.adbin is null or a.attgenerated <> '' or a.attidentity <> '' then ''
                  when a.attnotnull then ' not null default ' || pg_catalog.pg_get_expr(d.adbin, d.adrelid)
                  else ' default ' || pg_catalog.pg_get_expr(d.adbin, d.adrelid) end
      from pg_catalog.pg_attribute as a
      left join pg_catalog.pg_attrdef as d on d.adrelid = a.attrelid and d.adnum = a.attnum
      where a.attrelid = v_live and a.attnum > 0 and not a.attisdropped
        and not exists (select 1 from pg_catalog.pg_attribute as t
                        where t.attrelid = v_twin and t.attname = a.attname and not t.attisdropped)
      order by a.attnum
    loop
      execute format('alter table %s add column %I %s%s', v_twin, v_name, v_type, v_default);
      v_added := v_added + 1;
    end loop;
  end loop;
  -- And the move's statements, for the columns and members there are now (B2, item 1).
  perform ripresa.history_compile();
  return v_added;
end $$;

-- Whether a twin lacks a column of its live table: a migration's step added one (a compatible
-- migration may: upgrades-and-history.md, "Compatible"), and history_mirror must run before the
-- step commits, else a task finishing after it moves without the column's value (the compiled
-- move names the old columns). migrate_done (973) and migration_finish (974) ask it, so a step
-- that adds nothing writes no catalog row for the mirror.
-- PL/pgSQL, so its body is bound when it runs: the finished tables come later in this file.
create function ripresa.history_mirror_due() returns boolean
language plpgsql stable
as $$
begin
  return exists (
    select 1
    from (select 'ripresa.tasks'::regclass as live, 'ripresa.finished'::regclass as twin
          union all select 'ripresa.tasks'::regclass, 'ripresa.finished_overflow'::regclass
          union all select m.live, m.twin from ripresa.history_members() as m) as p
    join pg_catalog.pg_attribute as a on a.attrelid = p.live and a.attnum > 0 and not a.attisdropped
    where not exists (select 1 from pg_catalog.pg_attribute as t
                      where t.attrelid = p.twin and t.attname = a.attname and not t.attisdropped));
end $$;

-- Finished tasks, partitioned by bucket_at (B, "Two timestamps"): the start of the bucket the task
-- is in when its expire_at lies before it (a transition routed past a closed bucket, a keep-move),
-- else expire_at, the contract's logical expiry, which retention, purge and the reservation's
-- countdown read. Beside the task's own columns (history_mirror): its bucket, row_delete (it leaves
-- by the row-delete cursor, not with its bucket: B, "Retention per queue inside a bucket"),
-- history_from (the source bucket of a keep-move whose batches are under way, P2 step 3); the
-- task's deleting and history_pending are its own columns. Only the id and parent_id indexes, the
-- read cap's footprint (B, "Partitions and reads").
select ripresa.history_create_twin('finished', true);
alter table ripresa.finished
  add column bucket bigint not null,
  add column row_delete boolean not null default false,
  add column history_from bigint;

-- Where a final transition goes when no bucket is open at or after its expire_at: the clock jumped
-- past every bucket tick created ahead, or the cap stopped tick creating them (P1, step 3). Never
-- dropped, only row-deleted; no history twins, so an overflow task's history stays in the live
-- tables (B, round 4). Its bucket is 0.
select ripresa.history_create_twin('finished_overflow', false);
alter table ripresa.finished_overflow
  add column bucket bigint not null default 0,
  add column row_delete boolean not null default false,
  add column history_from bigint;

-- Their columns, the indexes, the first members and the install's buckets follow the move's
-- functions below: history_mirror builds the move's statements (history_compile) each time it runs.

-- The move (P1). ------------------------------------------------------------------------------

-- A table's columns as a list for a statement: every column, or (p_insertable) those an INSERT may
-- name, without generated ones; each prefixed with p_prefix (a table's alias and a dot). In column
-- order, so a list of ripresa.tasks' columns read from a twin builds a ripresa.tasks row. Read only
-- by history_compile, at an install or upgrade: no final transition reads the catalog.
create function ripresa.history_columns(p_rel regclass, p_insertable boolean, p_prefix text default '') returns text
language sql stable
as $$
  select string_agg(p_prefix || format('%I', a.attname), ', ' order by a.attnum)
  from pg_catalog.pg_attribute as a
  where a.attrelid = p_rel and a.attnum > 0 and not a.attisdropped and (not p_insertable or a.attgenerated = '')
$$;

-- The transaction-local marker (P1, S2): the task the internal move code is moving and the bucket
-- it moves to (0: the overflow table), as '<id>@<bucket>', so the retention guard lets its delete
-- through once it finds the task's copy there (500_waits.sql), one partition's probe. Only
-- history_move_out and history_move_back set it; every public entry starts with it empty (SET
-- ripresa.moving TO '', 990_finish.sql).
create function ripresa.history_moving(p_id uuid, p_bucket_at timestamptz) returns void
language sql
as $$
  select set_config('ripresa.moving', case when p_id is null then '' else p_id::text || '@' || coalesce(
    ((extract(epoch from p_bucket_at) * 1000000)::bigint)::text, 'overflow') end, true)
$$;

-- At REPEATABLE READ or SERIALIZABLE, a final transition whose snapshot predates a closing (P2,
-- step 2) gets 40001; READ COMMITTED reads nothing.
create function ripresa.history_check_signal() returns void
language plpgsql
as $$
begin
  if current_setting('transaction_isolation') in ('repeatable read', 'serializable')
     and coalesce(pg_sequence_last_value('ripresa.bucket_signal'), 0) <> (select a.signal from ripresa.bucket_ack as a) then
    raise exception using errcode = '40001',
      message = 'a history bucket closed after this transaction''s snapshot: retry the transaction';
  end if;
end $$;

-- The bound of a final transition's move (P1, step 5): 1 MiB and 500 rows over every member.
create function ripresa.history_move_bytes() returns bigint language sql immutable as $$ select 1048576::bigint $$;
create function ripresa.history_move_rows_max() returns int language sql immutable as $$ select 500 $$;

-- The move's statements, built once (B2, item 1). Each names its tables and columns, so it is a
-- static statement PL/pgSQL plans once a session and caches: a final transition runs no EXECUTE and
-- reads no catalog. history_compile writes their bodies from ripresa.history_tables and the
-- catalog, at the end of history_mirror, so at every install and upgrade (990_finish.sql) and
-- whenever a member is added; the definitions below are what they are with no member, and keep
-- their signatures and privileges (the lock-down's: no role may call them).

-- A final task's members out of the live tables into bucket_at's partitions, members in order
-- (heads whole, then rows oldest first while the rows moved total at most p_bytes and p_rows: a
-- final transition's history_move_bytes and history_move_rows_max or less in a tick job's batch,
-- history_move_out; job 72's batch, history_job_rows); once a member leaves rows, the later ones
-- stay whole in the live tables (job 72 moves them in the same order), so nothing moves ahead of
-- what it belongs to. A rows member is read in its order only as far as the rows left plus one, the
-- probe past what moves that tells whether any is left (final review A3: never the whole member).
-- o_moved: the rows it moved; o_pending: whether any history stays pending; o_over: when the
-- first row a member has left is bigger than p_bytes alone, so no call with that budget moves it,
-- the member and the row's size (job 72 reports it: a row the value profile accepts is at most
-- 1 MiB and 64 KiB, final review A1). A member with no rows costs its statement's one index probe:
-- nothing is deleted or inserted, and no partition is opened. Its reads walk each member's primary
-- key, in its order, whatever the statistics (rule g): a final transition runs outside tick's
-- settings, and a table not yet analyzed would otherwise be sorted whole for the prefix.
create function ripresa.history_members_out(p_id uuid, p_bucket_at timestamptz, p_rows int, p_bytes bigint,
  out o_moved int, out o_pending boolean, out o_over text)
language plpgsql
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
as $$ begin o_moved := 0; o_pending := false; end $$;

-- How many live history rows task p_id has over every member, counted up to p_limit: one probe of
-- each member by task_id, which reads at most p_limit entries of it. A tick job's admission and its
-- move read it (history_move_writes, history_move_out).
create function ripresa.history_members_count(p_id uuid, p_limit int) returns int
language plpgsql
as $$ begin return 0; end $$;

-- How many rows task p_id has in the head members (E22's stream head, log directory and count: at
-- most 18), live: one probe of each head member by task_id. A tick job's admission reads it for a
-- unit whose history it keeps pending, since a head is never pending (B, "History tables are a
-- list": heads move whole with the task row), so the heads' writes are reserved even then.
create function ripresa.history_heads_count(p_id uuid) returns int
language plpgsql
as $$ begin return 0; end $$;

-- A resumed task's members back from its twins into the live tables, whatever the bound.
create function ripresa.history_members_back(p_id uuid) returns void
language plpgsql
as $$ begin end $$;

-- The task's row, as history_move_out read it, copied into its bucket's partition (bucket p_bucket
-- > 0) or the overflow table.
create function ripresa.history_task_out(p_task ripresa.tasks, p_bucket_at timestamptz, p_bucket bigint, p_row_delete boolean)
returns void
language plpgsql
as $$ begin end $$;

-- The finished row copied back into ripresa.tasks, with its final state, and deleted.
create function ripresa.history_task_back(p_id uuid, p_overflow boolean) returns void
language plpgsql
as $$ begin end $$;

-- A finished task as a ripresa.tasks row, locked (FOR UPDATE, or FOR SHARE when p_share), from
-- ripresa.finished or the overflow table; NULL when it is in neither. Its deleting and
-- history_pending are its own.
create function ripresa.history_locate(p_id uuid, p_share boolean, out o_task ripresa.tasks, out o_bucket bigint,
  out o_bucket_at timestamptz)
language plpgsql
as $$ begin end $$;

-- A finished task as a ripresa.tasks row, read without a lock (the operator reads': B2r, item 2),
-- with its bucket (0: the overflow table) and history_from; NULLs when it is in neither table.
create function ripresa.history_read(p_id uuid, out o_task ripresa.tasks, out o_bucket bigint, out o_from bigint)
language plpgsql stable
as $$ begin end $$;

-- A relation's name with its schema, whatever the search_path: the bodies history_compile writes
-- run under the caller's.
create function ripresa.history_name(p_rel regclass) returns text
language sql stable
as $$
  select format('%I.%I', n.nspname, c.relname)
  from pg_catalog.pg_class as c join pg_catalog.pg_namespace as n on n.oid = c.relnamespace
  where c.oid = p_rel
$$;

-- Writes the seven functions above for the members and columns there are now.
create function ripresa.history_compile() returns void
language plpgsql
as $$
declare
  v_m record;
  v_live text;
  v_twin text;
  v_cols text;
  v_from text;
  v_ins text;
  v_keys text;
  v_pk text;
  v_out text := '';
  v_back text := '';
  v_count text := '';
  v_heads text := '';
  v_body text;
begin
  for v_m in select m.live, m.twin, m.order_key, m.size_column, m.kind from ripresa.history_members() as m loop
    v_cols := ripresa.history_columns(v_m.live, false);
    v_from := ripresa.history_columns(v_m.live, false, 'm.');
    v_ins := ripresa.history_columns(v_m.live, true);
    v_keys := (select string_agg(format('x.%I', u.k), ', ' order by u.n) from unnest(v_m.order_key) with ordinality as u(k, n));
    v_live := ripresa.history_name(v_m.live);
    v_twin := ripresa.history_name(v_m.twin);
    -- In a tick job's slice (ripresa.move_allowance is a count: history_move_out) and in claim's
    -- deadline transition (ripresa.move_nowait is 'on': 200_claim.sql) the move never waits
    -- (contract section 8, rule c): it first takes, with SKIP LOCKED, the member's rows it
    -- may move (the first p_rows in its order, a superset of what the bounds let it take), and if
    -- any is held elsewhere it moves none of them and leaves the member and the later ones pending
    -- for job 72, as a bound does (o_pending: one row, which the move's reservation covers, since
    -- at least one row it reserved two for stays behind). A lock that follows a concurrent update
    -- returns a version at another ctid, so it counts as held too.
    v_out := v_out || format($b$
  if not v_pending and v_nowait and v_rows > 0 then
    v_lock := (select count(*)::int from (select 1 from %2$s as x where x.task_id = p_id order by %3$s limit v_rows) as c);
    if v_lock > 0 and (select count(*)::int from (
         select 1 from (select x.ctid as c from %2$s as x where x.task_id = p_id order by %3$s limit v_rows) as r
         join %2$s as l on l.ctid = r.c and l.task_id = p_id for update of l skip locked) as k) < v_lock then
      v_pending := true;
    end if;
  end if;
  if not v_pending then%4$s
    v_bytes := v_bytes - v_b;
    v_rows := v_rows - v_n;
    v_pending := v_had > v_n;
  end if;$b$,
      v_m.size_column, v_live, v_keys,
      -- A head moves whole (at most 18 rows a task). A rows member is read in its order, before the
      -- window, only as far as the rows left plus one (final review A3): what may move and the one
      -- probe past it, which says whether any is left; its first row's size is the running sum
      -- there, for o_over. The heads count against the rows, so a budget the heads spent is below
      -- zero (a held unit's 0, or a small allowance): it reads that one probe and moves nothing.
      case when v_m.kind = 'rows' then format($s$
    with r as (select x.ctid as c, sum(x.%1$I) over w as s, row_number() over w as n
               from %2$s as x where x.task_id = p_id
               window w as (order by %3$s rows between unbounded preceding and current row)
               order by %3$s limit greatest(v_rows, 0) + 1),
         m as (delete from %2$s as l using r where l.ctid = r.c and r.s <= v_bytes and r.n <= v_rows returning l.*),
         i as (insert into %4$s (%5$s, bucket_at) select %6$s, p_bucket_at from m returning %1$I as z)
    select (select count(*) from i)::int, (select coalesce(sum(i.z), 0) from i)::bigint, (select count(*) from r)::int,
           (select r.s from r where r.n = 1)
    into v_n, v_b, v_had, v_first;
    if v_n = 0 and v_had > 0 and v_rows > 0 and v_first > p_bytes then
      o_over := 'a ' || %7$L || ' row of ' || v_first || ' bytes';
    end if;$s$, v_m.size_column, v_live, v_keys, v_twin, v_cols, v_from, v_live)
      else format($s$
    with r as (select x.ctid as c from %2$s as x where x.task_id = p_id),
         m as (delete from %2$s as l using r where l.ctid = r.c returning l.*),
         i as (insert into %3$s (%4$s, bucket_at) select %5$s, p_bucket_at from m returning %1$I as z)
    select (select count(*) from i)::int, (select coalesce(sum(i.z), 0) from i)::bigint, (select count(*) from r)::int
    into v_n, v_b, v_had;$s$, v_m.size_column, v_live, v_twin, v_cols, v_from) end);
    v_back := v_back || format($b$
  with m as (delete from %1$s as f where f.task_id = p_id returning f.*)
  insert into %2$s (%3$s) overriding system value select %4$s from m;$b$,
      v_twin, v_live, v_ins, ripresa.history_columns(v_m.live, true, 'm.'));
    -- Counted in the order of the member's primary key, which leads with task_id: an order no other
    -- index gives without the sort tick disables, so the probe is the primary key's whatever the
    -- statistics (rule g; wait_results_child also holds task_id).
    v_pk := (select string_agg(format('x.%I', a.attname), ', ' order by k.n)
             from pg_catalog.pg_index as i
             cross join lateral unnest(i.indkey) with ordinality as k(attnum, n)
             join pg_catalog.pg_attribute as a on a.attrelid = i.indrelid and a.attnum = k.attnum
             where i.indrelid = v_m.live and i.indisprimary);
    v_count := v_count || format($b$
  v_n := v_n + (select count(*)::int from (select 1 from %1$s as x where x.task_id = p_id%2$s limit p_limit) as c);$b$,
        v_live, case when v_pk is not null then ' order by ' || v_pk else '' end);
    if v_m.kind = 'head' then
      v_heads := v_heads || format($b$
    v_n := v_n + (select count(*)::int from (select 1 from %1$s as x where x.task_id = p_id%2$s) as c);$b$,
          v_live, case when v_pk is not null then ' order by ' || v_pk else '' end);
    end if;
  end loop;

  v_body := 'declare v_bytes bigint := p_bytes; v_rows int := p_rows; '
    || 'v_n int; v_b bigint; v_had int; v_first bigint; v_lock int; v_pending boolean := false; '
    || $b$v_nowait boolean := coalesce(current_setting('ripresa.move_allowance', true) ~ '^[0-9]{1,9}$', false)
         or coalesce(current_setting('ripresa.move_nowait', true) = 'on', false); begin$b$ || v_out
    || E'\n  o_moved := p_rows - v_rows;\n  o_pending := v_pending;\nend';
  execute format('create or replace function ripresa.history_members_out(p_id uuid, p_bucket_at timestamptz, p_rows int, p_bytes bigint, out o_moved int, out o_pending boolean, out o_over text) language plpgsql set enable_seqscan = off set enable_bitmapscan = off set enable_sort = off as %L', v_body);
  v_body := 'declare v_n int := 0; begin' || v_count || E'\n  return least(v_n, p_limit);\nend';
  execute format('create or replace function ripresa.history_members_count(p_id uuid, p_limit int) returns int language plpgsql as %L', v_body);
  v_body := 'declare v_n int := 0; begin' || v_heads || E'\n  return v_n;\nend';
  execute format('create or replace function ripresa.history_heads_count(p_id uuid) returns int language plpgsql as %L', v_body);
  v_body := 'begin' || v_back || E'\nend';
  execute format('create or replace function ripresa.history_members_back(p_id uuid) returns void language plpgsql as %L', v_body);

  v_cols := ripresa.history_columns('ripresa.tasks', false);
  v_from := ripresa.history_columns('ripresa.tasks', false, '(p_task).');
  v_body := format($b$begin
  if p_bucket > 0 then
    insert into ripresa.finished (%1$s, bucket_at, bucket, row_delete)
    values (%2$s, p_bucket_at, p_bucket, p_row_delete);
  else
    insert into ripresa.finished_overflow (%1$s, bucket_at, bucket, row_delete)
    values (%2$s, p_bucket_at, 0, p_row_delete);
  end if;
end$b$, v_cols, v_from);
  execute format('create or replace function ripresa.history_task_out(p_task ripresa.tasks, p_bucket_at timestamptz, p_bucket bigint, p_row_delete boolean) returns void language plpgsql as %L', v_body);

  v_ins := ripresa.history_columns('ripresa.tasks', true);
  v_from := ripresa.history_columns('ripresa.tasks', true, 'f.');
  v_body := format($b$begin
  if p_overflow then
    insert into ripresa.tasks (%1$s) select %2$s from ripresa.finished_overflow as f where f.id = p_id;
    delete from ripresa.finished_overflow as f where f.id = p_id;
  else
    insert into ripresa.tasks (%1$s) select %2$s from ripresa.finished as f where f.id = p_id;
    delete from ripresa.finished as f where f.id = p_id;
  end if;
end$b$, v_ins, v_from);
  execute format('create or replace function ripresa.history_task_back(p_id uuid, p_overflow boolean) returns void language plpgsql as %L', v_body);

  v_from := ripresa.history_columns('ripresa.tasks', false, 'f.');
  v_body := format($b$declare
  v_r record;
begin
  if p_share then
    select row(%1$s)::ripresa.tasks as task, f.bucket, f.bucket_at into v_r
    from ripresa.finished as f where f.id = p_id for share;
    if not found then
      select row(%1$s)::ripresa.tasks as task, f.bucket, f.bucket_at into v_r
      from ripresa.finished_overflow as f where f.id = p_id for share;
    end if;
  else
    select row(%1$s)::ripresa.tasks as task, f.bucket, f.bucket_at into v_r
    from ripresa.finished as f where f.id = p_id for update;
    if not found then
      select row(%1$s)::ripresa.tasks as task, f.bucket, f.bucket_at into v_r
      from ripresa.finished_overflow as f where f.id = p_id for update;
    end if;
  end if;
  if found then
    o_task := v_r.task;
    o_bucket := v_r.bucket;
    o_bucket_at := v_r.bucket_at;
  end if;
end$b$, v_from);
  execute format('create or replace function ripresa.history_locate(p_id uuid, p_share boolean, out o_task ripresa.tasks, out o_bucket bigint, out o_bucket_at timestamptz) language plpgsql as %L', v_body);

  -- One statement over both finished tables, so one snapshot sees the task in at most one.
  v_body := format($b$declare
  v_r record;
begin
  select x.task, x.bucket, x.history_from into v_r from (
    select row(%1$s)::ripresa.tasks as task, f.bucket, f.history_from from ripresa.finished as f where f.id = p_id
    union all
    select row(%1$s)::ripresa.tasks, f.bucket, f.history_from from ripresa.finished_overflow as f where f.id = p_id
  ) as x limit 1;
  if found then
    o_task := v_r.task;
    o_bucket := v_r.bucket;
    o_from := v_r.history_from;
  end if;
end$b$, v_from);
  execute format('create or replace function ripresa.history_read(p_id uuid, out o_task ripresa.tasks, out o_bucket bigint, out o_from bigint) language plpgsql stable as %L', v_body);
end $$;

-- Where a final task goes (P1, step 3): the open bucket holding p_expire_at, else the first open one
-- after it, with bucket_at raised to its start; else the overflow table (bucket 0, bucket_at
-- p_expire_at). PL/pgSQL, which keeps the plan: every final transition calls it, and a SQL function
-- with a FROM is planned afresh on every call before PostgreSQL 18 (bench gate, complete_buffers).
create function ripresa.history_route(p_expire_at timestamptz, out o_bucket bigint, out o_bucket_at timestamptz,
  out o_hi timestamptz)
language plpgsql stable
as $$
begin
  select x.id, greatest(x.lo, p_expire_at), x.hi into o_bucket, o_bucket_at, o_hi
  from ripresa.history_buckets as x
  where x.state = 'open' and x.hi > p_expire_at order by x.hi limit 1;
  if not found then
    o_bucket := 0;
    o_bucket_at := p_expire_at;
    o_hi := null;
  end if;
end $$;

-- The queue's own width (B, "Retention per queue inside a bucket"): a day, widened as the bucket
-- width is, for its own retention.
create function ripresa.history_queue_width(p_retention_ms bigint) returns interval
language sql stable
as $$
  select make_interval(days => greatest(1, -floor(
    -coalesce(p_retention_ms, 0)::numeric / 86400000 / (ripresa.history_cap() - 2))::int))
$$;

-- What a tick job reserves for a final transition's move (contract section 8, rule f; P1), the
-- writes it makes besides the transition's own, at most; history_move_out never writes more than
-- the job reserved for the batch. Given the task's queue, whether it has an idempotency key and
-- cascade_pending, the earliest time its batch can read (p_at; the batch reads its fence time after
-- this), and p_extra, the rows the transition itself adds to its history (a cancelled wait's
-- checkpoint):
-- - o_fixed: the finished row's insert and the live row's delete; the reservation's bucket; the
--   final parent's side row (ripresa.final_parents); and, unless row_delete can't be set, its due
--   entry and the fence's registration. It can't when one open bucket holds every expire_at the
--   transition can set, from p_at to an hour later, and ends within the queue's own width of the
--   earliest; the registration also needs a published fence within an hour of that, or REPEATABLE
--   READ or SERIALIZABLE (whose retention signal another transaction may move meanwhile).
-- - o_history: the history it moves, two rows a row (the live delete and the twin's insert), as
--   much as the transition's bound takes (history_move_rows_max; the byte bound only moves fewer),
--   and one for history_moves when rows stay pending.
-- - o_held: the history's cost when the job keeps it all pending (job 72 moves it, P3): one row
--   for history_moves when it has rows, none otherwise, and two rows a head row (E22's heads move
--   whole with the task row even then: a head is never pending).
-- An overflow task moves no history (B, round 4): what was reserved for it isn't written.
create function ripresa.history_move_writes(p_id uuid, p_queue text, p_idempotent boolean, p_cascade boolean,
  p_at timestamptz, p_extra int, out o_fixed int, out o_history int, out o_held int)
language plpgsql stable
as $$
declare
  v_max int := ripresa.history_move_rows_max();
  v_n int := ripresa.history_members_count(p_id, v_max + 1) + coalesce(p_extra, 0);
  v_heads int := ripresa.history_heads_count(p_id);
  v_q record;
begin
  select q.retention_ms, ripresa.add_ms(p_at, q.retention_ms) as e into v_q
  from ripresa.queues as q where q.name = p_queue;
  o_fixed := 2 + case when p_idempotent then 1 else 0 end + case when p_cascade then 1 else 0 end;
  if ripresa.budget_owner(p_id) then
    -- A budget owner (E22, 340_budgets.sql) is always row_delete: its due entry, the registration
    -- and its pin (budget_owners).
    o_fixed := o_fixed + 3;
  elsif v_q.e is null or not exists (
       select 1 from (select x.lo, x.hi from ripresa.history_buckets as x
                      where x.state = 'open' and x.hi > v_q.e order by x.hi limit 1) as b
       where b.lo <= v_q.e and b.hi > v_q.e + interval '1 hour'
         and b.hi - v_q.e <= ripresa.history_queue_width(v_q.retention_ms)) then
    o_fixed := o_fixed + 1;
    if v_q.e is null
       or current_setting('transaction_isolation') in ('repeatable read', 'serializable')
       or (select c.published_fence from ripresa.retention_cursor as c) >= v_q.e - interval '1 hour' then
      o_fixed := o_fixed + 1;
    end if;
  end if;
  o_history := 2 * least(v_n, v_max) + case when v_n > v_max then 1 else 0 end;
  o_held := 2 * v_heads + case when v_n > v_heads then 1 else 0 end;
end $$;

-- Moves final task p_id out of ripresa.tasks (P1, steps 2 to 6), in the transaction of its final
-- update, under its row lock: the bucket signal, the route, row_delete with its due entry and the
-- fence's registration, the history within the bound (the rest pending, for job 72), the task row
-- with its reservation's bucket and, for a final parent with a cascade pending, its side row; then
-- the delete, which the retention guard lets through by the marker and E18's delete trigger skips
-- (a final row). Called by tasks_final_move, so every final transition moves its task.
-- In a tick job's slice (contract section 8, rule f) the move writes no more history than the job
-- reserved: the slice's runner (tick_next, 401_tick_run.sql) sets ripresa.move_allowance to the
-- rows it reserved for the slice's moves (history_move_writes' o_history each) and
-- ripresa.move_hold to the tasks whose history it keeps pending (o_held). A held task moves none
-- and leaves it pending (one row, history_moves); any other moves all the bound takes when the
-- allowance covers it, else as many rows as leave room for the pending row, and the allowance
-- shrinks by what it wrote. There, and in claim's deadline transition (ripresa.move_nowait), the
-- move never waits on history another transaction holds (rule c: history_members_out). Outside
-- them the bound alone applies.
-- The three are ordinary custom settings, which any role may set for its own session or
-- transaction, and nothing resets them on entry; the guarantees don't rest on who can set them:
-- - nothing they hold raises a move's writes: the bound caps every move (history_move_rows_max),
--   the allowance only lowers it and is read only when it is a plain count (digits, at most nine:
--   anything else counts as unset, never an error), and the hold is read only with an allowance;
-- - they reach no other task: only the move of a task the calling transaction itself finishes,
--   under that task's row lock, reads them, and a caller's value can only keep that task's history
--   pending (one history_moves row; job 72 moves it, P3) or skip rows another transaction holds;
-- - the engine sets them transaction-locally only, overwrites them for each slice (tick_next),
--   clears them when the slices end (tick_report) and restores claim's on return, so no value of
--   the engine's outlives the transaction or reaches a later public call; the hold's list is split
--   once a move, at its caller's own cost.
create function ripresa.history_move_out(p_id uuid) returns void
language plpgsql
as $$
declare
  v_task ripresa.tasks;
  v_retention_ms bigint;
  v_route record;
  v_row_delete boolean;
  v_owner boolean;
  v_fence timestamptz;
  v_signal bigint;
  v_pending boolean := false;
  v_moved int := 0;
  v_max int;
  v_allow int;
  v_have int;
begin
  -- Its current row, which history_task_out copies: one probe by its key alone, the state checked on
  -- the row it returns (rule g: a state filter beside the key lets statistics taken small answer it
  -- from tasks_finished, whose predicate it matches, reading every finished row there).
  select t.* into v_task from ripresa.tasks as t where t.id = p_id;
  if v_task.id is null or v_task.state not in ('succeeded', 'failed', 'cancelled') then
    return;
  end if;
  select q.retention_ms into v_retention_ms from ripresa.queues as q where q.name = v_task.queue;
  perform ripresa.history_check_signal();
  v_route := ripresa.history_route(v_task.expire_at);
  -- B, "Retention per queue inside a bucket": it leaves by the cursor when its bucket ends more
  -- than its queue's own width after its expiry; an overflow task always does.
  v_row_delete := v_route.o_bucket = 0 or v_route.o_hi - v_task.expire_at > ripresa.history_queue_width(v_retention_ms);
  -- A task owning a task or tree budget (E22, 340_budgets.sql) leaves by the cursor too, whose batch
  -- deletes its budgets with it (B, "History tables are a list": budgets; decision 11), and pins its
  -- bucket until then (B, "The owner's pin": budget_owners). Its row says so (budget_owner, set by
  -- the enqueue that created them), so no other task pays a probe.
  v_owner := v_task.budget_owner;
  v_row_delete := v_row_delete or v_owner;
  if v_row_delete then
    insert into ripresa.retention_due (expire_at, task_id) values (v_task.expire_at, p_id) on conflict do nothing;
    -- The registration (B, "The horizon").
    select c.published_fence, c.signal into v_fence, v_signal from ripresa.retention_cursor as c;
    if v_task.expire_at <= v_fence
       or (current_setting('transaction_isolation') in ('repeatable read', 'serializable')
           and coalesce(pg_sequence_last_value('ripresa.retention_signal'), 0) <> v_signal) then
      insert into ripresa.retention_deferred (task_id, recheck_at) values (p_id, ripresa.fence_now())
      on conflict (task_id) do update set recheck_at = least(ripresa.retention_deferred.recheck_at, excluded.recheck_at);
    end if;
  end if;
  -- The owner's pin, in the transaction that inserts it into its bucket; none for the overflow table,
  -- which nothing drops.
  if v_owner and v_route.o_bucket > 0 then
    insert into ripresa.budget_owners (bucket, task_id) values (v_route.o_bucket, p_id) on conflict do nothing;
  end if;
  perform ripresa.history_moving(p_id, case when v_route.o_bucket > 0 then v_route.o_bucket_at end);
  -- An overflow task's history stays in the live tables (B, round 4).
  if v_route.o_bucket > 0 then
    v_max := ripresa.history_move_rows_max();
    v_allow := case when current_setting('ripresa.move_allowance', true) ~ '^[0-9]{1,9}$'
      then current_setting('ripresa.move_allowance', true)::int end;
    if v_allow is not null
       and p_id::text = any (string_to_array(nullif(current_setting('ripresa.move_hold', true), ''), ',')) then
      v_max := 0;
      v_have := 1;
    elsif v_allow is not null then
      v_have := ripresa.history_members_count(p_id, v_max + 1);
      if 2 * least(v_have, v_max) + (case when v_have > v_max then 1 else 0 end) > v_allow then
        v_max := greatest(v_allow - 1, 0) / 2;
      end if;
    end if;
    if v_have is null or v_have > 0 then
      select o.o_moved, o.o_pending into v_moved, v_pending
      from ripresa.history_members_out(p_id, v_route.o_bucket_at, v_max, ripresa.history_move_bytes()) as o;
    end if;
    if v_allow is not null then
      perform set_config('ripresa.move_allowance',
        greatest(v_allow - 2 * v_moved - case when v_pending then 1 else 0 end, 0)::text, true);
    end if;
  end if;
  -- The flag of history left pending goes in with the row: no second write of it.
  v_task.history_pending := v_pending;
  perform ripresa.history_task_out(v_task, v_route.o_bucket_at, v_route.o_bucket, v_row_delete);
  if v_pending then
    insert into ripresa.history_moves (task_id, bucket) values (p_id, v_route.o_bucket)
    on conflict (task_id) do update set bucket = excluded.bucket;
  end if;
  if v_task.idempotency_key is not null then
    update ripresa.idempotency_keys as k set bucket = v_route.o_bucket
    where k.queue = v_task.queue and k.key = v_task.idempotency_key and k.task_id = p_id;
  end if;
  if v_task.cascade_pending then
    insert into ripresa.final_parents (task_id, finished_at) values (p_id, v_task.finished_at) on conflict do nothing;
  end if;
  delete from ripresa.tasks as t where t.id = p_id;
  perform ripresa.history_moving(null, null);
end $$;

-- Moves finished task p_id back into ripresa.tasks with its history (P1, Resume), under its
-- finished row's lock, which history_locate took in an earlier statement of the caller (a batch of
-- job 72 that held it has committed by now). It records itself in its bucket's moved_mark by an
-- update that requires the bucket not retiring (P2, step 3), and answers false, moving nothing,
-- when the bucket is retiring or the task's deletion has begun (deleting). The row goes back with
-- its final state (E18's insert trigger skips a final row); the caller's update to ready is the
-- transition counted. Its history pending in the live tables is there already.
create function ripresa.history_move_back(p_id uuid) returns boolean
language plpgsql
as $$
declare
  v_found record;
  v_from bigint;
begin
  v_found := ripresa.history_locate(p_id, false);
  if (v_found.o_task).id is null or (v_found.o_task).deleting then
    return false;
  end if;
  if v_found.o_bucket > 0 then
    update ripresa.history_buckets as b
    set moved_mark = greatest(coalesce(b.moved_mark, '0'::xid8), pg_current_xact_id())
    where b.id = v_found.o_bucket and b.state in ('open', 'closing', 'sealed');
    if not found then
      return false;
    end if;
    -- A keep-move's batches under way (P2, step 3): the source bucket history_from names holds the
    -- rest of the history; Resume records itself there too, on the same terms.
    v_from := (select f.history_from from ripresa.finished as f where f.id = p_id and f.bucket_at = v_found.o_bucket_at);
    if v_from is not null then
      update ripresa.history_buckets as b
      set moved_mark = greatest(coalesce(b.moved_mark, '0'::xid8), pg_current_xact_id())
      where b.id = v_from and b.state in ('open', 'closing', 'sealed');
      if not found then
        return false;
      end if;
    end if;
  end if;
  perform ripresa.history_moving(p_id, case when v_found.o_bucket > 0 then v_found.o_bucket_at end);
  perform ripresa.history_task_back(p_id, v_found.o_bucket = 0);
  if v_found.o_bucket > 0 then
    perform ripresa.history_members_back(p_id);
  end if;
  update ripresa.tasks as t set history_pending = false where t.id = p_id and t.history_pending;
  delete from ripresa.retention_due as d where d.expire_at = (v_found.o_task).expire_at and d.task_id = p_id;
  delete from ripresa.retention_deferred as d where d.task_id = p_id;
  delete from ripresa.history_moves as m where m.task_id = p_id;
  delete from ripresa.budget_owners as o where o.bucket = v_found.o_bucket and o.task_id = p_id;
  delete from ripresa.final_parents as p where p.task_id = p_id;
  update ripresa.idempotency_keys as k set bucket = null where k.task_id = p_id and k.bucket is not null;
  perform ripresa.history_moving(null, null);
  return true;
end $$;

-- Step 0 (P1): a final update defers the check itself, inside the engine, so a caller's SET
-- CONSTRAINTS ALL IMMEDIATE can't make it fire between the update and the move.
-- Every final transition fixes expire_at from its queue's retention_ms (and the move routes by it),
-- read in the same statement. At REPEATABLE READ and SERIALIZABLE that read is the snapshot's, so
-- queue_fresh (100_queues.sql) makes it the retention in force: 40001 when a put_queue changed the
-- queue since the snapshot or is changing it, and none can commit before this transaction ends
-- (contract section 3, "Snapshots"). One place for every final transition: complete, fail, cancel,
-- tick's jobs. READ COMMITTED only pays the isolation check.
create function ripresa.tasks_final_defer() returns trigger
language plpgsql
as $$
begin
  perform ripresa.queue_fresh(new.queue);
  set constraints ripresa.tasks_final_moved deferred;
  return new;
end $$;
create trigger tasks_final_defer before update of state on ripresa.tasks
for each row when (new.state in ('succeeded', 'failed', 'cancelled') and old.state not in ('succeeded', 'failed', 'cancelled'))
execute function ripresa.tasks_final_defer();

-- Steps 2 to 6 (P1): after the final update, once every other trigger on it has fired (PostgreSQL
-- fires a row's AFTER triggers in name order, and this name sorts last), so E06's, E07's, flow
-- control's and E18's triggers see the update on the active row as before, the task moves out.
create function ripresa.tasks_final_move() returns trigger
language plpgsql
as $$
begin
  perform ripresa.history_move_out(new.id);
  return null;
end $$;
create trigger tasks_zz_final_move after update of state on ripresa.tasks
for each row when (new.state in ('succeeded', 'failed', 'cancelled') and old.state not in ('succeeded', 'failed', 'cancelled'))
execute function ripresa.tasks_final_move();

-- The marker can't be spoofed (P1, S2): every public entry, each ripresa_v1 function, carries SET
-- ripresa.moving TO '', so PostgreSQL empties the marker on entry, whatever the caller set, and
-- restores the caller's value on exit. Run by 990_finish.sql at the end of every install and
-- upgrade, after every entry is (re)created. Returns how many it set. Storing a custom setting in
-- a function's definition needs SET privilege on it from 15 on (a superuser's, or one granted with
-- GRANT SET ON PARAMETER), which an ordinary owner hasn't: there it sets none, and the retention
-- guard's confirmation (500_waits.sql: the task's copy in a finished table) is what keeps a
-- caller's marker from passing a delete.
create function ripresa.history_reset_entries() returns int
language plpgsql
as $$
declare
  v_fn regprocedure;
  v_n int := 0;
begin
  if not has_parameter_privilege('ripresa.moving', 'set') then
    return 0;
  end if;
  for v_fn in
    select p.oid::regprocedure from pg_catalog.pg_proc as p
    where p.pronamespace = 'ripresa_v1'::regnamespace
      and not coalesce('ripresa.moving=' = any (p.proconfig), false)
  loop
    execute format('alter function %s set ripresa.moving to ''''', v_fn);
    v_n := v_n + 1;
  end loop;
  return v_n;
end $$;

-- ripresa.finished's and the overflow table's columns, and their indexes.
select ripresa.history_mirror();
create index finished_id on ripresa.finished (id);
-- A parent's children by id, as the operator reads list them (931_reads_task_pages.sql, B2r): the
-- id rides in the parent_id index, so the finished tables keep two indexes (the read cap's).
create index finished_parent on ripresa.finished (parent_id, id);
alter table ripresa.finished_overflow add primary key (id);
create index finished_overflow_parent on ripresa.finished_overflow (parent_id, id);

-- The first two members; E06's messages and wait results join in 500_waits.sql, E22's five with
-- E22's engine. Checkpoints by seq; attempts by epoch, last: the move stops at the first member it
-- leaves rows of, so a checkpoint left pending always has its attempt beside it in the live tables.
select ripresa.history_add_member('ripresa.checkpoints', 'finished_checkpoints', '{seq}', 'stored_size', 'rows', 20);
select ripresa.history_add_member('ripresa.attempts', 'finished_attempts', '{epoch}', 'stored_size', 'rows', 90);

-- The install's buckets, from today to the horizon, within the partition cap.
select ripresa.history_ensure_buckets(clock_timestamp(), ripresa.history_cap());

-- Where task p_id is, under one snapshot (P1, LeaseCall, review F13): 'live',
-- 'finished' (ripresa.finished or the overflow table) or NULL (unknown). A LeaseCall whose lock of
-- the active row found none asks this: 'finished' answers from the finished row, NULL is unknown,
-- and 'live' means the task moved back (Resume) between the two, so the caller locks it again.
-- Finish, Resume and Finish again can each move it between the caller's statements, but this one
-- snapshot sees it in exactly one place, so the caller's loop ends at the first answer that isn't
-- 'live' (at REPEATABLE READ or SERIALIZABLE, the snapshot the lock saw: never 'live').
-- PL/pgSQL with a generic plan, as ripresa_v1.task (950_admin.sql, B6): the SDKs' cancel, send and
-- enqueue with a finished task's key ask this, and a SQL function is planned on every call before 18.
-- As task()'s, one statement a place, live first, the overflow table only on a miss, all under the
-- STABLE function's one snapshot, so a finished task's answer locks 3 + 2P relations; and every
-- place probed by its key, so a plan made over an empty partition stays a probe.
create function ripresa.history_place(p_id uuid) returns text
language plpgsql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set plan_cache_mode = force_generic_plan
as $$
begin
  if (select t.id from ripresa.tasks as t where t.id = p_id) is not null then
    return 'live';
  end if;
  if (select f.id from ripresa.finished as f where f.id = p_id limit 1) is not null then
    return 'finished';
  end if;
  if (select f.id from ripresa.finished_overflow as f where f.id = p_id) is not null then
    return 'finished';
  end if;
  return null;
end $$;

-- LeaseCall (P1): a lease-owned call that finds no active row because a final transition moved the
-- task answers an exact repeat of the call that finished it from the finished row and its
-- attempts; a live task's repeat reads the live tables as before (055_attempt_responses.sql, whose
-- contract this keeps). Two statements under the STABLE function's one snapshot: the finished row
-- (its bucket, history_from, and whether its result is p_result), then the attempt from the live
-- table and, for a task in a bucket, from the partitions of finished_attempts its bucket and
-- history_from name, composed from the bucket ids (B, "Partitions and reads", round 4: a read locks
-- those partitions and their index, never the twin's parent or its other partitions).
create or replace function ripresa.recorded_response(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_operation text, p_request_hash bytea,
  p_error jsonb default null, p_result jsonb default null,
  out o_status text, out o_at timestamptz)
language plpgsql stable
as $$
declare
  v_bucket bigint;
  v_from bigint;
  v_match boolean;
  v_part text;
  v_from_part text;
begin
  -- A result is only ever compared for the call that finished the task (complete), whose row has
  -- moved by the time a repeat can read it (P1): the finished row, never ripresa.tasks, which would
  -- add its sixteen relations to the path's locks.
  select f.bucket, f.history_from, f.result = p_result into v_bucket, v_from, v_match
  from (select f.bucket, f.history_from, f.result from ripresa.finished as f where f.id = p_task_id
        union all
        select f.bucket, f.history_from, f.result from ripresa.finished_overflow as f where f.id = p_task_id) as f
  limit 1;
  v_match := p_result is null or coalesce(v_match, false);
  -- A live task, or one in the overflow table, whose history stays live (B, round 4). What a
  -- bounded move left pending is live too: the attempt may be live with its task finished (Astra's
  -- S1 on B1).
  if coalesce(v_bucket, 0) = 0 then
    select x.response_status, x.response_at into o_status, o_at
    from ripresa.attempts as x
    where x.task_id = p_task_id and x.epoch = p_epoch and x.lease_token = p_lease_token
      and x.operation = p_operation and x.request_hash = p_request_hash
      and (p_error is null or x.error = p_error) and v_match;
    return;
  end if;
  -- The partitions' names, as history_create_partition writes them; history_from's only while a
  -- keep-move's batches are under way, else the bucket's own again, read under a false filter, so
  -- it adds no lock.
  v_part := 'finished_attempts_' || v_bucket;
  v_from_part := 'finished_attempts_' || coalesce(v_from, v_bucket);
  execute format('select x.response_status, x.response_at from (select a.response_status, a.response_at from ripresa.attempts as a where a.task_id = $1 and a.epoch = $2 and a.lease_token = $3 and a.operation = $4 and a.request_hash = $5 and ($6::jsonb is null or a.error = $6) and $7 union all select a.response_status, a.response_at from ripresa.%I as a where a.task_id = $1 and a.epoch = $2 and a.lease_token = $3 and a.operation = $4 and a.request_hash = $5 and ($6::jsonb is null or a.error = $6) and $7 union all select a.response_status, a.response_at from ripresa.%I as a where $8 and a.task_id = $1 and a.epoch = $2 and a.lease_token = $3 and a.operation = $4 and a.request_hash = $5 and ($6::jsonb is null or a.error = $6) and $7) as x limit 1', v_part, v_from_part)
  into o_status, o_at
  using p_task_id, p_epoch, p_lease_token, p_operation, p_request_hash, p_error, v_match, v_from is not null;
end $$;
