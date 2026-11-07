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
create index history_moves_from on ripresa.history_moves (from_bucket) where from_bucket is not null;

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
-- again; the pass takes the due ones first, oldest first.
create table ripresa.retention_deferred (
  task_id uuid primary key,
  recheck_at timestamptz not null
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

-- The longest retention any queue has, or the default's (7 days) when that is longer.
create function ripresa.history_longest_ms() returns bigint
language sql stable
as $$ select greatest(coalesce(max(q.retention_ms), 0), 604800000) from ripresa.queues as q $$;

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
create function ripresa.history_ensure_buckets(p_now timestamptz) returns int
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
  while v_start < v_until loop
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
  return v_added;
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

select ripresa.history_mirror();
create index finished_id on ripresa.finished (id);
create index finished_parent on ripresa.finished (parent_id);
alter table ripresa.finished_overflow add primary key (id);
create index finished_overflow_parent on ripresa.finished_overflow (parent_id);

-- The first two members; E06's messages and wait results join in 500_waits.sql, E22's five with
-- E22's engine. Attempts by epoch, checkpoints by seq.
select ripresa.history_add_member('ripresa.attempts', 'finished_attempts', '{epoch}', 'stored_size', 'rows', 10);
select ripresa.history_add_member('ripresa.checkpoints', 'finished_checkpoints', '{seq}', 'stored_size', 'rows', 20);

-- The install's buckets, from today to the horizon.
select ripresa.history_ensure_buckets(clock_timestamp());

-- Off until the move is in place (P1: every final transition moves its task in its transaction).
alter table ripresa.tasks disable trigger tasks_final_moved;
