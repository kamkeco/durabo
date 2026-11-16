-- tick's bucket work (E17; docs/design/upgrades-and-history.md, B "Where the drop runs, and with
-- what privileges", and P2): the seal, which tick runs first, before its jobs (P2, "Where the
-- barriers run"), and the bucket job (lock 73), after retention, which catches the bucket signal
-- up, closes the buckets whose end has passed (P2, step 1) and creates buckets ahead within the
-- partition cap. Keep-moves (step 3), retiring (step 4) and dropping detached tables (step 5's
-- last part) are the rest of B3 and B4's.

-- The seal's selector, the closing buckets in id order, and the longest retention, which the bucket
-- job reads each tick (history_longest_ms), each from an index (rule g).
create index history_buckets_closing on ripresa.history_buckets (id) where state = 'closing';
create index queues_retention on ripresa.queues (retention_ms);

-- Bucket p_bucket's partition of p_twin, added without stalling the twin's readers (B, "Where the
-- drop runs"): CREATE TABLE (LIKE ...) and ATTACH PARTITION, which take SHARE UPDATE EXCLUSIVE on
-- the parent, never the ACCESS EXCLUSIVE of CREATE TABLE ... PARTITION OF (the install's path,
-- history_create_partition). ATTACH builds the parent's indexes on it. Composed from the bucket's
-- id and the bounds the engine computed only. The parent's lock is taken first with NOWAIT: a
-- DETACH ... CONCURRENTLY holds the same mode across its two transactions, and tick never waits
-- behind it (rule c); the caller's exception scope turns 55P03 into "try again next tick".
create function ripresa.history_attach_partition(p_twin regclass, p_bucket bigint, p_lo timestamptz, p_hi timestamptz)
returns void
language plpgsql
as $$
declare
  v_name text := (select c.relname from pg_catalog.pg_class as c where c.oid = p_twin) || '_' || p_bucket;
  v_lo text := p_lo::text;
  v_hi text := p_hi::text;
  v_twin text := ripresa.history_name(p_twin);
begin
  execute format('lock table %s in share update exclusive mode nowait', v_twin);
  execute format('create table ripresa.%I (like %s including defaults including constraints)', v_name, v_twin);
  execute format('alter table %s attach partition ripresa.%I for values from (%L) to (%L)', v_twin, v_name, v_lo, v_hi);
end $$;

-- The buckets that count against the partition cap: every attached one, emptied ones included (B,
-- "The cap on that path"). history_buckets holds a row a bucket, at most the cap's attached.
-- PL/pgSQL, as every helper tick calls on its idle path: a SQL function the planner can't inline
-- (a FROM or a subquery) is planned afresh on every call before PostgreSQL 18, and its planning reads
-- each candidate index's metapage (bench gate, tick_idle_buffers); PL/pgSQL keeps the plan.
create function ripresa.history_attached() returns int
language plpgsql stable
as $$
begin
  return (select count(*)::int from ripresa.history_buckets as b where b.id > 0 and b.state <> 'detached');
end $$;

-- Buckets ahead (B, "Recommendation"; "Where the drop runs"): as history_ensure_buckets places them
-- (from the last one's end, or p_now's boundary after a jump of the clock past every bucket, to the
-- longest retention plus two buckets ahead), each attached rather than created as a partition, and
-- only while the attached buckets stay within the cap. o_capped: the cap stopped it, so a final
-- transition past the last bucket goes to the overflow table (P1, step 3) until a maintainer
-- detaches emptied buckets (B4).
-- A concurrent detach (B4's maintainer) is passed over, never waited for (rule c): the maintainer
-- holds lock 71 for every detach and drop, session-level, across both of DETACH CONCURRENTLY's
-- transactions, so the job first tries 71 shared and, when it can't have it, attaches nothing this
-- tick (o_held, reported under rule e). Each bucket is then one exception scope (rule a, at most
-- p_budget): its row and its partitions, the parents' locks taken NOWAIT, so a detach the guard
-- missed costs a rolled-back bucket (o_locked) and the next tick tries again; the bucket's id is
-- never reused, so the gap it leaves is harmless.
create function ripresa.history_buckets_ahead(p_now timestamptz, p_budget int,
  out o_made int, out o_capped boolean, out o_held boolean, out o_locked boolean, out o_used int)
language plpgsql
as $$
declare
  v_width interval := ripresa.history_width();
  v_secs double precision := extract(epoch from v_width);
  v_until timestamptz;
  v_start timestamptz;
  v_attached int := ripresa.history_attached();
  v_cap int := ripresa.history_cap();
  v_id bigint;
  v_twin regclass;
begin
  o_made := 0;
  o_capped := false;
  o_held := false;
  o_locked := false;
  o_used := 0;
  v_until := least(p_now + make_interval(secs => ripresa.history_longest_ms() / 1000.0) + 2 * v_width,
                   timestamptz '9999-12-31 00:00:00+00');
  v_start := greatest(
    (select max(b.hi) from ripresa.history_buckets as b where b.id > 0),
    timestamptz '1970-01-01 00:00:00+00' + make_interval(secs => floor(extract(epoch from p_now) / v_secs) * v_secs));
  while v_start < v_until loop
    if v_attached >= v_cap then
      o_capped := true;
      exit;
    end if;
    if o_used = 0 and not pg_try_advisory_xact_lock_shared(ripresa.lock_space(), 71) then
      o_held := true;
      exit;
    end if;
    exit when o_used >= p_budget;
    o_used := o_used + 1;
    begin
      v_id := nextval('ripresa.history_bucket_ids');
      insert into ripresa.history_buckets (id, lo, hi, state, created_at)
      values (v_id, v_start, v_start + v_width, 'open', clock_timestamp());
      for v_twin in select 'ripresa.finished'::regclass union all select m.twin from ripresa.history_members() as m loop
        perform ripresa.history_attach_partition(v_twin, v_id, v_start, v_start + v_width);
      end loop;
    exception when lock_not_available then
      o_locked := true;
      exit;
    end;
    v_start := v_start + v_width;
    o_made := o_made + 1;
    v_attached := v_attached + 1;
  end loop;
end $$;

-- Closing (P2, step 1): every open bucket whose end has passed, oldest first, in tick's
-- transaction: the bucket's row and the ack row, each without waiting (rule c; a Resume moving a
-- task out of the bucket holds its row until it commits, and the next tick closes it then), the
-- bucket marked closing with this transaction's xid as its close_mark, and nextval of the bucket
-- signal written into the ack row, so a final transition at REPEATABLE READ or SERIALIZABLE whose
-- snapshot predates this commit raises 40001 (history_check_signal). From the commit on, a final
-- transition's lookup (history_buckets_open) passes over the bucket. Returns how many it closed.
create function ripresa.history_close_due(p_now timestamptz) returns int
language plpgsql
as $$
declare
  v_id bigint;
  v_state text;
  v_closed int := 0;
begin
  for v_id in select b.id from ripresa.history_buckets as b where b.state = 'open' and b.hi <= p_now order by b.hi loop
    -- By its key alone, the state checked on the version the lock returns (rule g: a state filter
    -- beside the key would be answered from history_buckets_open's predicate).
    v_state := (select b.state from ripresa.history_buckets as b where b.id = v_id for update skip locked);
    continue when v_state is distinct from 'open';
    exit when (select a.one from ripresa.bucket_ack as a for update skip locked) is null;
    update ripresa.history_buckets as b set state = 'closing', close_mark = pg_current_xact_id() where b.id = v_id;
    update ripresa.bucket_ack as a set signal = nextval('ripresa.bucket_signal');
    v_closed := v_closed + 1;
  end loop;
  return v_closed;
end $$;

-- The bucket signal's catch-up (P2, step 2), as catch_up_drain_signal's (855_drains.sql): a closing
-- that rolled back, or a crash, leaves the sequence past the ack, and every final transition at
-- REPEATABLE READ or SERIALIZABLE raises 40001 until the ack catches up. Taken with SKIP LOCKED: a
-- closing holding the row is in flight. Two reads when they agree. Returns whether it wrote.
create function ripresa.catch_up_bucket_signal() returns boolean
language plpgsql
as $$
declare
  v_last bigint := pg_sequence_last_value('ripresa.bucket_signal');
begin
  if v_last is null or v_last = (select a.signal from ripresa.bucket_ack as a) then
    return false;
  end if;
  perform 1 from ripresa.bucket_ack as a for update skip locked;
  if not found then
    return false;
  end if;
  update ripresa.bucket_ack as a set signal = coalesce(pg_sequence_last_value('ripresa.bucket_signal'), a.signal);
  return true;
end $$;

-- Sealing (P2, step 2; "Every result belongs to its bucket's generation"; "Where the barriers run"),
-- which tick runs before its jobs, only when its transaction runs at READ COMMITTED and holds no xid
-- (an autocommit tick): xact_barrier takes its horizon in such a transaction. Each closing bucket
-- is read once, without a lock, by a seek on history_buckets_closing. A bucket whose earlier
-- barrier recorded a horizon resumes at the xid step against its own mark and horizon. The rest
-- share one barrier against the newest of their marks, which covers every older one: a backend
-- whose xmin is at or before an older mark is at or before the newest, and the horizon, taken
-- after, is above every xid either step could miss. Each result is written by compare-and-set on
-- the bucket's id and its own mark (history_seal_write), the row taken without waiting (rule c):
-- sealed when the barrier passed, else the horizon it took recorded, so the next tick resumes at
-- the xid step. Returns {"sealed", "waiting", "waiting_for"}, or the reason it didn't run.
create function ripresa.history_seal_write(p_id bigint, p_mark xid8, p_horizon xid8, p_passed boolean)
returns boolean
language plpgsql
as $$
begin
  if (select b.id from ripresa.history_buckets as b where b.id = p_id for update skip locked) is null then
    return false;
  end if;
  if p_passed then
    update ripresa.history_buckets as b set state = 'sealed', seal_horizon = coalesce(b.seal_horizon, p_horizon)
    where b.id = p_id and b.close_mark = p_mark and b.state = 'closing';
    return found;
  end if;
  if p_horizon is not null then
    update ripresa.history_buckets as b set seal_horizon = p_horizon
    where b.id = p_id and b.close_mark = p_mark and b.seal_horizon is null;
  end if;
  return false;
end $$;

create function ripresa.tick_seal(p_now timestamptz) returns jsonb
language plpgsql
as $$
declare
  v_b record;
  v_r record;
  v_id bigint := 0;
  v_mark xid8;
  v_ids bigint[] := '{}';
  v_marks xid8[] := '{}';
  v_hz xid8[] := '{}';
  v_passed boolean[] := '{}';
  v_wait jsonb[] := '{}';
  v_s_horizon xid8;
  v_s_passed boolean;
  v_s_wait jsonb;
  v_f record;
  v_f_horizon xid8;
  v_f_passed boolean;
  v_f_wait jsonb;
  v_fence jsonb;
  v_sealed int := 0;
  v_waiting int := 0;
  v_for jsonb;
  i int;
begin
  if current_setting('transaction_isolation') <> 'read committed' or pg_current_xact_id_if_assigned() is not null then
    return jsonb_build_object('sealed', 0,
      'reason', 'the seal runs in a READ COMMITTED tick whose transaction holds no xid (an autocommit tick)');
  end if;
  -- The retention fence's publication waiting to settle (430_tick_retention.sql; B, "The horizon"),
  -- read once without a lock: the same barrier settles it.
  select c.mark, c.horizon into v_f from ripresa.retention_cursor as c
  where c.mark is not null and c.published_fence > coalesce(c.settled_fence, '-infinity');
  -- Every barrier first, before any write: the shared one takes its horizon as a new xid, which a
  -- transaction that has locked or written anything (a seal's write) can't. The buckets that
  -- resume at the xid step, each against its own mark and horizon; the newest mark of the others,
  -- and the fence's when it has no horizon yet.
  loop
    select b.id, b.close_mark, b.seal_horizon into v_b from ripresa.history_buckets as b
    where b.state = 'closing' and b.id > v_id order by b.id limit 1;
    exit when not found;
    v_id := v_b.id;
    v_ids := v_ids || v_b.id;
    v_marks := v_marks || v_b.close_mark;
    v_hz := v_hz || v_b.seal_horizon;
    if v_b.seal_horizon is null then
      v_mark := greatest(v_mark, v_b.close_mark);
      v_passed := v_passed || null::boolean;
      v_wait := v_wait || null::jsonb;
    else
      select x.horizon, x.passed, x.waiting_for into v_r from ripresa.xact_barrier(v_b.close_mark, v_b.seal_horizon, true) as x;
      v_passed := v_passed || v_r.passed;
      v_wait := v_wait || v_r.waiting_for;
    end if;
  end loop;
  if v_f.mark is not null and v_f.horizon is not null then
    select x.horizon, x.passed, x.waiting_for into v_f_horizon, v_f_passed, v_f_wait
    from ripresa.xact_barrier(v_f.mark, v_f.horizon, true) as x;
  elsif v_f.mark is not null then
    v_mark := greatest(v_mark, v_f.mark);
  end if;
  if v_mark is not null then
    select x.horizon, x.passed, x.waiting_for into v_s_horizon, v_s_passed, v_s_wait
    from ripresa.xact_barrier(v_mark, null, true) as x;
  end if;
  -- Then the writes, each by compare-and-set on its own mark.
  for i in 1 .. cardinality(v_ids) loop
    if v_hz[i] is null then
      if ripresa.history_seal_write(v_ids[i], v_marks[i], v_s_horizon, v_s_passed) then
        v_sealed := v_sealed + 1;
      else
        v_waiting := v_waiting + 1;
        v_for := coalesce(v_for, v_s_wait);
      end if;
    elsif ripresa.history_seal_write(v_ids[i], v_marks[i], v_hz[i], v_passed[i]) then
      v_sealed := v_sealed + 1;
    else
      v_waiting := v_waiting + 1;
      v_for := coalesce(v_for, v_wait[i]);
    end if;
  end loop;
  if v_f.mark is not null and v_f.horizon is null then
    v_fence := ripresa.retention_settle(v_f.mark, v_s_horizon, v_s_passed, v_s_wait);
  elsif v_f.mark is not null then
    v_fence := ripresa.retention_settle(v_f.mark, v_f.horizon, v_f_passed, v_f_wait);
  end if;
  -- No due time of its own: a seal waits for transactions, not for the clock, and the next tick,
  -- whenever it comes, tries again; a due time here would make tick poll a long transaction.
  return jsonb_build_object('sealed', v_sealed, 'waiting', v_waiting, 'waiting_for', v_for)
    || case when v_fence is null then '{}'::jsonb else jsonb_build_object('fence', v_fence) end;
end $$;

-- The sealed buckets (keep scans and retiring) and the detached ones (drops), each by id (rule g).
create index history_buckets_sealed on ripresa.history_buckets (id) where state = 'sealed';
create index history_buckets_detached on ripresa.history_buckets (id) where state = 'detached';

-- The keep rule of the keep-move (P2, step 3): whether finished task p_id may be needed, now or
-- later, so it can't go with its bucket. Its cascade is pending (p_cascade); it has children, live or
-- finished (by parent_id in each place); or its parent isn't final: active (whether or not the
-- parent recorded the task, since continue_as_new deletes the records), or finished and its row
-- held by another transaction (a Resume takes it FOR UPDATE first), read FOR SHARE SKIP LOCKED as
-- retention_keeps reads it. Unlike retention_keeps it never lets a recorded child go: the bucket
-- goes with every row in it at once. A task the rule doesn't need now never becomes needed: a
-- finished task gets no new child and no new cascade, and its parent's later Resume needs it only
-- through the parent's own wait_results (P2, step 4, "Keeps").
create function ripresa.history_keep_needed(p_id uuid, p_cascade boolean, p_parent uuid) returns boolean
language plpgsql
as $$
begin
  if p_cascade
     or exists (select 1 from ripresa.tasks as c where c.parent_id = p_id)
     or exists (select 1 from ripresa.finished as c where c.parent_id = p_id)
     or exists (select 1 from ripresa.finished_overflow as c where c.parent_id = p_id) then
    return true;
  end if;
  if p_parent is null then
    return false;
  end if;
  if exists (select 1 from ripresa.tasks as p where p.id = p_parent) then
    return true;
  end if;
  if (select p.id from ripresa.finished as p where p.id = p_parent for share skip locked) is null
     and exists (select 1 from ripresa.finished as p where p.id = p_parent) then
    return true;
  end if;
  return (select p.id from ripresa.finished_overflow as p where p.id = p_parent for share skip locked) is null
     and exists (select 1 from ripresa.finished_overflow as p where p.id = p_parent);
end $$;

-- A keep-move's history batch (P2, step 3, "A move in several batches"): task p_id's rows in the
-- source bucket [p_lo, p_hi) of each member's twin, members in the move's order and each oldest
-- first, re-routed to the destination's p_at by an UPDATE of the partition key (PostgreSQL moves
-- each row into the destination's partition: a delete and an insert in this statement, so one
-- snapshot sees each row once), at most p_rows rows and p_bytes bytes (the first row of a batch
-- whatever its size, so a batch always progresses). Once a member leaves rows, the later ones wait,
-- as the move's order requires. Reads at most p_rows + 1 entries of a member's twin index. o_left:
-- whether rows stay in the source.
create function ripresa.history_keep_rows(p_id uuid, p_lo timestamptz, p_hi timestamptz, p_at timestamptz,
  p_rows int, p_bytes bigint, out o_moved int, out o_left boolean)
language plpgsql
as $$
declare
  v_m record;
  v_twin text;
  v_size text;
  v_keys text;
  v_n int;
  v_b bigint;
  v_had int;
begin
  o_moved := 0;
  o_left := false;
  for v_m in select m.twin, m.order_key, m.size_column from ripresa.history_members() as m loop
    v_twin := ripresa.history_name(v_m.twin);
    v_size := format('%I', v_m.size_column);
    v_keys := (select string_agg(format('x.%I', u.k), ', ' order by u.n) from unnest(v_m.order_key) with ordinality as u(k, n));
    execute format('with r as (select x.ctid as c, sum(x.%1$s) over w as s, row_number() over w as n from %2$s as x where x.task_id = $1 and x.bucket_at >= $2 and x.bucket_at < $3 window w as (order by %3$s) order by %3$s limit $5 + 1), u as (update %2$s as l set bucket_at = $4 from r where l.ctid = r.c and l.task_id = $1 and l.bucket_at >= $2 and l.bucket_at < $3 and r.n <= $5 and (r.s <= $6 or (r.n = 1 and $7)) returning l.%1$s as z) select (select count(*) from u)::int, (select coalesce(sum(u.z), 0) from u)::bigint, (select count(*) from r)::int',
      v_size, v_twin, v_keys)
    into v_n, v_b, v_had using p_id, p_lo, p_hi, p_at, p_rows - o_moved, p_bytes, o_moved = 0;
    o_moved := o_moved + v_n;
    p_bytes := p_bytes - v_b;
    if v_had > v_n then
      o_left := true;
      exit;
    end if;
  end loop;
end $$;

-- The first transaction of a keep-move (P2, step 3) of task p_id out of sealed bucket p_src into
-- open bucket p_dst, under the finished row's lock and the source's row lock, both taken by the
-- caller without waiting: the source's moved_mark (requiring it sealed, so not retiring), the first
-- batch of history (8 MiB and 500 rows, job 72's), the task row into the destination (its copy
-- inserted first, then the source's row deleted, which the retention guard lets through by the
-- marker naming the copy's bucket_at, 500_waits.sql) with history_from naming the source when
-- history is left there, and history_moves' row naming both buckets then (each bucket's pin: the
-- source doesn't retire, the destination doesn't seal past it, P2 step 4); the reservation's
-- bucket, the owner's pin (budget_owners). A kept task leaves by the row-delete cursor once nothing
-- keeps it (row_delete, its due entry and, past the published fence, its registration): its bucket
-- ends long after its expiry. Returns the history rows moved, or -1 when the source is no longer
-- sealed or the task no longer in it.
create function ripresa.history_keep_move(p_id uuid, p_src ripresa.history_buckets, p_dst ripresa.history_buckets)
returns int
language plpgsql
as $$
declare
  v_row ripresa.finished;
  v_at timestamptz := p_dst.lo;
  v_out record;
begin
  select f.* into v_row from ripresa.finished as f
  where f.id = p_id and f.bucket_at >= p_src.lo and f.bucket_at < p_src.hi;
  if v_row.id is null then
    return -1;
  end if;
  update ripresa.history_buckets as b set moved_mark = greatest(coalesce(b.moved_mark, '0'::xid8), pg_current_xact_id())
  where b.id = p_src.id and b.state = 'sealed';
  if not found then
    return -1;
  end if;
  select o.o_moved, o.o_left into v_out
  from ripresa.history_keep_rows(p_id, p_src.lo, p_src.hi, v_at, ripresa.history_move_rows_max(),
                                 ripresa.history_job_steps() * ripresa.history_move_bytes()) as o;
  v_row.bucket_at := v_at;
  v_row.bucket := p_dst.id;
  v_row.history_from := case when v_out.o_left then p_src.id end;
  v_row.row_delete := true;
  insert into ripresa.finished select (v_row).*;
  perform ripresa.history_moving(p_id, v_at);
  delete from ripresa.finished as f where f.id = p_id and f.bucket_at >= p_src.lo and f.bucket_at < p_src.hi;
  perform ripresa.history_moving(null, null);
  if v_out.o_left then
    insert into ripresa.history_moves (task_id, bucket, from_bucket) values (p_id, p_dst.id, p_src.id)
    on conflict (task_id) do update set bucket = excluded.bucket, from_bucket = excluded.from_bucket;
  end if;
  insert into ripresa.retention_due (expire_at, task_id) values (v_row.expire_at, p_id) on conflict do nothing;
  if v_row.expire_at <= (select c.published_fence from ripresa.retention_cursor as c) then
    insert into ripresa.retention_deferred (task_id, recheck_at) values (p_id, ripresa.fence_now())
    on conflict (task_id) do update set recheck_at = least(ripresa.retention_deferred.recheck_at, excluded.recheck_at);
  end if;
  update ripresa.idempotency_keys as k set bucket = p_dst.id where k.task_id = p_id and k.bucket = p_src.id;
  update ripresa.budget_owners as o set bucket = p_dst.id where o.bucket = p_src.id and o.task_id = p_id;
  return v_out.o_moved;
end $$;

-- A later batch of a keep-move under way (P2, step 3), under the finished row's lock and the source's
-- row lock, both taken by the caller without waiting: the source's moved_mark (requiring it sealed),
-- the next oldest rows still in the source, and, with the last, history_from cleared and the
-- history_moves row deleted. A task whose deletion has begun (deleting) moves nothing: the cursor
-- deletes its rows wherever they are. Returns {"moved", "done"}.
create function ripresa.history_keep_batch(p_id uuid) returns jsonb
language plpgsql
as $$
declare
  v_f record;
  v_src ripresa.history_buckets;
  v_out record;
begin
  select f.bucket_at, f.history_from, f.deleting into v_f from ripresa.finished as f where f.id = p_id;
  if v_f.bucket_at is null or v_f.deleting then
    return '{"moved": 0, "done": 0}';
  end if;
  if v_f.history_from is null then
    delete from ripresa.history_moves as m where m.task_id = p_id and m.from_bucket is not null;
    return '{"moved": 0, "done": 1}';
  end if;
  select b.* into v_src from ripresa.history_buckets as b where b.id = v_f.history_from;
  update ripresa.history_buckets as b set moved_mark = greatest(coalesce(b.moved_mark, '0'::xid8), pg_current_xact_id())
  where b.id = v_src.id and b.state = 'sealed';
  if not found then
    return '{"moved": 0, "done": 0}';
  end if;
  select o.o_moved, o.o_left into v_out
  from ripresa.history_keep_rows(p_id, v_src.lo, v_src.hi, v_f.bucket_at, ripresa.history_move_rows_max(),
                                 ripresa.history_job_steps() * ripresa.history_move_bytes()) as o;
  if not v_out.o_left then
    update ripresa.finished as f set history_from = null where f.id = p_id and f.bucket_at = v_f.bucket_at;
    delete from ripresa.history_moves as m where m.task_id = p_id and m.from_bucket = v_src.id;
  end if;
  return jsonb_build_object('moved', v_out.o_moved, 'done', case when v_out.o_left then 0 else 1 end);
end $$;

-- Whether sealed bucket p_id has a pin (P2, step 4): a history_moves row naming it as a task's
-- bucket or a keep-move's source, a marked task's included, or an owner's budget pin; each one probe
-- of a key: scalar subqueries with LIMIT 1, never EXISTS, which the planner may turn into a hashed
-- subplan reading the whole index once this is inlined into a statement over several buckets.
create function ripresa.history_bucket_pinned(p_id bigint) returns boolean
language sql stable
as $$
  select (select m.task_id from ripresa.history_moves as m where m.bucket = p_id limit 1) is not null
      or (select m.task_id from ripresa.history_moves as m where m.from_bucket = p_id limit 1) is not null
      or (select o.task_id from ripresa.budget_owners as o where o.bucket = p_id limit 1) is not null
$$;

-- A detached bucket's tables, dropped (P2, step 5's last part) once B4's maintainer has detached
-- them and marked the bucket detached: each table's lock NOWAIT, in the caller's exception scope.
-- Composed from the twin's name and the bucket's id only. Returns how many it dropped.
create function ripresa.history_drop_detached(p_bucket bigint) returns int
language plpgsql
as $$
declare
  v_twin regclass;
  v_name text;
  v_n int := 0;
begin
  for v_twin in select 'ripresa.finished'::regclass union all select m.twin from ripresa.history_members() as m loop
    v_name := (select c.relname from pg_catalog.pg_class as c where c.oid = v_twin) || '_' || p_bucket;
    continue when not exists (select 1 from pg_catalog.pg_class as c
                              where c.relnamespace = 'ripresa'::regnamespace and c.relname = v_name);
    execute format('lock table ripresa.%I in access exclusive mode nowait', v_name);
    execute format('drop table ripresa.%I', v_name);
    v_n := v_n + 1;
  end loop;
  return v_n;
end $$;

-- The bucket job's work on sealed and detached buckets, after the closings, within the scopes left
-- (p_budget) and the tick's time (p_end; the first item always runs). Each keep-move's transaction
-- and each later batch is one exception scope (rule a), the rows they take without waiting (rule c);
-- a task that raises is reported (maintenance_error) and stops its bucket's scan for the tick (rule
-- d: the bucket waits, and the report says why).
-- 1. Keep-moves under way (history_moves with a source, by source and id): one batch each.
-- 2. Keep scans (P2, step 3) of the sealed buckets not yet scanned whose tasks have no history
--    pending (P3), oldest first: each task by id from keep_after (its partition's id index), asked
--    the keep rule; a kept one is keep-moved to the newest open bucket, looked up after the finished
--    row's lock gave the move its xid, so that bucket's sealing waits for it; when none is open (the
--    clock past every bucket), the scan stops for a later tick. At most tick_batch_size() tasks
--    asked a tick. The progress is written to the bucket's row, whose lock the scan takes first,
--    without waiting (a mover or a retiring holds it: the scan waits a tick).
-- 3. Retiring (P2, step 4) of the sealed buckets whose scan is done: the row's lock in a statement
--    of its own, then, in later statements on fresh snapshots, the pins; unpinned, the bucket is
--    marked retiring with its retire_mark and the bucket signal advanced as the closing does (the
--    ack row without waiting, or the next tick).
-- 4. Drops of detached buckets' tables (each a scope, NOWAIT), then the bucket's row.
create function ripresa.history_bucket_work(p_now timestamptz, p_end timestamptz, p_budget int,
  out o_used int, out o_report jsonb)
language plpgsql
as $$
declare
  v_m record;
  v_s ripresa.history_buckets;
  v_dst ripresa.history_buckets;
  v_t record;
  v_after uuid;
  v_done boolean;
  v_stop boolean := false;
  v_state text;
  v_r jsonb;
  v_n int;
  v_asked int := 0;
  v_kept int := 0;
  v_batches int := 0;
  v_rows bigint := 0;
  v_locked int := 0;
  v_errors int := 0;
  v_retired int := 0;
  v_pinned int := 0;
  v_dropped int := 0;
  v_no_open boolean := false;
  v_seek bigint;
begin
  o_used := 0;
  -- 1. Moves under way.
  for v_m in select m.task_id, m.from_bucket from ripresa.history_moves as m
             where m.from_bucket is not null order by m.from_bucket, m.task_id limit ripresa.tick_batch_size() loop
    exit when o_used >= p_budget or (o_used > 0 and clock_timestamp() >= p_end);
    if (select f.id from ripresa.finished as f where f.id = v_m.task_id for update skip locked) is null
       or (select b.id from ripresa.history_buckets as b where b.id = v_m.from_bucket for update skip locked) is null then
      v_locked := v_locked + 1;
      continue;
    end if;
    o_used := o_used + 1;
    begin
      v_r := ripresa.history_keep_batch(v_m.task_id);
      v_batches := v_batches + 1;
      v_rows := v_rows + (v_r ->> 'moved')::int;
    exception
      when serialization_failure or deadlock_detected then raise;
      when others then
        if ripresa.tick_error_kind(sqlstate) = 'fatal' then raise; end if;
        v_errors := v_errors + 1;
        perform ripresa.maintenance_error('buckets', v_m.task_id, sqlstate, sqlerrm, p_now);
    end;
  end loop;

  -- 2. Keep scans.
  -- Each bucket a seek by id on history_buckets_sealed (rule g), as the loops below.
  v_seek := 0;
  loop
    exit when v_stop;
    select b.* into v_s from ripresa.history_buckets as b where b.state = 'sealed' and b.id > v_seek order by b.id limit 1;
    exit when not found;
    v_seek := v_s.id;
    continue when v_s.keep_scanned;
    -- History pending in the bucket (P3) first: job 72 or the cursor drains it.
    continue when exists (select 1 from ripresa.history_moves as m where m.bucket = v_s.id);
    -- By its key alone, the state checked on the version the lock returns (rule g).
    v_state := (select b.state from ripresa.history_buckets as b where b.id = v_s.id for update skip locked);
    if v_state is distinct from 'sealed' then
      v_locked := v_locked + 1;
      continue;
    end if;
    v_after := coalesce(v_s.keep_after, '00000000-0000-0000-0000-000000000000');
    v_done := false;
    loop
      if v_asked >= ripresa.tick_batch_size() or (v_asked > 0 and clock_timestamp() >= p_end) then
        v_stop := true;
        exit;
      end if;
      select f.id, f.cascade_pending, f.parent_id, f.deleting into v_t from ripresa.finished as f
      where f.bucket_at >= v_s.lo and f.bucket_at < v_s.hi and f.id > v_after
      order by f.id limit 1;
      if not found then
        v_done := true;
        exit;
      end if;
      v_asked := v_asked + 1;
      if not v_t.deleting and ripresa.history_keep_needed(v_t.id, v_t.cascade_pending, v_t.parent_id) then
        if o_used >= p_budget then
          v_stop := true;
          exit;
        end if;
        if (select f.id from ripresa.finished as f
            where f.id = v_t.id and f.bucket_at >= v_s.lo and f.bucket_at < v_s.hi for update skip locked) is null then
          v_locked := v_locked + 1;
          v_stop := true;
          exit;
        end if;
        -- The destination, after the lock gave the move its xid: the newest open bucket.
        select b.* into v_dst from ripresa.history_buckets as b where b.state = 'open' order by b.hi desc limit 1;
        if v_dst.id is null then
          v_no_open := true;
          v_stop := true;
          exit;
        end if;
        o_used := o_used + 1;
        begin
          v_n := ripresa.history_keep_move(v_t.id, v_s, v_dst);
          if v_n >= 0 then
            v_kept := v_kept + 1;
            v_rows := v_rows + v_n;
          end if;
        exception
          when serialization_failure or deadlock_detected then raise;
          when others then
            if ripresa.tick_error_kind(sqlstate) = 'fatal' then raise; end if;
            v_errors := v_errors + 1;
            perform ripresa.maintenance_error('buckets', v_t.id, sqlstate, sqlerrm, p_now);
            v_stop := true;
            exit;
        end;
      end if;
      v_after := v_t.id;
    end loop;
    update ripresa.history_buckets as b
    set keep_after = nullif(v_after, '00000000-0000-0000-0000-000000000000'), keep_scanned = v_done
    where b.id = v_s.id;
  end loop;

  -- 3. Retiring.
  v_seek := 0;
  loop
    select b.* into v_s from ripresa.history_buckets as b where b.state = 'sealed' and b.id > v_seek order by b.id limit 1;
    exit when not found;
    v_seek := v_s.id;
    continue when not (select b.keep_scanned from ripresa.history_buckets as b where b.id = v_s.id);
    -- The first statement only locks the row (P2, step 4).
    v_state := (select b.state from ripresa.history_buckets as b where b.id = v_s.id for update skip locked);
    if v_state is distinct from 'sealed' then
      v_locked := v_locked + 1;
      continue;
    end if;
    -- Later statements, each on a snapshot taken after the lock was granted: the pins.
    if ripresa.history_bucket_pinned(v_s.id) then
      v_pinned := v_pinned + 1;
      continue;
    end if;
    exit when (select a.one from ripresa.bucket_ack as a for update skip locked) is null;
    update ripresa.history_buckets as b set state = 'retiring', retire_mark = pg_current_xact_id(), retired_at = p_now
    where b.id = v_s.id and b.state = 'sealed';
    update ripresa.bucket_ack as a set signal = nextval('ripresa.bucket_signal');
    v_retired := v_retired + 1;
  end loop;

  -- 4. Detached buckets' tables.
  v_seek := 0;
  loop
    select b.* into v_s from ripresa.history_buckets as b where b.state = 'detached' and b.id > v_seek order by b.id limit 1;
    exit when not found;
    v_seek := v_s.id;
    exit when o_used >= p_budget or (o_used > 0 and clock_timestamp() >= p_end);
    o_used := o_used + 1;
    begin
      v_dropped := v_dropped + ripresa.history_drop_detached(v_s.id);
      delete from ripresa.history_buckets as b where b.id = v_s.id and b.state = 'detached';
    exception
      when lock_not_available then
        v_locked := v_locked + 1;
    end;
  end loop;

  o_report := jsonb_build_object('keep_asked', v_asked, 'kept', v_kept, 'keep_batches', v_batches,
    'keep_rows', v_rows, 'keep_no_open_bucket', v_no_open, 'retired', v_retired, 'pinned', v_pinned,
    'dropped', v_dropped, 'keep_errors', v_errors, 'locked', v_locked, 'more', v_stop);
end $$;

-- When the bucket job's next item falls due: the end of the oldest open bucket (its closing), or,
-- while the cap allows another bucket, when the last one comes within the horizon; now while a
-- keep-move is under way, a sealed bucket's scan isn't done or it is unpinned (retiring is due), or
-- a detached bucket's tables are left (each a probe by key; sealed buckets are at most the cap).
create function ripresa.history_buckets_next_due(p_now timestamptz) returns timestamptz
language plpgsql stable
as $$
begin
  return least(
    (select b.hi from ripresa.history_buckets as b where b.state = 'open' order by b.hi limit 1),
    case when ripresa.history_attached() < ripresa.history_cap() then
      (select max(b.hi) from ripresa.history_buckets as b where b.id > 0)
        - make_interval(secs => ripresa.history_longest_ms() / 1000.0) - 2 * ripresa.history_width() end,
    -- Each existence test a seek with a key condition and LIMIT 1 (rule g; never EXISTS, which the
    -- planner may hash into a read of the whole index): bucket ids start at 1, and an open bucket's
    -- end is a finite time.
    case when (select m.task_id from ripresa.history_moves as m where m.from_bucket > 0 limit 1) is not null
           or (select b.id from ripresa.history_buckets as b where b.state = 'detached' and b.id > 0 limit 1) is not null
           or (select b.id from ripresa.history_buckets as b
               where b.state = 'sealed' and b.id > 0
                 and case when b.keep_scanned then not ripresa.history_bucket_pinned(b.id)
                          else (select m.task_id from ripresa.history_moves as m where m.bucket = b.id limit 1) is null
                               and (select o.id from ripresa.history_buckets as o
                                    where o.state = 'open' and o.hi > timestamptz '-infinity' limit 1) is not null end
               limit 1) is not null
         then p_now end);
end $$;

-- The bucket job (lock 73): READ COMMITTED only, skipped and reported otherwise (B, "Where the drop
-- runs"). Each bucket it attaches is an exception scope (history_buckets_ahead), so it is in
-- tick_jobs() with its minimum share (rule a); a detach that holds lock 71 or the parent's lock is
-- reported (attach_held, attach_locked: rule e), and the job's next_due_at stays its own probe's.
create function ripresa.tick_buckets(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
set plan_cache_mode = force_generic_plan
as $$
declare
  v_run ripresa.tick_run;
  v_caught boolean;
  v_closed int;
  v_ahead record;
  v_work record;
  v_due timestamptz;
  v_reached boolean;
begin
  if current_setting('transaction_isolation') <> 'read committed' then
    return ripresa.tick_skipped(ripresa.history_buckets_next_due(p_now))
      || jsonb_build_object('reason', 'the bucket job runs at READ COMMITTED only');
  end if;
  if not ripresa.tick_lock(73) then
    return ripresa.tick_skipped(ripresa.history_buckets_next_due(p_now));
  end if;
  v_run := ripresa.tick_start(73, 'buckets', p_subxacts, false, p_now, '{}');
  v_caught := ripresa.catch_up_bucket_signal();
  -- Idle (bench gate, tick_idle_buffers): nothing falls due before history_buckets_next_due says and
  -- no sealed bucket waits for its scan, its pins or its retiring, so attaching, closing and the
  -- work on sealed and detached buckets would each find nothing to do. Only the probes then; the
  -- report says what those three steps would have said. Below the cap, next_due includes the time
  -- the last bucket stops reaching the horizon (the longest retention plus two buckets), so a due
  -- after p_now means it reaches it and history_buckets_ahead's loop wouldn't run. At the cap
  -- (a fresh install is at it), next_due leaves that out: past the middle of the current bucket the
  -- horizon wants one bucket more than the cap allows (history_ensure_buckets, 070), which the job
  -- can't make until the oldest bucket retires, so its loop would only stop at the cap, and the job
  -- waits for the next item instead of taking its full path every tick there (it took 24 buffers
  -- more in the second day of a two-day bucket than in the first). The horizon's probe runs either
  -- way, for the report's cap_reached, so an idle tick costs the same wherever now falls.
  v_due := ripresa.history_buckets_next_due(p_now);
  if v_due > p_now
     and (select b.id from ripresa.history_buckets as b where b.state = 'sealed' and b.id > 0 limit 1) is null then
    v_reached := (select max(b.hi) from ripresa.history_buckets as b where b.id > 0)
                   >= least(p_now + make_interval(secs => ripresa.history_longest_ms() / 1000.0) + 2 * ripresa.history_width(),
                            timestamptz '9999-12-31 00:00:00+00');
    v_run.batches := 1;
    return ripresa.tick_report(v_run, v_due, jsonb_build_object(
      'created', 0, 'closed', 0, 'cap_reached', not coalesce(v_reached, false), 'attach_held', false, 'attach_locked', false,
      'signal_caught_up', v_caught, 'keep_asked', 0, 'kept', 0, 'keep_batches', 0, 'keep_rows', 0,
      'keep_no_open_bucket', false, 'retired', 0, 'pinned', 0, 'dropped', 0));
  end if;
  select x.o_made, x.o_capped, x.o_held, x.o_locked, x.o_used into v_ahead
  from ripresa.history_buckets_ahead(p_now, v_run.budget) as x;
  v_run.used := v_ahead.o_used;
  v_closed := ripresa.history_close_due(p_now);
  select x.o_used, x.o_report into v_work
  from ripresa.history_bucket_work(p_now, p_budget_end, v_run.budget - v_run.used) as x;
  v_run.used := v_run.used + v_work.o_used;
  v_run.more := (v_work.o_report ->> 'more')::boolean;
  v_run.errors := (v_work.o_report ->> 'keep_errors')::int;
  v_run.locked := (v_work.o_report ->> 'locked')::int;
  v_run.batches := 1;
  return ripresa.tick_report(v_run, ripresa.history_buckets_next_due(p_now), jsonb_build_object(
    'created', v_ahead.o_made, 'closed', v_closed, 'cap_reached', v_ahead.o_capped,
    'attach_held', v_ahead.o_held, 'attach_locked', v_ahead.o_locked, 'signal_caught_up', v_caught)
    || (v_work.o_report - 'more' - 'keep_errors' - 'locked'));
end $$;
