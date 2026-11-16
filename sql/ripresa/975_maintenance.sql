-- The owner's maintainer (E17, B4; docs/design/upgrades-and-history.md, B "Where the drop runs, and
-- with what privileges", P2 step 5 "Detach" and "Every result belongs to its bucket's generation").
--
-- tick creates buckets ahead, seals, keep-moves and retires them, and drops detached tables; the
-- one step that needs a client outside any transaction is a partition's DETACH ... CONCURRENTLY.
-- The maintainer is the migration client's loop (A) over ripresa.maintenance_next(): the owner
-- calls it in autocommit (READ COMMITTED), runs the statement it hands out, also in autocommit, and
-- calls again until it returns no row. `ripresa maintain`, a sidecar or a scheduled job, or an SDK
-- worker given an owner connection runs that loop.
--
-- Lock key 71 (ripresa.maintenance_lock_key(), session level): one maintainer at a time, held from
-- the first call that hands out a detach through both phases of DETACH CONCURRENTLY, which the
-- client runs on the same session, until the call that finds nothing left releases it. A migration
-- client holds 70 and 71 for its whole run, so the maintainer skips while one runs; tick's bucket job
-- tries 71 shared before it attaches and skips attaching while the maintainer holds it (440, rule
-- (e)), so a concurrent detach is seldom the parent's NOWAIT. A call that only waits releases it.

-- Whether this session holds key 71. PL/pgSQL, bound when it runs: an install from before E17
-- gets 970 to 974 (and with them maintenance_lock_key) only when it is adopted.
create function ripresa.maintenance_lock_mine() returns boolean
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
begin
  return exists (select 1 from pg_locks as l
                 where l.locktype = 'advisory' and l.pid = pg_backend_pid() and l.granted and l.objsubid = 2
                   and l.classid = ripresa.lock_space()::oid and l.objid = ripresa.maintenance_lock_key()::oid);
end $$;

-- Releases key 71 unless a migration client holds it with 70 (it keeps both for its run).
create function ripresa.maintenance_unlock() returns void
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
begin
  if ripresa.maintenance_lock_mine() and ripresa.migration_locks_mine() < 2 then
    perform pg_advisory_unlock(ripresa.lock_space(), ripresa.maintenance_lock_key());
  end if;
end $$;

-- The finished tables in the order a bucket's partitions detach: the task table first, so no task is
-- visible without its history, then each member's twin in the move's order.
create function ripresa.maintenance_parents()
returns table (parent regclass, n int)
language sql stable
as $$
  select 'ripresa.finished'::regclass, 0
  union all
  select h.twin, (row_number() over (order by h.kind = 'rows', h.position))::int from ripresa.history_tables as h
$$;

-- The next statement of the owner's maintainer, or no row when nothing is left (key 71 then
-- released). Every result is the catalog's or a bucket generation's, so every step is idempotent by
-- construction (review F3):
-- 1. finalize: a detach the catalog shows pending (pg_inherits.inhdetachpending: an interrupted
--    DETACH CONCURRENTLY), `ALTER TABLE parent DETACH PARTITION part FINALIZE`.
-- 2. The oldest bucket due (retiring, or emptied without a maintainer), its row read once without a
--    lock in a statement of its own (a lock would assign an xid first; a call that reads it sealed
--    does nothing for it). Then xact_barrier(moved_mark, p_xids => false), the snapshot step alone,
--    which this call begins after that read saw it retiring (round 3's B1: a pass begun while it
--    was sealed never counts); with no moved_mark nothing moved out, and there's nothing to wait for.
--    waiting: the barrier waits (waiting_for names the backend); the client waits and calls again.
-- 3. The mark again in a later statement: a result for another generation is dropped and the call
--    starts over.
-- 4. detach: its next attached table, `ALTER TABLE parent DETACH PARTITION part CONCURRENTLY`.
-- 5. Every table detached: the bucket's row marked detached by compare-and-set on its state and
--    mark (tick's bucket job drops the tables and the row), then the next bucket.
-- busy: another session holds key 71 (another maintainer, or a migration run): call again later.
-- Each call records its run in history_buckets' row zero (maintained_at, the database clock).
-- Composed from the catalog's names and a bucket's id only, never from client text.
create function ripresa.maintenance_next()
returns table (bucket bigint, phase text, statement text, waiting_for jsonb)
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
#variable_conflict use_column
declare
  v_b record;
  v_r record;
  v_rel regclass;
  v_parent regclass;
  v_name text;
  v_tries int := 0;
begin
  perform ripresa.migration_owner_check();
  if current_setting('transaction_isolation') <> 'read committed' then
    raise exception 'maintenance_next runs at READ COMMITTED, not %', current_setting('transaction_isolation')
      using errcode = 'invalid_transaction_state',
        hint = 'Call it in autocommit: its barrier reads what other sessions are running now.';
  end if;
  if not ripresa.maintenance_lock_mine()
     and not pg_try_advisory_lock(ripresa.lock_space(), ripresa.maintenance_lock_key()) then
    return query select null::bigint, 'busy'::text, null::text, null::jsonb;
    return;
  end if;
  update ripresa.history_buckets as b set maintained_at = ripresa.now() where b.id = 0;

  -- 1. An interrupted detach first.
  select i.inhrelid::regclass, i.inhparent::regclass into v_rel, v_parent
  from ripresa.maintenance_parents() as p
  join pg_catalog.pg_inherits as i on i.inhparent = p.parent
  where i.inhdetachpending
  order by p.n, i.inhrelid
  limit 1;
  if found then
    return query select null::bigint, 'finalize'::text,
      format('alter table %s detach partition %s finalize', ripresa.history_name(v_parent), ripresa.history_name(v_rel)),
      null::jsonb;
    return;
  end if;

  loop
    v_tries := v_tries + 1;
    exit when v_tries > 1000;
    -- 2. The oldest bucket due, read without a lock.
    select b.id, b.state, b.moved_mark into v_b from ripresa.history_buckets as b
    where b.state in ('retiring', 'emptied') and b.id > 0
    order by b.id limit 1;
    exit when not found;
    if v_b.moved_mark is not null then
      select x.passed, x.waiting_for into v_r from ripresa.xact_barrier(v_b.moved_mark, null, false) as x;
      if not v_r.passed then
        perform ripresa.maintenance_unlock();
        return query select v_b.id, 'waiting'::text, null::text, v_r.waiting_for;
        return;
      end if;
    end if;
    -- 3. The same generation, read again in a later statement.
    continue when (select b.moved_mark from ripresa.history_buckets as b
                   where b.id = v_b.id and b.state in ('retiring', 'emptied')) is distinct from v_b.moved_mark
               or not exists (select 1 from ripresa.history_buckets as b
                              where b.id = v_b.id and b.state in ('retiring', 'emptied'));
    -- 4. Its next attached table.
    for v_parent in select p.parent from ripresa.maintenance_parents() as p order by p.n loop
      v_name := (select c.relname from pg_catalog.pg_class as c where c.oid = v_parent) || '_' || v_b.id;
      if exists (select 1 from pg_catalog.pg_inherits as i
                 join pg_catalog.pg_class as c on c.oid = i.inhrelid
                 where i.inhparent = v_parent and c.relnamespace = 'ripresa'::regnamespace and c.relname = v_name) then
        return query select v_b.id, 'detach'::text,
          format('alter table %s detach partition ripresa.%I concurrently', ripresa.history_name(v_parent), v_name),
          null::jsonb;
        return;
      end if;
    end loop;
    -- 5. Every table detached.
    update ripresa.history_buckets as b set state = 'detached'
    where b.id = v_b.id and b.state in ('retiring', 'emptied') and b.moved_mark is not distinct from v_b.moved_mark;
  end loop;
  perform ripresa.maintenance_unlock();
end $$;

-- Whether the owner-run maintainer is missing (B "The status function"; E17's decision 3): a
-- bucket has been due for its detach for longer than a bucket's width, or the cap is reached while
-- buckets the retention job emptied wait for a detach. history_status's "missing", and the scrape's
-- ripresa_maintainer_missing (905_metrics_read.sql).
-- One pass over the rows tick records, history_buckets (at most the cap's attached and the detached
-- ones awaiting their drop): the oldest due bucket's retired_at, the attached count and whether one
-- is emptied. PL/pgSQL, so its plan is kept (history_attached, 440): a SQL function with subqueries
-- is planned afresh on every call before PostgreSQL 18, and that planning read each of
-- history_buckets' indexes' metapages, 16 buffers a scrape (the bench gate's metrics_buffers, S10's
-- merge trial). The width, a probe of queues_retention, is read only when a bucket is due.
create function ripresa.history_missing(p_now timestamptz) returns boolean
language plpgsql stable
as $$
declare
  v_due timestamptz;
  v_attached int;
  v_emptied boolean;
begin
  select (array_agg(b.retired_at order by b.id) filter (where b.state in ('retiring', 'emptied')))[1],
         count(*) filter (where b.state <> 'detached'), coalesce(bool_or(b.state = 'emptied'), false)
    into v_due, v_attached, v_emptied
  from ripresa.history_buckets as b where b.id > 0;
  if v_emptied and v_attached >= ripresa.history_cap() then
    return true;
  end if;
  return v_due is not null and v_due < p_now - ripresa.history_width();
end $$;

-- The history layout's status for operators (observer and administrator; B "The status function";
-- E18 exports it as ripresa_maintainer_missing): {
--   "now", "cap" (history_cap()), "attached" (buckets counted against it, emptied ones included),
--   "cap_reached" (no bucket can be created ahead: final transitions past the last go to the
--   overflow table until a maintainer detaches),
--   "due": the oldest bucket due for the maintainer's detach (retiring or emptied) {"bucket",
--   "state", "lo", "hi", "since" (when it retired), "due_ms"}, or null; "due_count" (to 1,000),
--   "emptied" (buckets the retention job emptied row by row without a maintainer, to 1,000),
--   "pinned": sealed buckets held by budget owners, oldest first, {"bucket", "owners"} (10 at most,
--   each count to 1,000),
--   "overflow_rows" (the overflow table's rows, to 1,000; "overflow_capped"),
--   "maintainer": {"last_run", "ms_ago"} (row zero; null before any run),
--   "missing": a bucket has been due for longer than a bucket's width (the SDKs' warning, E18's gauge),
--   or the cap is reached while buckets the retention job emptied wait for a detach,
--   "waiting_for": what each barrier waits for now: "seal" (the oldest closing bucket's), "detach"
--   (the oldest due bucket's), "fence" (the row-delete cursor's published fence: 430's
--   retention_fence_holder), each null when nothing waits (barrier_holder's shape)
-- }. Every read is bounded: the buckets are at most the cap, the counts stop at 1,001 rows.
create function ripresa_v1.history_status()
returns jsonb
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
as $$
declare
  v_now timestamptz := ripresa.now();
  v_due record;
  v_close record;
  v_last timestamptz := (select b.maintained_at from ripresa.history_buckets as b where b.id = 0);
  v_attached int := ripresa.history_attached();
  v_cap int := ripresa.history_cap();
  v_overflow int := (select count(*)::int from (select 1 from ripresa.finished_overflow limit 1001) as x);
begin
  select b.id, b.state, b.lo, b.hi, b.retired_at, b.moved_mark into v_due from ripresa.history_buckets as b
  where b.state in ('retiring', 'emptied') and b.id > 0 order by b.id limit 1;
  select b.id, b.close_mark, b.seal_horizon into v_close from ripresa.history_buckets as b
  where b.state = 'closing' and b.id > 0 order by b.id limit 1;
  return jsonb_build_object(
    'now', ripresa.iso(v_now),
    'cap', v_cap,
    'attached', v_attached,
    'cap_reached', v_attached >= v_cap,
    'due', case when v_due.id is null then null else jsonb_build_object(
      'bucket', v_due.id, 'state', v_due.state, 'lo', ripresa.iso(v_due.lo), 'hi', ripresa.iso(v_due.hi),
      'since', ripresa.iso(v_due.retired_at),
      'due_ms', case when v_due.retired_at is not null then ripresa.ms_between(v_due.retired_at, v_now) end) end,
    'due_count', (select count(*)::int from (select 1 from ripresa.history_buckets as b
                  where b.state in ('retiring', 'emptied') and b.id > 0 limit 1000) as x),
    'emptied', (select count(*)::int from (select 1 from ripresa.history_buckets as b
                where b.state = 'emptied' and b.id > 0 limit 1000) as x),
    'pinned', coalesce((select jsonb_agg(jsonb_build_object('bucket', s.id, 'owners', s.owners) order by s.id)
                        from (select b.id, (select count(*)::int from (select 1 from ripresa.budget_owners as o
                                            where o.bucket = b.id limit 1000) as y) as owners
                              from ripresa.history_buckets as b where b.state = 'sealed' and b.id > 0
                              order by b.id limit 10) as s where s.owners > 0), '[]'::jsonb),
    'overflow_rows', least(v_overflow, 1000),
    'overflow_capped', v_overflow > 1000,
    'maintainer', case when v_last is null then null
                       else jsonb_build_object('last_run', ripresa.iso(v_last), 'ms_ago', ripresa.ms_between(v_last, v_now)) end,
    'missing', ripresa.history_missing(v_now),
    'waiting_for', jsonb_build_object(
      'seal', case when v_close.id is null then null
                   else ripresa.barrier_holder(v_close.close_mark, v_close.seal_horizon, true) end,
      'detach', case when v_due.id is null or v_due.moved_mark is null then null
                     else ripresa.barrier_holder(v_due.moved_mark, null, false) end,
      'fence', ripresa.retention_fence_holder(v_now)));
end $$;
