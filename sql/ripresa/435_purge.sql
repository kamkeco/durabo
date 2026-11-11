-- purge (E17): an administrator deletes finished tasks before their time, from the finished tables
-- (L2: ripresa.finished's partitions or the overflow table) with their history in every place, live
-- and finished, keeping each task's idempotency key reserved as retention_rows does
-- (430_tick_retention.sql): until greatest(deletion, expire_at) plus the task's retention.
-- Contract: "Upgrades and history (E17)", "Purging finished tasks".

-- The rows of history (checkpoints, attempts, messages, recorded child results, and E22's log
-- entries, log directory rows, log counts, stream chunks and stream heads, in every place) that one
-- purge call reads and deletes at most, each row counting once. A task whose history doesn't fit what is
-- left of it, or whose fit only a read past it would tell, isn't deleted by the call: its expire_at
-- becomes now, and the retention job deletes it in batches.
create function ripresa.purge_row_budget() returns int
language sql immutable
as $$ select 10000 $$;

-- A task's rows of history, counted up to p_limit: probes by its id, each bounded (rule g). A
-- finished task's history is in its bucket's twins (E17, L2), and what its move left pending, or
-- all of it for an overflow task, in the live tables: both are counted.
create function ripresa.purge_history(p_task_id uuid, p_limit int) returns int
language plpgsql stable
as $$
declare
  v_n int;
begin
  v_n := (select count(*) from (select 1 from ripresa.checkpoints as c where c.task_id = p_task_id limit p_limit) as x);
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.attempts as a where a.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.messages as m where m.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    -- In the primary key's order (rule g): wait_results_child, led by child_id, would answer a
    -- probe by task_id on statistics taken before a parent recorded a child (430's retention runs
    -- this in tick).
    v_n := v_n + (select count(*) from (select 1 from ripresa.wait_results as r where r.task_id = p_task_id
                                        order by r.seq, r.idx limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.finished_checkpoints as c where c.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.finished_attempts as a where a.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.finished_messages as m where m.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.finished_wait_results as r where r.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.log_entries as e where e.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.logs as g where g.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.log_counts as n where n.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.stream_chunks as s where s.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.stream_heads as h where h.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  -- E22's budgets the task owns (at most 8) and their pin, which purge_finished deletes with it
  -- (340_budgets.sql), so a batch's rows count them (rule f).
  if v_n < p_limit then
    v_n := v_n + (select count(*) + case when count(*) > 0 then 1 else 0 end
                  from (select 1 from ripresa.budgets as b where b.owner = p_task_id limit 8) as x);
  end if;
  -- E22's members' finished twins (E17's layout): the rows, then the heads, moved whole.
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.finished_log_entries as e where e.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.finished_stream_chunks as s where s.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.finished_logs as g where g.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.finished_log_counts as n where n.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.finished_stream_heads as h where h.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  return v_n;
end $$;

-- The finished tasks among p_ids (E17, L2: in ripresa.finished or the overflow table), with what
-- purge reads of them, in one statement.
create function ripresa.purge_rows(p_ids uuid[])
returns table (id uuid, queue text, task text, state text, idempotency_key text, finished_at timestamptz,
  expire_at timestamptz, bucket bigint)
language sql stable
as $$
  select f.id, f.queue, f.task, f.state, f.idempotency_key, f.finished_at, f.expire_at, f.bucket
  from ripresa.finished as f where f.id = any (p_ids)
  union all
  select f.id, f.queue, f.task, f.state, f.idempotency_key, f.finished_at, f.expire_at, f.bucket
  from ripresa.finished_overflow as f where f.id = any (p_ids)
$$;

-- Deletes finished tasks p_ids, which the caller holds, with every row of their history, live and
-- finished (the caller counted them within its budget), each row taken without waiting, then each
-- task of which no history, wait or lease is left, keeping its key reserved as retention_rows does
-- (430_tick_retention.sql) and deleting its rows in the side tables. Returns the ids deleted. A
-- task whose history another transaction holds a row of stays, marked (deleting, B4-R3) once any
-- of its history is gone, and the caller schedules it. A finished twin's rows are taken by
-- (tableoid, ctid): a ctid alone names a row in each partition. E22's heads (stream_heads, logs,
-- log_counts, live or finished) go only for a task none of whose rows members has a row left, wait
-- or lease, in the statements before its row's (E17's B, "History tables are a list": deletion
-- with the task only), so a task that stays keeps its heads.
create function ripresa.purge_finished(p_ids uuid[], p_now timestamptz) returns uuid[]
language plpgsql
as $$
declare
  v_clear uuid[];
  v_gone uuid[];
  v_hit uuid[] := '{}';
  v_more uuid[];
  v_moved boolean := (select true from ripresa.purge_expiry limit 1) is not null;
  v_queues text[];
  v_keys text[];
  v_finished timestamptz[];
  v_buckets bigint[];
  v_due timestamptz[];
  v_expire timestamptz[];
  v_i int;
begin
  with d as (delete from ripresa.checkpoints as c where c.ctid = any (array(
               select x.ctid from ripresa.checkpoints as x where x.task_id = any (p_ids) for update skip locked))
             returning c.task_id)
  select array(select distinct d.task_id from d) into v_more;
  v_hit := v_hit || v_more;
  with d as (delete from ripresa.attempts as c where c.ctid = any (array(
               select x.ctid from ripresa.attempts as x where x.task_id = any (p_ids) for update skip locked))
             returning c.task_id)
  select array(select distinct d.task_id from d) into v_more;
  v_hit := v_hit || v_more;
  with d as (delete from ripresa.messages as c where c.ctid = any (array(
               select x.ctid from ripresa.messages as x where x.task_id = any (p_ids) for update skip locked))
             returning c.task_id)
  select array(select distinct d.task_id from d) into v_more;
  v_hit := v_hit || v_more;
  with d as (delete from ripresa.wait_results as c where c.ctid = any (array(
               select x.ctid from ripresa.wait_results as x where x.task_id = any (p_ids)
               order by x.task_id, x.seq, x.idx for update skip locked))
             returning c.task_id)
  select array(select distinct d.task_id from d) into v_more;
  v_hit := v_hit || v_more;
  with d as (delete from ripresa.finished_checkpoints as c using (
               select x.tableoid as o, x.ctid as r from ripresa.finished_checkpoints as x
               where x.task_id = any (p_ids) for update skip locked) as k
             where c.tableoid = k.o and c.ctid = k.r returning c.task_id)
  select array(select distinct d.task_id from d) into v_more;
  v_hit := v_hit || v_more;
  with d as (delete from ripresa.finished_attempts as c using (
               select x.tableoid as o, x.ctid as r from ripresa.finished_attempts as x
               where x.task_id = any (p_ids) for update skip locked) as k
             where c.tableoid = k.o and c.ctid = k.r returning c.task_id)
  select array(select distinct d.task_id from d) into v_more;
  v_hit := v_hit || v_more;
  with d as (delete from ripresa.finished_messages as c using (
               select x.tableoid as o, x.ctid as r from ripresa.finished_messages as x
               where x.task_id = any (p_ids) for update skip locked) as k
             where c.tableoid = k.o and c.ctid = k.r returning c.task_id)
  select array(select distinct d.task_id from d) into v_more;
  v_hit := v_hit || v_more;
  with d as (delete from ripresa.finished_wait_results as c using (
               select x.tableoid as o, x.ctid as r from ripresa.finished_wait_results as x
               where x.task_id = any (p_ids) for update skip locked) as k
             where c.tableoid = k.o and c.ctid = k.r returning c.task_id)
  select array(select distinct d.task_id from d) into v_more;
  v_hit := v_hit || v_more;
  -- E22's rows members (a log's entries, a stream's chunks), live and finished.
  with d as (delete from ripresa.log_entries as c where c.ctid = any (array(
               select x.ctid from ripresa.log_entries as x where x.task_id = any (p_ids) for update skip locked))
             returning c.task_id)
  select array(select distinct d.task_id from d) into v_more;
  v_hit := v_hit || v_more;
  with d as (delete from ripresa.stream_chunks as c where c.ctid = any (array(
               select x.ctid from ripresa.stream_chunks as x where x.task_id = any (p_ids) for update skip locked))
             returning c.task_id)
  select array(select distinct d.task_id from d) into v_more;
  v_hit := v_hit || v_more;
  with d as (delete from ripresa.finished_log_entries as c using (
               select x.tableoid as o, x.ctid as r from ripresa.finished_log_entries as x
               where x.task_id = any (p_ids) for update skip locked) as k
             where c.tableoid = k.o and c.ctid = k.r returning c.task_id)
  select array(select distinct d.task_id from d) into v_more;
  v_hit := v_hit || v_more;
  with d as (delete from ripresa.finished_stream_chunks as c using (
               select x.tableoid as o, x.ctid as r from ripresa.finished_stream_chunks as x
               where x.task_id = any (p_ids) for update skip locked) as k
             where c.tableoid = k.o and c.ctid = k.r returning c.task_id)
  select array(select distinct d.task_id from d) into v_more;
  v_hit := v_hit || v_more;
  -- The tasks with no rows member's row, wait or lease left. Each of p_ids probed by its id in
  -- either finished table (rule g): purge_rows' `id = any (p_ids)`, inlined here where only the id is
  -- read, was planned on 15 and 16 as a full index-only scan of every partition's parent_id index,
  -- filtering on id (maintenance/plans, grown and shrunk).
  v_clear := array(
    select f.id from unnest(p_ids) as f(id)
    where ((select 1 from ripresa.finished as y where y.id = f.id limit 1) is not null
           or (select 1 from ripresa.finished_overflow as y where y.id = f.id limit 1) is not null)
      and (select 1 from ripresa.checkpoints as c where c.task_id = f.id limit 1) is null
      and (select 1 from ripresa.attempts as a where a.task_id = f.id limit 1) is null
      and (select 1 from ripresa.messages as m where m.task_id = f.id limit 1) is null
      and (select 1 from ripresa.wait_results as r where r.task_id = f.id order by r.seq, r.idx limit 1) is null
      and (select 1 from ripresa.log_entries as e where e.task_id = f.id limit 1) is null
      and (select 1 from ripresa.stream_chunks as s where s.task_id = f.id limit 1) is null
      and (select 1 from ripresa.finished_checkpoints as c where c.task_id = f.id limit 1) is null
      and (select 1 from ripresa.finished_attempts as a where a.task_id = f.id limit 1) is null
      and (select 1 from ripresa.finished_messages as m where m.task_id = f.id limit 1) is null
      and (select 1 from ripresa.finished_wait_results as r where r.task_id = f.id limit 1) is null
      and (select 1 from ripresa.finished_log_entries as e where e.task_id = f.id limit 1) is null
      and (select 1 from ripresa.finished_stream_chunks as s where s.task_id = f.id limit 1) is null
      and (select 1 from ripresa.waits as w where w.task_id = f.id) is null
      and (select 1 from ripresa.leases as l where l.task_id = f.id) is null);
  -- Their heads, in every place: a bucketed task's are in its bucket's twins, an overflow (or
  -- resumed and refinished) task's live.
  if cardinality(v_clear) > 0 then
    with d as (delete from ripresa.stream_heads as c where c.ctid = any (array(
                 select x.ctid from ripresa.stream_heads as x where x.task_id = any (v_clear) for update skip locked))
               returning c.task_id)
    select array(select distinct d.task_id from d) into v_more;
    v_hit := v_hit || v_more;
    with d as (delete from ripresa.logs as c where c.ctid = any (array(
                 select x.ctid from ripresa.logs as x where x.task_id = any (v_clear) for update skip locked))
               returning c.task_id)
    select array(select distinct d.task_id from d) into v_more;
    v_hit := v_hit || v_more;
    with d as (delete from ripresa.log_counts as c where c.ctid = any (array(
                 select x.ctid from ripresa.log_counts as x where x.task_id = any (v_clear) for update skip locked))
               returning c.task_id)
    select array(select distinct d.task_id from d) into v_more;
    v_hit := v_hit || v_more;
    with d as (delete from ripresa.finished_stream_heads as c using (
                 select x.tableoid as o, x.ctid as r from ripresa.finished_stream_heads as x
                 where x.task_id = any (v_clear) for update skip locked) as k
               where c.tableoid = k.o and c.ctid = k.r returning c.task_id)
    select array(select distinct d.task_id from d) into v_more;
    v_hit := v_hit || v_more;
    with d as (delete from ripresa.finished_logs as c using (
                 select x.tableoid as o, x.ctid as r from ripresa.finished_logs as x
                 where x.task_id = any (v_clear) for update skip locked) as k
               where c.tableoid = k.o and c.ctid = k.r returning c.task_id)
    select array(select distinct d.task_id from d) into v_more;
    v_hit := v_hit || v_more;
    with d as (delete from ripresa.finished_log_counts as c using (
                 select x.tableoid as o, x.ctid as r from ripresa.finished_log_counts as x
                 where x.task_id = any (v_clear) for update skip locked) as k
               where c.tableoid = k.o and c.ctid = k.r returning c.task_id)
    select array(select distinct d.task_id from d) into v_more;
    v_hit := v_hit || v_more;
  end if;
  -- The tasks with nothing left that names them; the side tables follow the rows the deletes
  -- returned, so a row the guard (finished_retention_guard, 500_waits.sql) keeps keeps them too.
  with gone as (
    select f.id from unnest(v_clear) as f(id)
    where (select 1 from ripresa.stream_heads as h where h.task_id = f.id) is null
      and (select 1 from ripresa.logs as g where g.task_id = f.id limit 1) is null
      and (select 1 from ripresa.log_counts as n where n.task_id = f.id) is null
      and (select 1 from ripresa.finished_stream_heads as h where h.task_id = f.id limit 1) is null
      and (select 1 from ripresa.finished_logs as g where g.task_id = f.id limit 1) is null
      and (select 1 from ripresa.finished_log_counts as n where n.task_id = f.id limit 1) is null
  ), bucketed as (
    delete from ripresa.finished as f where f.id = any (array(select g.id from gone as g))
    returning f.id, f.queue, f.idempotency_key, f.finished_at, f.expire_at, f.bucket
  ), overflowed as (
    delete from ripresa.finished_overflow as f where f.id = any (array(select g.id from gone as g))
    returning f.id, f.queue, f.idempotency_key, f.finished_at, f.expire_at, f.bucket
  ), d as (
    select x.id, x.queue, x.idempotency_key, x.finished_at, x.bucket, x.expire_at as due_at,
           case when v_moved and x.idempotency_key is not null
                then coalesce((select p.expire_at from ripresa.purge_expiry as p
                               where p.task_id = x.id and p.finished_at = x.finished_at), x.expire_at)
                else x.expire_at end as expire_at
    from (select * from bucketed union all select * from overflowed) as x
  ), moved as (
    delete from ripresa.purge_expiry as p where v_moved and p.task_id = any (array(select g.id from d as g))
    ), deferred as (
      delete from ripresa.retention_deferred as r where r.task_id = any (array(select g.id from d as g))
    ), moves as (
    delete from ripresa.history_moves as m where m.task_id = any (array(select g.id from d as g))
    ), parents as (
      delete from ripresa.final_parents as p where p.task_id = any (array(select g.id from d as g))
    )
  select coalesce(array_agg(d.id), '{}'), coalesce(array_agg(d.queue), '{}'), coalesce(array_agg(d.idempotency_key), '{}'),
           coalesce(array_agg(d.finished_at), '{}'), coalesce(array_agg(d.bucket), '{}'), coalesce(array_agg(d.due_at), '{}'),
           coalesce(array_agg(d.expire_at), '{}')
    into v_gone, v_queues, v_keys, v_finished, v_buckets, v_due, v_expire
  from d;
    -- Each by its key (rule g: a join of these tables with the deleted rows is planned, on stale
  -- statistics, as a scan of the whole index; tick's retention runs this too, 430): the reservation
    -- one probe a task with a key, its due entry and its owner's pin by their ctids, found by key.
  for v_i in 1 .. cardinality(v_gone) loop
    continue when v_keys[v_i] is null;
      update ripresa.idempotency_keys as k
      set expires_at = coalesce(ripresa.add_ms_saturating(greatest(p_now, v_expire[v_i]),
                                ripresa.ms_between(v_finished[v_i], v_expire[v_i])), p_now)
    where k.queue = v_queues[v_i] and k.key = v_keys[v_i] and k.task_id = v_gone[v_i];
  end loop;
  delete from ripresa.retention_due as r
  where r.ctid = any (array(
    select x.ctid from unnest(v_due, v_gone) as u(e, i)
    cross join lateral (select r2.ctid from ripresa.retention_due as r2 where r2.expire_at = u.e and r2.task_id = u.i offset 0) as x));
  delete from ripresa.budget_owners as o
  where o.ctid = any (array(
    select x.ctid from unnest(v_buckets, v_gone) as u(b, i)
    cross join lateral (select o2.ctid from ripresa.budget_owners as o2 where o2.bucket = u.b and o2.task_id = u.i offset 0) as x));
  -- E22's budgets the deleted tasks owned (task, and tree for a root: 340_budgets.sql), with their
  -- pins above, each a probe of budgets_owner; key budgets are shared and stay. A root goes only
  -- after its descendants (the keep rule), so no hold names a tree budget deleted here.
  delete from ripresa.budgets as b
  where b.id = any (array(select x.id from unnest(v_gone) as g(id)
                          cross join lateral (select x.id from ripresa.budgets as x where x.owner = g.id offset 0) as x));
  -- The mark (B4-R3): a task whose history went in part and whose row stays.
  v_hit := array(select distinct h from unnest(v_hit) as h where h <> all (v_gone));
  if cardinality(v_hit) > 0 then
    update ripresa.finished as f set deleting = true where f.id = any (v_hit) and not f.deleting;
    update ripresa.finished_overflow as f set deleting = true where f.id = any (v_hit) and not f.deleting;
  end if;
  return v_gone;
end $$;

-- Deletes finished tasks now, with their history: at most 1,000 ids a call, with a reason of 1 to
-- 1,000 bytes. Each task and its reservation are taken without waiting, in id order. One row per
-- distinct id, in id order, with its status:
-- - purged: deleted, with its history (purge_finished);
-- - scheduled: its history didn't fit what was left of the call's row budget (purge_row_budget),
--   every row the call reads counting, or another transaction held a row of it, so it isn't
--   deleted by the call: its expire_at becomes now (at max_ts(), its finished_at), it joins the
--   row-delete cursor's due list, and retention deletes it in batches (E17, B3; its key's
--   reservation stays what it was: purge_expiry, 430_tick_retention.sql);
-- - kept: E06's keep rule keeps it (retention_keeps, asked holding its row);
-- - locked: another transaction holds the task or its reservation;
-- - not_finished or not_found.
-- Each task purged or scheduled gets one audit row, like cancel's: the caller, on_behalf_of (the
-- session's ripresa.on_behalf_of), and the reason, status, queue, task name and final state.
create function ripresa_v1.purge(p_task_ids uuid[], p_reason text)
returns table (task_id uuid, status text)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_ids uuid[];
  v_live uuid[];
  v_gone uuid[];
  v_locked uuid[];
  v_found uuid[];
  v_final uuid[];
  v_kept uuid[];
  v_free uuid[];
  v_held uuid[];
  v_now timestamptz;
  v_left int := ripresa.purge_row_budget();
  v_room int := 0;
  v_n int;
  v_id uuid;
  v_fits uuid[] := '{}';
  v_late uuid[] := '{}';
  v_info jsonb;
begin
  if p_task_ids is null then
    perform ripresa.invalid('task_ids', 'must not be null');
  elsif cardinality(p_task_ids) > 1000 then
    perform ripresa.invalid('task_ids', 'at most 1000 ids a call');
  elsif exists (select 1 from unnest(p_task_ids) as i where i is null) then
    perform ripresa.invalid('task_ids', 'must not hold null');
  end if;
  perform ripresa.check_text('reason', p_reason, 1000);
  v_ids := array(select distinct i from unnest(p_task_ids) as i order by i);
  -- The tasks, taken without waiting; one that exists and wasn't taken another transaction holds.
  -- A finished task is in ripresa.finished or the overflow table (E17, L2); one in ripresa.tasks
  -- isn't finished (its final transition moved it).
  v_live := array(select t.id from ripresa.tasks as t where t.id = any (v_ids) order by t.id for update skip locked);
  v_final := array(select f.id from ripresa.finished as f where f.id = any (v_ids) order by f.id for update skip locked)
    || array(select f.id from ripresa.finished_overflow as f where f.id = any (v_ids) order by f.id for update skip locked);
  v_final := array(select i from unnest(v_final) as i order by i);
  v_locked := v_live || v_final;
  v_found := v_locked
    || array(select t.id from ripresa.tasks as t where t.id = any (v_ids) and t.id <> all (v_locked))
    || array(select f.id from ripresa.purge_rows(v_ids) as f where f.id <> all (v_locked));
  -- The time of the deletion: the fence clock, read once the rows are locked (section 1).
  v_now := ripresa.fence_now();
  v_kept := array(select i from unnest(v_final) as i where ripresa.retention_keeps(i));
  v_free := array(select i from unnest(v_final) as i where i <> all (v_kept) order by i);
  -- Each task's own reservation, taken without waiting as retention takes it (retention_batch): a
  -- task whose reservation another transaction holds stays.
  v_held := array(select k.task_id from ripresa.idempotency_keys as k
                  where k.task_id = any (v_free)
                    and (k.queue, k.key) = (select t.queue, t.idempotency_key from ripresa.purge_rows(array[k.task_id]) as t)
                  order by k.task_id for update skip locked);
  v_held := array(select t.id from ripresa.purge_rows(v_free) as t left join unnest(v_held) as h (id) on h.id = t.id
                  where t.idempotency_key is null or h.id is not null
                     or (select k.task_id from ripresa.idempotency_keys as k
                         where k.queue = t.queue and k.key = t.idempotency_key and k.task_id = t.id) is null
                  order by t.id);
  -- The budget, task by task in id order, every row read to find out counting: a task's history is
  -- counted up to what is left, so the counts never read past the budget. One whose count stops
  -- short of that fits and goes now; one whose count reaches it may have more, which only another
  -- read would tell, so it is scheduled, as is every task after the budget is spent, unread.
  foreach v_id in array v_held loop
    if v_left = 0 then
      v_late := v_late || v_id;
      continue;
    end if;
    v_n := ripresa.purge_history(v_id, v_left);
    if v_n < v_left then
      v_fits := v_fits || v_id;
      v_room := v_room + v_n;
    else
      v_late := v_late || v_id;
    end if;
    v_left := v_left - v_n;
  end loop;
  v_info := (select jsonb_object_agg(t.id, jsonb_build_object('queue', t.queue, 'task', t.task, 'state', t.state))
             from ripresa.purge_rows(v_held) as t);
  if cardinality(v_fits) > 0 then
    -- Within the rows counted, which are all there are: the call holds each task, and every writer
    -- of a finished task's history holds it too.
    v_gone := ripresa.purge_finished(v_fits, v_now);
    -- A task still here has a wait or a lease left: scheduled with the others.
    v_late := v_late || array(select i from unnest(v_fits) as i where i <> all (v_gone) order by i);
    v_fits := array(select i from unnest(v_fits) as i where i = any (v_gone));
  end if;
  if cardinality(v_late) > 0 then
    -- Each expire_at brought forward to now, or, when now is max_ts(), which as an expire_at never
    -- passes (contract section 4), to its finished_at: the retention job deletes the task then,
    -- unless it finished at the bound itself. A retention of 0 from its finish, so I9 holds. In the
    -- finished tables the task then leaves by the row-delete cursor (E17, B3), its due entry moved
    -- to the new expire_at; its partition key stays.
    insert into ripresa.purge_expiry as p (task_id, finished_at, expire_at)
    select t.id, t.finished_at, t.expire_at from ripresa.purge_rows(v_late) as t
    where t.idempotency_key is not null
      and t.expire_at > case when v_now < ripresa.max_ts() then v_now else t.finished_at end
    on conflict (task_id) do update set finished_at = excluded.finished_at, expire_at = excluded.expire_at
    where p.finished_at is distinct from excluded.finished_at;
    delete from ripresa.retention_due as d using ripresa.purge_rows(v_late) as t
    where d.expire_at = t.expire_at and d.task_id = t.id
      and t.expire_at > case when v_now < ripresa.max_ts() then v_now else t.finished_at end;
    update ripresa.finished as t
    set expire_at = case when v_now < ripresa.max_ts() then greatest(v_now, t.finished_at) else t.finished_at end,
        row_delete = true
    where t.id = any (v_late)
      and t.expire_at > case when v_now < ripresa.max_ts() then v_now else t.finished_at end;
    update ripresa.finished_overflow as t
    set expire_at = case when v_now < ripresa.max_ts() then greatest(v_now, t.finished_at) else t.finished_at end
    where t.id = any (v_late)
      and t.expire_at > case when v_now < ripresa.max_ts() then v_now else t.finished_at end;
    insert into ripresa.retention_due (expire_at, task_id)
    select t.expire_at, t.id from ripresa.purge_rows(v_late) as t
    on conflict do nothing;
  end if;
  perform ripresa.audit('purge', a.id, null,
            coalesce(v_info -> a.id::text, '{}') || jsonb_build_object('status', a.status, 'reason', p_reason))
  from (select f.id, 'purged' as status from unnest(v_fits) as f (id)
        union all
        select l.id, 'scheduled' from unnest(v_late) as l (id)
        order by 1) as a;
  return query
    select i, case when i = any (v_fits) then 'purged'
                   when i = any (v_late) then 'scheduled'
                   when i = any (v_kept) then 'kept'
                   when i <> all (v_found) then 'not_found'
                   when i <> all (v_locked) then 'locked'
                   when i <> all (v_final) then 'not_finished'
                   else 'locked' end
    from unnest(v_ids) as i
    order by i;
end $$;
