-- Job 4, retention (T22): finished tasks are deleted, with their history, once their expire_at has
-- passed: finished_at plus their queue's retention_ms when they finished, which every final
-- transition stores (E17), so a change of a queue's retention applies to tasks that finish
-- afterwards. An expire_at at the value profile's last instant, where a retention running past
-- the profile saturates, never passes: such a task stays. Their idempotency key stays reserved for
-- one more retention period, the one fixed into the task (expire_at - finished_at), from its
-- deletion, stored when the task goes, so a later change of the queue's retention doesn't move it
-- either. Then reservations that have run out are dropped, and so are worker registrations not
-- seen for retention_worker_ms() (a week). 405_tick_promote.sql is the template;
-- retention differs in three ways:
-- - The sweep reads tasks_expire (400_tick.sql) in expiry order, every queue at once, from a cursor
--   past what it deleted or set aside, and resumes where the previous tick's budget stopped it. One
--   probe of the first expiry past the cursor says whether anything is due, so an idle pass reads
--   that alone; it is also the next due time.
-- - History first: a task's checkpoints, attempts, messages, recorded child results (E06), message
--   logs and stream (E22) are deleted in bounded chunks, without waiting, before the task row, every row counted against the
--   batch's bound, so a long history or a full mailbox spans several batches or ticks, and the task
--   row goes only once nothing names it: its delete finds nothing else to lock. A deletion that
--   spans batches is one-way once it starts (B4-R3): the transaction that deletes a task's first
--   row of history without its row marks the row (tasks.deleting), and from that commit the task
--   is gone for every action (resume and rerun answer not_found, the keep rule never keeps it).
--   A task deleted whole in one batch is never marked.
-- - The keep rule, ripresa.retention_keeps, asked for each candidate after its row is taken. A
--   kept task is deferred and asked again later; the cursor passes over what the job set aside, so
--   kept tasks don't cost a rescan every tick. It restarts from the start every
--   retention_recheck_ms(), so nothing is passed over for good (a task whose transaction committed
--   its final transition after a pass moved the cursor past its expire_at, say).

-- Whether retention must keep a finished task for now. VOLATILE: E06's implementation, which its
-- 500 file puts in place of this one, takes the rows it reads without waiting and keeps the task
-- when it can't. It must not raise.
create function ripresa.retention_keeps(p_task_id uuid) returns boolean
language sql volatile
as $$ select false $$;

create function ripresa.retention_recheck_ms() returns int
language sql immutable
as $$ select 60000 $$;

-- How long a worker registration (ripresa.workers) stays after its worker was last seen: a week.
-- Workers heartbeat every 5 s, so only an exited process's registration gets that old; a worker
-- that comes back registers again (heartbeat_worker registers an unknown worker).
create function ripresa.retention_worker_ms() returns int
language sql immutable
as $$ select 604800000 $$;

-- When the oldest registration falls due for deletion: one probe of workers_seen
-- (935_reads_fleet.sql), whose first entry is the oldest last_seen_at. Every retention call, and
-- every skipped one, asks it afresh: nothing caches it, so a registration that committed after a
-- call, or was made since, or whose clock was set back, is seen by the next call.
create function ripresa.retention_workers_next() returns timestamptz
language sql stable
as $$
  select ripresa.add_ms_saturating(w.last_seen_at, ripresa.retention_worker_ms())
  from ripresa.workers as w order by w.last_seen_at, w.id limit 1
$$;

-- Whether retention has begun deleting the task's history and left the task row for a later batch
-- (contract section 8, "Retention"): written once, by retention_rows in the transaction that
-- deletes the task's first row of history, never cleared, so the task is gone from that commit on.
-- A column of the task row, so every call that locks the row reads it at every isolation level:
-- under READ COMMITTED the lock waits for the deleting transaction and returns the marked row;
-- under REPEATABLE READ or SERIALIZABLE a snapshot that predates the mark gets 40001 on the lock.
-- E18's state-entry trigger doesn't fire on it: its WHEN clause watches state, queue, task and
-- handler_version only, and the mark changes none of them (nor any other trigger on tasks, all
-- of which are UPDATE OF state or epoch). No index names it, so its write is a HOT update.
alter table ripresa.tasks add column deleting boolean not null default false;

-- Nothing deletes a task's history by cascading from the task row: retention_rows drains every
-- table that names a task first, in bounded chunks taken without waiting, so a table it forgot
-- fails the task's delete loudly (23503) instead of deleting its rows outside the batch's bound,
-- and the report counts what was really deleted. E06's tables (waits, messages, wait_results)
-- declare theirs the same way in 500_waits.sql, and E22's (log_entries, logs, log_counts,
-- stream_chunks, stream_heads) in 320_logs.sql and 330_streams.sql.
alter table ripresa.leases drop constraint leases_task_id_fkey,
  add constraint leases_task_id_fkey foreign key (task_id) references ripresa.tasks (id);
alter table ripresa.attempts drop constraint attempts_task_id_fkey,
  add constraint attempts_task_id_fkey foreign key (task_id) references ripresa.tasks (id);
alter table ripresa.checkpoints drop constraint checkpoints_task_id_fkey,
  add constraint checkpoints_task_id_fkey foreign key (task_id) references ripresa.tasks (id);

-- Rows one retention batch writes for each candidate besides its history (rule f): its task, its
-- reservation, its purge_expiry row and its deferral (set aside, or done with), at most one each.
-- A batch takes at most 50 candidates, so at least 299 of its 500 rows are left for their history,
-- the sweep's cursor taking one more.
create function ripresa.retention_unit_rows() returns int
language sql immutable
as $$ select 4 $$;

-- The sweep's cursor, one row: the position in expiry order (expire_at, id) past which it hasn't
-- looked, every task before it deleted or deferred, and when it restarts from the start. Read
-- without a WHERE clause, as its one heap page, not through its key.
create table ripresa.retention_sweep (
  one boolean primary key default true check (one),
  after_at timestamptz not null default '-infinity',
  after_id uuid not null default '00000000-0000-0000-0000-000000000000',
  recheck_at timestamptz not null default '-infinity'
);
insert into ripresa.retention_sweep (one) values (true);

-- The expire_at that purge (435_purge.sql) brought forward to now, so that this job takes the task
-- at once, kept for the task's key: its reservation is what it would have been had the task kept
-- its expire_at. Written only for a task with a key, and used only while finished_at matches (a
-- task resumed and finished again has an expire_at of its own). Usually empty; deleted with the
-- task.
create table ripresa.purge_expiry (
  task_id uuid primary key,
  finished_at timestamptz not null,
  expire_at timestamptz not null
);

-- retention's set-based statement for one slice of finished tasks the caller holds, reservations
-- included: deletes at most p_room rows of their history (checkpoints, attempts, messages,
-- recorded child results, then E22's log entries, log directory rows and log counts, stream chunks
-- and stream heads), without waiting, then the tasks of which nothing is left in any table
-- that names them (a wait or a lease too), keeping their key reserved for the retention fixed
-- into the task (expire_at - finished_at) past now, or past expire_at for a task gone before it,
-- so a later change of the queue's retention doesn't move it either (nor a purge: purge_expiry). A
-- row another transaction holds keeps its task for a later pass. Counts what a guard trigger lets
-- it delete, never more. Whether a task has history left is a probe by its id (rule g). A task
-- whose history it deleted some of and whose row stays is marked (tasks.deleting), in the same
-- transaction, each by a probe of its id, once: only tasks whose history spans batches pay for it.
create function ripresa.retention_rows(p_ids uuid[], p_now timestamptz, p_room int) returns jsonb
language plpgsql
as $$
declare
  v_n int;
  v_history int;
  v_deleted int;
  -- The tasks whose history the drains deleted rows of, repeats allowed.
  v_hit uuid[];
  v_more uuid[];
  -- Whether any purge moved an expire_at: one look at a table that is usually empty, so that the
  -- slices of a call without one probe nothing more.
  v_moved boolean := (select true from ripresa.purge_expiry limit 1) is not null;
begin
  with d as (
    delete from ripresa.checkpoints as c where c.ctid = any (array(
      select c2.ctid from ripresa.checkpoints as c2 where c2.task_id = any (p_ids)
      limit greatest(p_room, 0) for update skip locked))
    returning c.task_id)
  select count(*), array(select distinct d2.task_id from d as d2) into v_history, v_hit from d;
  with d as (
    delete from ripresa.attempts as a where a.ctid = any (array(
      select a2.ctid from ripresa.attempts as a2 where a2.task_id = any (p_ids)
      limit greatest(p_room - v_history, 0) for update skip locked))
    returning a.task_id)
  select count(*), array(select distinct d2.task_id from d as d2) into v_n, v_more from d;
  v_history := v_history + v_n;
  v_hit := v_hit || v_more;
  with d as (
    delete from ripresa.messages as m where m.ctid = any (array(
      select m2.ctid from ripresa.messages as m2 where m2.task_id = any (p_ids)
      limit greatest(p_room - v_history, 0) for update skip locked))
    returning m.task_id)
  select count(*), array(select distinct d2.task_id from d as d2) into v_n, v_more from d;
  v_history := v_history + v_n;
  v_hit := v_hit || v_more;
  -- In the primary key's order, which wait_results_child (child_id, task_id, recorded) doesn't
  -- give: with statistics taken before a parent recorded a child, a scan of that index for task_id
  -- costs as little as a probe, and reads every recorded result (rule g). So does the probe below.
  with d as (
    delete from ripresa.wait_results as r where r.ctid = any (array(
      select r2.ctid from ripresa.wait_results as r2 where r2.task_id = any (p_ids)
      order by r2.task_id, r2.seq, r2.idx
      limit greatest(p_room - v_history, 0) for update skip locked))
    returning r.task_id)
  select count(*), array(select distinct d2.task_id from d as d2) into v_n, v_more from d;
  v_history := v_history + v_n;
  v_hit := v_hit || v_more;
  -- E22's message logs: the entries, then the directory and the count's witness, which nothing
  -- writes again for a finished task (it appends nothing). Each through its primary key, led by
  -- task_id, without an ORDER BY, which on 15 and 16 would sort every entry of the batch's tasks.
  with d as (
    delete from ripresa.log_entries as e where e.ctid = any (array(
      select e2.ctid from ripresa.log_entries as e2 where e2.task_id = any (p_ids)
      limit greatest(p_room - v_history, 0) for update skip locked))
    returning e.task_id)
  select count(*), array(select distinct d2.task_id from d as d2) into v_n, v_more from d;
  v_history := v_history + v_n;
  v_hit := v_hit || v_more;
  with d as (
    delete from ripresa.logs as g where g.ctid = any (array(
      select g2.ctid from ripresa.logs as g2 where g2.task_id = any (p_ids)
      limit greatest(p_room - v_history, 0) for update skip locked))
    returning g.task_id)
  select count(*), array(select distinct d2.task_id from d as d2) into v_n, v_more from d;
  v_history := v_history + v_n;
  v_hit := v_hit || v_more;
  with d as (
    delete from ripresa.log_counts as n where n.ctid = any (array(
      select n2.ctid from ripresa.log_counts as n2 where n2.task_id = any (p_ids)
      limit greatest(p_room - v_history, 0) for update skip locked))
    returning n.task_id)
  select count(*), array(select distinct d2.task_id from d as d2) into v_n, v_more from d;
  v_history := v_history + v_n;
  v_hit := v_hit || v_more;
  -- E22's stream: the chunks the ring kept, then the head.
  with d as (
    delete from ripresa.stream_chunks as s where s.ctid = any (array(
      select s2.ctid from ripresa.stream_chunks as s2 where s2.task_id = any (p_ids)
      limit greatest(p_room - v_history, 0) for update skip locked))
    returning s.task_id)
  select count(*), array(select distinct d2.task_id from d as d2) into v_n, v_more from d;
  v_history := v_history + v_n;
  v_hit := v_hit || v_more;
  with d as (
    delete from ripresa.stream_heads as h where h.ctid = any (array(
      select h2.ctid from ripresa.stream_heads as h2 where h2.task_id = any (p_ids)
      limit greatest(p_room - v_history, 0) for update skip locked))
    returning h.task_id)
  select count(*), array(select distinct d2.task_id from d as d2) into v_n, v_more from d;
  v_history := v_history + v_n;
  v_hit := v_hit || v_more;
  -- Each task probed by its id, its filters outside the probe (rule g): beside t.id = any (p_ids),
  -- the state filter makes tasks_finished and tasks_expire candidates, which statistics taken
  -- before any task finished cost as empty, and a scan of either reads every finished task.
  with gone as (
    select t.id, t.queue, t.idempotency_key, t.finished_at,
           case when v_moved and t.idempotency_key is not null
                then coalesce((select p.expire_at from ripresa.purge_expiry as p
                               where p.task_id = t.id and p.finished_at = t.finished_at), t.expire_at)
                else t.expire_at end as expire_at
    from unnest(p_ids) as k(id)
    cross join lateral (select t.id, t.state, t.queue, t.idempotency_key, t.finished_at, t.expire_at
                        from ripresa.tasks as t where t.id = k.id offset 0) as t
    where t.state in ('succeeded', 'failed', 'cancelled')
      and (select 1 from ripresa.checkpoints as c where c.task_id = t.id limit 1) is null
      and (select 1 from ripresa.attempts as a where a.task_id = t.id limit 1) is null
      and (select 1 from ripresa.messages as m where m.task_id = t.id limit 1) is null
      and (select 1 from ripresa.wait_results as r where r.task_id = t.id order by r.seq, r.idx limit 1) is null
      and (select 1 from ripresa.log_entries as e where e.task_id = t.id limit 1) is null
      and (select 1 from ripresa.logs as g where g.task_id = t.id limit 1) is null
      and (select 1 from ripresa.log_counts as n where n.task_id = t.id) is null
      and (select 1 from ripresa.stream_chunks as s where s.task_id = t.id limit 1) is null
      and (select 1 from ripresa.stream_heads as h where h.task_id = t.id) is null
      and (select 1 from ripresa.waits as w where w.task_id = t.id) is null
      and (select 1 from ripresa.leases as l where l.task_id = t.id) is null
  ), reserved as (
    update ripresa.idempotency_keys as k
    set expires_at = coalesce(ripresa.add_ms_saturating(greatest(p_now, gone.expire_at),
                                ripresa.ms_between(gone.finished_at, gone.expire_at)), p_now)
    from gone
    where gone.idempotency_key is not null
      and k.queue = gone.queue and k.key = gone.idempotency_key and k.task_id = gone.id
  ), moved as (
    -- By key, never a join, which stale statistics turn into a scan of the whole index (rule g).
    delete from ripresa.purge_expiry as p where v_moved and p.task_id = any (array(select g.id from gone as g))
  )
  delete from ripresa.tasks as t where t.id = any (array(select g.id from gone as g));
  get diagnostics v_deleted = row_count;
  -- The mark, after the delete, so a task gone whole in this batch (or before: a deleted row isn't
  -- found) is never marked; one the guard trigger kept with history deleted is. Its row is the
  -- caller's already (retention and purge hold every task they pass here).
  if cardinality(v_hit) > 0 then
    update ripresa.tasks as t set deleting = true
    where t.id = any (v_hit) and not t.deleting;
  end if;
  return jsonb_build_object('deleted', v_deleted, 'history', v_history);
end $$;

-- Processes candidates whose task rows the caller holds: asks the keep rule, takes their
-- reservations without waiting, then runs retention_rows in slices within p_room rows of history.
-- Every candidate ends deleted or deferred: kept ones for a minute, doubling; ones whose
-- reservation or history another transaction holds for a second; ones whose history the room
-- couldn't hold until now; bad ones with a backoff (tick_failed).
create function ripresa.retention_batch(
  p_run ripresa.tick_run, p_ids uuid[], p_oldest timestamptz, p_room int)
returns ripresa.tick_run
language plpgsql
as $$
declare
  v_kept uuid[];
  v_ids uuid[];
  v_held uuid[];
  v_left uuid[];
  v_room int := p_room;
  v_res jsonb;
begin
  if cardinality(p_ids) = 0 then
    return p_run;
  end if;
  v_kept := array(select i.id from unnest(p_ids) as i(id) where ripresa.retention_keeps(i.id));
  if cardinality(v_kept) > 0 then
    perform ripresa.tick_defer(4, v_kept, p_run.now, ripresa.retention_recheck_ms(), true, 'kept', null, null);
    p_run.extra := ripresa.tick_add_counts(p_run.extra, jsonb_build_object('kept', cardinality(v_kept)));
  end if;
  v_ids := array(select i.id from unnest(p_ids) as i(id) where i.id <> all (v_kept));
  -- Each task's own reservation, found by task id and checked against the task by a probe of its
  -- row (rule g), in task order: SKIP LOCKED never waits, so the order needn't be the producers'.
  v_held := array(select k.task_id from ripresa.idempotency_keys as k
                  where k.task_id = any (v_ids)
                    and (k.queue, k.key) = (select t.queue, t.idempotency_key from ripresa.tasks as t where t.id = k.task_id)
                  order by k.task_id for update skip locked);
  v_held := array(select t.id from ripresa.tasks as t left join unnest(v_held) as h(id) on h.id = t.id
                  where t.id = any (v_ids)
                    and (t.idempotency_key is null or h.id is not null
                         or (select k.task_id from ripresa.idempotency_keys as k
                             where k.queue = t.queue and k.key = t.idempotency_key and k.task_id = t.id) is null));
  if cardinality(v_held) < cardinality(v_ids) then
    -- A producer enqueueing the same key holds the reservation.
    perform ripresa.tick_defer(4, array(select i.id from unnest(v_ids) as i(id) where i.id <> all (v_held)),
      p_run.now, 1000, false, 'locked', null, 'reservation held');
    p_run.locked := p_run.locked + cardinality(v_ids) - cardinality(v_held);
    p_run.extra := ripresa.tick_add_counts(p_run.extra,
      jsonb_build_object('reservation_locked', cardinality(v_ids) - cardinality(v_held)));
  end if;
  p_run := ripresa.tick_batch(p_run, v_held, p_oldest, true);
  loop
    p_run := ripresa.tick_next(p_run);
    exit when p_run.lo is null;
    begin
      v_res := ripresa.retention_rows(p_run.ids[p_run.lo:p_run.hi], p_run.at, v_room);
      p_run := ripresa.tick_ok(p_run, v_res);
      v_room := greatest(v_room - (v_res ->> 'history')::int, 0);
    exception
      when serialization_failure or deadlock_detected then raise;
      when others then
        -- A finished row that can't be deleted stays and is reported (tick_failed, without
        -- quarantine): quarantining it would let resume run a finished task again.
        if ripresa.tick_error_kind(sqlstate) = 'fatal' then raise; end if;
        p_run := ripresa.tick_failed(p_run, sqlstate, sqlerrm);
    end;
  end loop;
  -- Candidates still there and not deferred have history left: with the room spent, more than it
  -- held, due again at once; with room left, rows another transaction holds (each drain took every
  -- row it could), so the task is locked and waits a second.
  v_left := array(select t.id from ripresa.tasks as t where t.id = any (v_held)
                    and (select d.task_id from ripresa.tick_deferrals as d where d.job = 4 and d.task_id = t.id) is null);
  if v_room = 0 then
    perform ripresa.tick_defer(4, v_left, p_run.now, 0, false, 'history', null, null);
  else
    p_run.locked := p_run.locked + ripresa.tick_defer(4, v_left, p_run.now, 1000, false, 'locked', null, 'history held');
  end if;
  return p_run;
end $$;

-- The first expiry past the position (p_after_at, p_after_id), skipping the rows the job deferred
-- unless p_clear says it has none, and the profile's last instant, which never passes: one probe
-- of tasks_expire, whose deferral checks are probes by id (rule g).
create function ripresa.retention_next_from(p_after_at timestamptz, p_after_id uuid, p_clear boolean)
returns timestamptz
language plpgsql stable
as $$
begin
  return (select t.expire_at from ripresa.tasks as t
          where t.state in ('succeeded', 'failed', 'cancelled')
            and t.expire_at < ripresa.max_ts()
            and (t.expire_at, t.id) > (p_after_at, p_after_id)
            and (p_clear or (select d.task_id from ripresa.tick_deferrals as d where d.job = 4 and d.task_id = t.id) is null)
          order by t.expire_at, t.id limit 1);
end $$;

-- When retention's next item falls due, for a skipped job: the first expiry past the cursor (from
-- the start once the cursor is due to restart) and the cursor's restart, the deferred rows, the
-- oldest reservation and the oldest worker registration.
create function ripresa.retention_next_due(p_now timestamptz) returns timestamptz
language plpgsql stable
as $$
declare
  v_c ripresa.retention_sweep;
  v_first timestamptz;
begin
  select * into v_c from ripresa.retention_sweep as c;
  if v_c.recheck_at > p_now then
    v_first := ripresa.retention_next_from(v_c.after_at, v_c.after_id, false);
    if v_first is not null
       or (select t.id from ripresa.tasks as t where t.state in ('succeeded', 'failed', 'cancelled') limit 1) is not null then
      v_first := least(v_first, v_c.recheck_at);
    end if;
  else
    v_first := ripresa.retention_next_from('-infinity', '00000000-0000-0000-0000-000000000000', false);
  end if;
  return least(
    v_first,
    ripresa.tick_deferred_next(4),
    (select k.expires_at from ripresa.idempotency_keys as k
     where k.expires_at is not null order by k.expires_at, k.queue, k.key limit 1),
    ripresa.retention_workers_next());
end $$;

create function ripresa.tick_retention(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
set plan_cache_mode = force_generic_plan
as $$
declare
  v_run ripresa.tick_run := ripresa.tick_start(4, 'retention', p_subxacts, false, p_now, '{"deleted": 0, "history": 0}');
  -- The job's deferred rows at its start: when it had none and its sweep took no candidate, it
  -- wrote none, so this probe is also the report's.
  v_deferred timestamptz := ripresa.tick_deferred_next(4);
  v_clear boolean := v_deferred is null;
  -- Rows touched this call (rule f): each candidate counts retention_unit_rows(), each row of
  -- history one, and each sweep batch one for the cursor.
  v_units int := 0;
  v_history int;
  v_ids uuid[];
  v_items ripresa.tick_item[];
  v_taken ripresa.tick_item[];
  v_c ripresa.retention_sweep;
  v_recheck timestamptz;
  v_after_at timestamptz;
  v_after_id uuid;
  v_active boolean;
  v_moved boolean := false;
  v_next timestamptz;
  v_keys int := 0;
  v_keys_next timestamptz;
  v_workers int := 0;
  v_workers_next timestamptz;
begin
  if not ripresa.tick_lock(4) then
    return ripresa.tick_skipped(ripresa.retention_next_due(p_now));
  end if;
  -- First, the rows it deferred that are due again. One that isn't finished any more (resumed) is
  -- done with, and so is one finished again since, whose expire_at, as its lock returns the row
  -- (rule c), hasn't passed: the sweep meets it again when it does. An expire_at of max_ts() never
  -- passes (contract section 4), not even at that instant, so its deferral is done with too. One
  -- another transaction holds waits another second.
  v_ids := case when v_clear then '{}' else ripresa.tick_deferred_due(4, p_now, 50) end;
  if cardinality(v_ids) > 0 then
    v_items := array(select row(t.expire_at, t.id, null)::ripresa.tick_item from ripresa.tasks as t
                     where t.id = any (v_ids) and t.state in ('succeeded', 'failed', 'cancelled')
                     order by t.id for update skip locked);
    -- Each task and each deferral probed by its key, the filters outside the probes (rule g).
    perform ripresa.tick_undefer(4, array(
      select k.id from unnest(v_ids) as k(id)
      left join lateral (select t.state from ripresa.tasks as t where t.id = k.id offset 0) as t on true
      where t.state is null or t.state not in ('succeeded', 'failed', 'cancelled')
         or k.id = any (array(select i.id from unnest(v_items) as i
                              where i.due > p_now or i.due >= ripresa.max_ts()))));
    update ripresa.tick_deferrals as d set until = ripresa.add_ms_saturating(p_now, 1000)
    where d.ctid = any (array(
      select x.ctid from unnest(v_ids) as k(id)
      cross join lateral (select d.ctid, d.until from ripresa.tick_deferrals as d
                          where d.job = 4 and d.task_id = k.id offset 0) as x
      where x.until <= p_now and k.id <> all (array(select i.id from unnest(v_items) as i))));
    v_items := array(select i from unnest(v_items) as i where i.due <= p_now and i.due < ripresa.max_ts());
    -- Every id due counts a unit: one not taken has its deferral deleted or moved.
    v_history := (v_run.counts ->> 'history')::int;
    v_run := ripresa.retention_batch(v_run, array(select i.id from unnest(v_items) as i), null,
      ripresa.tick_batch_size() - ripresa.retention_unit_rows() * cardinality(v_ids));
    v_units := v_units + ripresa.retention_unit_rows() * cardinality(v_ids) + (v_run.counts ->> 'history')::int - v_history;
  end if;

  -- Then the sweep, in expiry order from the cursor, or from the start once it is due to restart.
  select * into v_c from ripresa.retention_sweep as c;
  v_active := v_c.recheck_at > p_now;
  if v_active then
    v_after_at := v_c.after_at;
    v_after_id := v_c.after_id;
    v_recheck := v_c.recheck_at;
  else
    v_after_at := '-infinity';
    v_after_id := '00000000-0000-0000-0000-000000000000';
    v_recheck := ripresa.add_ms_saturating(p_now, ripresa.retention_recheck_ms());
  end if;
  -- One probe: when nothing past the cursor has expired, an idle pass is done.
  v_next := ripresa.retention_next_from(v_after_at, v_after_id, v_clear);
  if v_next <= p_now then
    loop
      -- The next candidates past the cursor and the deferred rows, read without locking (the
      -- scalar p_now bounds the index scan), then taken without waiting: a task another
      -- transaction holds waits a second.
      v_items := array(
        select row(t.expire_at, t.id, null)::ripresa.tick_item from ripresa.tasks as t
        where t.state in ('succeeded', 'failed', 'cancelled')
          and t.expire_at <= p_now and t.expire_at < ripresa.max_ts()
          and (t.expire_at, t.id) > (v_after_at, v_after_id)
          and (v_clear or (select d.task_id from ripresa.tick_deferrals as d
                           where d.job = 4 and d.task_id = t.id) is null)
        order by t.expire_at, t.id
        limit 50);
      exit when cardinality(v_items) = 0;
      v_after_at := (v_items[cardinality(v_items)]).due;
      v_after_id := (v_items[cardinality(v_items)]).id;
      v_moved := true;
      -- Each kept only while its expire_at, as its lock returns the row, has passed (rule c): one
      -- resumed and finished again since the read above has a later one, and the sweep meets it
      -- again when that passes, or never, when it is max_ts(), which never passes.
      v_taken := array(select row(t.expire_at, t.id, null)::ripresa.tick_item from ripresa.tasks as t
                       where t.id = any (array(select i.id from unnest(v_items) as i))
                         and t.state in ('succeeded', 'failed', 'cancelled')
                       order by t.id for update skip locked);
      v_ids := array(select i.id from unnest(v_taken) as i where i.due <= p_now and i.due < ripresa.max_ts());
      v_run.locked := v_run.locked + ripresa.tick_defer(4, array(
          select t.id from ripresa.tasks as t
          where t.id = any (array(select i.id from unnest(v_items) as i))
            and t.id <> all (array(select i.id from unnest(v_taken) as i))),
        p_now, 1000, false, 'locked', null, 'task held');
      v_history := (v_run.counts ->> 'history')::int;
      v_run := ripresa.retention_batch(v_run, v_ids, (v_items[1]).due,
        ripresa.tick_batch_size() - ripresa.retention_unit_rows() * cardinality(v_items) - 1);
      v_units := v_units + ripresa.retention_unit_rows() * cardinality(v_items) + 1
        + (v_run.counts ->> 'history')::int - v_history;
      exit when v_run.more or cardinality(v_items) < 50;
      -- One batch's worth always runs.
      if v_units >= ripresa.tick_batch_size() and clock_timestamp() >= p_budget_end then
        v_run.more := true;
        exit;
      end if;
    end loop;
    if v_moved then
      update ripresa.retention_sweep as c set after_at = v_after_at, after_id = v_after_id, recheck_at = v_recheck
      where c.one;
    end if;
    v_next := case when not v_run.more then ripresa.retention_next_from(v_after_at, v_after_id,
                                              v_clear and v_run.deferred + v_run.locked = 0) end;
  end if;
  -- A cursor in use restarts at its recheck time, while there is a finished task to find.
  if (v_active or v_moved)
     and (v_next is not null
          or (select t.id from ripresa.tasks as t where t.state in ('succeeded', 'failed', 'cancelled') limit 1) is not null) then
    v_next := least(v_next, v_recheck);
  end if;

  -- Reservations whose task is gone and whose time ran out, at most one batch a call, in expiry
  -- order and taken without waiting: a producer holding one keeps it until a later pass. One that
  -- saturated to max_ts() runs out at the bound, as a lease does (contract section 4). The oldest
  -- expiry, one probe, says whether any is due and, when none is, is the report's.
  v_keys_next := (select k.expires_at from ripresa.idempotency_keys as k
                  where k.expires_at is not null order by k.expires_at, k.queue, k.key limit 1);
  if v_keys_next <= p_now then
    delete from ripresa.idempotency_keys as k
    where k.ctid = any (array(
      select k2.ctid from ripresa.idempotency_keys as k2
      where k2.expires_at <= p_now
        and (select t.id from ripresa.tasks as t where t.id = k2.task_id) is null
      order by k2.expires_at, k2.queue, k2.key
      limit 500
      for update skip locked));
    get diagnostics v_keys = row_count;
    if v_keys = 500 then
      v_run.more := true;
    end if;
    v_keys_next := (select k.expires_at from ripresa.idempotency_keys as k
                    where k.expires_at is not null order by k.expires_at, k.queue, k.key limit 1);
  end if;

  -- Worker registrations not seen for retention_worker_ms(), at most one batch a call (rule f), the
  -- oldest first by workers_seen and taken without waiting, then deleted by key (rule g) only while
  -- the row, as its lock returns it, is still that old: a heartbeat that committed since the read
  -- moved last_seen_at, and one that waits on the lock finds the row gone and registers again.
  -- The oldest due time, one probe of workers_seen every call, says whether any is due and, when
  -- none is, is the report's: an idle call reads one index entry, and a registration committed
  -- after a call is seen by the next, whatever the clock did in between.
  v_workers_next := ripresa.retention_workers_next();
  -- Due strictly after the week, as the delete's own test has it.
  if v_workers_next < p_now then
    delete from ripresa.workers as w
    where w.id = any (array(
        select w2.id from ripresa.workers as w2
        where w2.last_seen_at < ripresa.add_ms_saturating(p_now, -ripresa.retention_worker_ms())
        order by w2.last_seen_at, w2.id
        limit 500
        for update skip locked))
      and w.last_seen_at < ripresa.add_ms_saturating(p_now, -ripresa.retention_worker_ms());
    get diagnostics v_workers = row_count;
    if v_workers = 500 then
      v_run.more := true;
    end if;
    v_workers_next := ripresa.retention_workers_next();
  end if;

  -- The deferred rows are always folded: retention defers rows no counter records (history left,
  -- kept tasks), so the counters can't tell whether there are any (R1). Only a call that had none
  -- and took no candidate reuses its first probe: it deferred nothing.
  return ripresa.tick_report(v_run,
    least(v_next, case when v_clear and not v_moved then v_deferred else ripresa.tick_deferred_next(4) end,
      v_keys_next, v_workers_next),
    jsonb_build_object('keys_expired', v_keys, 'workers_deleted', v_workers,
      'reservation_locked', coalesce((v_run.extra ->> 'reservation_locked')::int, 0)));
end $$;
