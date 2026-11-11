-- tick: maintenance off the claim path (contract section 8; design rules 3 and 4). Each job is a
-- function ripresa.tick_<job>(p_now, p_budget_end, p_subxacts) returning its report, called once
-- per tick by ripresa_v1.tick (490_tick_api.sql). This file is the runner every job uses; the rules
-- it enforces are every job's rules (contract section 8, "Adding a job"):
-- (a) one budget of exception scopes for the whole tick, below 64: a job is told how many are left
--     for it and charges every scope it may open, a single row's quarantine included, before it
--     opens it;
-- (b) 40001 and 40P01 are never caught: they abort the tick, and the caller reruns it. Only a row's
--     own deterministic errors (tick_error_kind 'data') isolate and quarantine it;
-- (c) a job never waits on a lock: it takes every row it will touch, related rows included, with
--     SKIP LOCKED before changing anything, and skips and reschedules what it can't take. Every
--     row a unit's transition and its triggers write counts: a lock on a task's row doesn't cover
--     a row of another table that names it (its wait, its messages), which another transaction
--     can hold alone;
-- (d) locked or failing rows never starve the others: they are skipped or deferred, and the job goes
--     on past them;
-- (e) a job reports when its next item falls due even when it is skipped;
-- (f) a batch is bounded by the rows it touches, not only the rows it selects;
-- (g) every statement reaches the rows of a table that grows with the workload by index condition,
--     from the batch's ids or an index head, under tick's own planner settings (490_tick_api.sql),
--     whatever the statistics say: a related row, or whether a row is set aside, is probed per row
--     with a scalar subquery, which the planner never hashes, never asked with a NOT EXISTS it can
--     hash over the whole table (one under an OR, or an anti-join). A batch's rows are probed by
--     key from unnest() through a lateral subquery the planner can't flatten (OFFSET 0), every
--     other filter outside the probe, then written by key, or by the row a probe found where the
--     key has two columns (tick_undefer); a statement that writes the rows it reads takes them by
--     key = any (array), every other filter in a scalar subquery (promote_rows). Beside a filter
--     the planner can match against a partial index's predicate, = any (array) can read that
--     index, which early statistics call empty, and on 15 and 16 a job's range of deferrals.
-- 405_tick_promote.sql is the template for new jobs.

-- Finished tasks per queue, by finish time: the reads of finished tasks (930-940).
create index tasks_finished on ripresa.tasks (queue, finished_at, id)
  where state in ('succeeded', 'failed', 'cancelled');
-- Finished tasks in the order retention may delete them (E17): the retention job's sweep. Only a
-- final transition puts a row in it, so it costs nothing on the hot path before the finish.
create index tasks_expire on ripresa.tasks (expire_at, id)
  where state in ('succeeded', 'failed', 'cancelled');
-- Reservations whose task is gone, for the retention job.
create index idempotency_keys_expiry on ripresa.idempotency_keys (expires_at, queue, key)
  where expires_at is not null;

-- One row of a batch: its due time, id, and for retention its idempotency key. Batches are read
-- with ARRAY(SELECT ... ORDER BY ... FOR NO KEY UPDATE SKIP LOCKED), which keeps the index order.
create type ripresa.tick_item as (due timestamptz, id uuid, key text);

-- p_ts plus p_ms, clamped to the value profile's range like add_ms, but never raising, even for a
-- corrupt stored timestamp: selectors and next-due computations use it, so one bad row can't fail
-- a whole job (design rule 3; contract section 8).
create function ripresa.add_ms_saturating(p_ts timestamptz, p_ms bigint) returns timestamptz
language sql immutable parallel safe
as $$
  select case
    when p_ts is null or p_ms is null then null
    when extract(epoch from p_ts) + p_ms / 1000.0 >= extract(epoch from ripresa.max_ts()) then ripresa.max_ts()
    when extract(epoch from p_ts) + p_ms / 1000.0 <= extract(epoch from ripresa.min_ts()) then ripresa.min_ts()
    else p_ts + p_ms * interval '1 millisecond'
  end
$$;

-- Advisory lock keys: (ripresa.lock_space(), job number), numbers in contract section 8.
create function ripresa.lock_space() returns int
language sql immutable parallel safe
as $$ select 1380536402 $$; -- 'RIPR'

-- Takes job p_job's lock for the rest of the transaction, or returns false at once.
create function ripresa.tick_lock(p_job int) returns boolean
language sql volatile
as $$ select pg_try_advisory_xact_lock(ripresa.lock_space(), p_job) $$;

-- The report of a job skipped because another caller holds its lock. It still carries when the
-- job's next item falls due, from the job's own probe (or now when it can't tell), so tick's
-- next_due_at folds skipped work too (rule e).
create function ripresa.tick_skipped(p_next_due timestamptz) returns jsonb
language sql stable
as $$ select jsonb_build_object('skipped', true, 'next_due_at', ripresa.iso(p_next_due)) $$;

-- Rows one batch may touch, related rows (leases, attempts, parents, history) included (rule f).
create function ripresa.tick_batch_size() returns int
language sql immutable
as $$ select 500 $$;

-- Exception scopes (subtransactions) all of one tick's jobs may open together: PostgreSQL caches
-- 64 per backend, and a transaction with more slows every snapshot in the cluster until it ends.
create function ripresa.tick_max_subxacts() returns int
language sql immutable
as $$ select 48 $$;

-- Adds the counters of p_add to p_counts.
create function ripresa.tick_add_counts(p_counts jsonb, p_add jsonb) returns jsonb
language sql immutable
as $$
  select coalesce(jsonb_object_agg(k.key,
    coalesce((p_counts ->> k.key)::int, 0) + coalesce((p_add ->> k.key)::int, 0)), '{}')
  from jsonb_object_keys(p_counts || p_add) as k(key)
$$;

-- What a job does with an error its statement raised (rule b). 'data': the row's own error, the
-- same every time (a check, a trigger's raise, bad data): isolate it, then quarantine or report
-- it. 'locked' (55P03): a row it needs is held; skip it and try again soon. 'fatal': anything
-- else, 40001 and 40P01 included (a serialization failure or deadlock is the transaction's, not
-- the row's), and resource, connection or configuration errors: re-raised, so the tick aborts.
create function ripresa.tick_error_kind(p_sqlstate text) returns text
language sql immutable
as $$
  select case
    when p_sqlstate = '55P03' then 'locked'
    when left(p_sqlstate, 2) in ('09', '20', '21', '22', '23', '27', '2F', '38', '39', '44', '54', 'P0')
      or p_sqlstate in ('XX001', 'XX002') then 'data'
    else 'fatal'
  end
$$;

-- Rows a job set aside (rule d), by reason: 'failed', rows it could neither process nor quarantine
-- (also logged in maintenance_errors), backing off; 'locked', rows a row they need was held for;
-- 'suspect', what's left of a batch that raised when the budget ran out; 'kept' and 'history',
-- retention's. A job's selector passes over its deferred rows, and its first batch of a tick
-- takes those due again, so a poisoned or locked prefix never stops the rows behind it.
create table ripresa.tick_deferrals (
  job smallint not null,
  task_id uuid not null,
  reason text not null,
  until timestamptz not null,
  -- How many times in a row the row was deferred for this reason.
  streak int not null default 1,
  sqlstate text,
  message text,
  primary key (job, task_id)
);
-- A job's deferrals by when they are due again, for the statements below that read them in that
-- order, which name the job as job::int. No probe of one task's deferral can use it (rule g):
-- its key is that expression and until, and task_id is only carried. With job as its first column,
-- statistics that call a job's range small (taken before the job deferred much) made the planner
-- answer `job = $1 and task_id = $2` from the job's whole range here instead of from the primary
-- key, task_id a key column or not, reading every deferral of the job for each probe.
create index tick_deferrals_due on ripresa.tick_deferrals ((job::int), until) include (task_id);

-- The halving a job's budget cut short (rule d), at most one a job: the rows left of the slice that
-- raised last, none of which has run since, so they are known to raise together. tick_next
-- deferred them as 'suspect'; the job's next deferred batch takes them first (tick_deferred_due)
-- and halves them at once (tick_batch, 401_tick_run.sql), instead of running them whole again with
-- its other deferred rows: the halving goes on where it stopped, however small the job's share.
create table ripresa.tick_bisections (
  job smallint primary key,
  ids uuid[] not null
);

-- Defers p_ids for job p_job until p_now + p_ms, or with p_grow, p_ms doubled for each time in a
-- row the row was deferred for p_reason, up to 1 h. Returns the rows deferred.
create function ripresa.tick_defer(
  p_job int, p_ids uuid[], p_now timestamptz, p_ms bigint, p_grow boolean, p_reason text,
  p_sqlstate text, p_message text)
returns int
language plpgsql
as $$
declare
  v_n int;
begin
  insert into ripresa.tick_deferrals as d (job, task_id, reason, until, sqlstate, message)
  select p_job, i, p_reason, ripresa.add_ms_saturating(p_now, p_ms), p_sqlstate, left(p_message, 4000)
  from unnest(p_ids) as i
  on conflict (job, task_id) do update set
    reason = excluded.reason,
    until = case when p_grow and d.reason = excluded.reason
      then ripresa.add_ms_saturating(p_now, least(3600000, p_ms * power(2, least(d.streak, 20))::bigint))
      else excluded.until end,
    streak = case when d.reason = excluded.reason then d.streak + 1 else 1 end,
    sqlstate = excluded.sqlstate, message = excluded.message;
  get diagnostics v_n = row_count;
  return v_n;
end $$;

-- Deletes job p_job's deferrals of p_ids, each found by its key (rule g), then by its row: asked
-- with d.job = p_job and d.task_id = any (p_ids), 15 and 16 can read the job's whole range of the
-- primary key and filter it by task id, as they cost = any (array) as one descent per element and
-- statistics taken before the job deferred much make the range look small. The job's lock
-- serializes every writer of its deferrals. Returns the rows deleted.
create function ripresa.tick_undefer(p_job int, p_ids uuid[]) returns int
language plpgsql
as $$
declare
  v_n int;
begin
  delete from ripresa.tick_deferrals as d
  where d.ctid = any (array(
    select x.ctid from unnest(p_ids) as k(id)
    cross join lateral (select d.ctid from ripresa.tick_deferrals as d
                        where d.job = p_job and d.task_id = k.id offset 0) as x));
  get diagnostics v_n = row_count;
  return v_n;
end $$;

-- A job's deferred rows due again, at most p_limit: the rows of a halving the budget cut short
-- first (tick_bisections), then the others, oldest first. Those of tasks gone are done with: their
-- deferrals are deleted and they aren't returned, so a call writes at most p_limit rows whatever is
-- due, the deletes of the deferrals its caller's batch would have deleted (rule f), and deferrals
-- of many tasks gone are cleared over as many calls as it takes. Each task probed by its id (rule g):
-- in ripresa.tasks, and for the cascade (job 11) in final_parents, cancel_queue and abandoned too.
create function ripresa.tick_deferred_due(p_job int, p_now timestamptz, p_limit int) returns uuid[]
language plpgsql
as $$
declare
  v_ids uuid[];
  v_gone uuid[];
begin
  v_ids := array(select i.id from ripresa.tick_bisections as b cross join lateral unnest(b.ids) as i(id)
                 where b.job = p_job
                   and (select d.until from ripresa.tick_deferrals as d where d.job = p_job and d.task_id = i.id) <= p_now
                 limit p_limit);
  v_ids := v_ids || array(select d.task_id from ripresa.tick_deferrals as d
                          where d.job::int = p_job and d.until <= p_now and d.task_id <> all (v_ids)
                          order by d.until limit p_limit - cardinality(v_ids));
  -- A final task has left ripresa.tasks (E17, P1), but the cascade (job 11) may still have work
  -- keyed by it: its flag (its row in ripresa.final_parents), its queue entry, or the abandoned rows
  -- it owns. Such a task isn't gone, and its deferral keeps its streak (the backoff, rule d).
  -- The history job (72, 445_tick_history.sql) works only on finished tasks: one is gone once its
  -- row in ripresa.history_moves is.
  v_gone := array(select k.id from unnest(v_ids) as k(id)
                  where (p_job = 72 or (select t.id from ripresa.tasks as t where t.id = k.id) is null)
                    and (p_job <> 11
                         or ((select p.task_id from ripresa.final_parents as p where p.task_id = k.id) is null
                             and (select q.task_id from ripresa.cancel_queue as q where q.task_id = k.id) is null
                             and (select a.id from ripresa.abandoned as a where a.owner_id = k.id limit 1) is null))
                    and (p_job <> 72 or (select m.task_id from ripresa.history_moves as m where m.task_id = k.id) is null));
  if cardinality(v_gone) = 0 then
    return v_ids;
  end if;
  perform ripresa.tick_undefer(p_job, v_gone);
  return array(select k.id from unnest(v_ids) with ordinality as k(id, n) where k.id <> all (v_gone) order by k.n);
end $$;

-- When a job's earliest deferred row is due again.
create function ripresa.tick_deferred_next(p_job int) returns timestamptz
language plpgsql stable
as $$
begin
  return (select d.until from ripresa.tick_deferrals as d where d.job::int = p_job order by d.until limit 1);
end $$;

-- Records a row a job could neither process nor quarantine (design rule 6), and warns. A plain
-- insert into a table without constraints its input can break, with no exception scope: nothing
-- is swallowed, and a failure of the table itself aborts the tick.
create function ripresa.maintenance_error(
  p_job text, p_task_id uuid, p_sqlstate text, p_message text, p_now timestamptz)
returns void
language plpgsql
as $$
begin
  insert into ripresa.maintenance_errors (id, at, job, task_id, sqlstate, message)
  values (ripresa.uuidv7(), p_now, p_job, p_task_id, p_sqlstate, left(p_message, 4000));
  raise warning 'ripresa: tick job % could not process task %: % (%)', p_job, p_task_id, p_message, p_sqlstate;
end $$;

-- Takes, without waiting, the wait rows a transition of p_ids deletes (rule c), besides the task
-- rows the caller holds: each task's own, which every way out of waiting deletes (the trigger in
-- 500_waits.sql), and with p_parents its parent's, which a child's final transition resolves when
-- it satisfies it. A lock on a wait row alone doesn't conflict with its task's row lock, and a
-- caller's own transaction can hold one, so the task's lock doesn't cover it. Returns the ids whose
-- waits are all held now, or don't exist, in p_ids' order; the others are left for a later pass.
-- Each wait is probed by its key (rule g). Nothing else can make a wait for a task whose row the
-- caller holds: registration holds it too.
-- Then, the same way, each task's own idempotency key reservation, which its final transition's
-- move writes (its bucket, E17, P1; 070_history.sql) and which a producer repeating the key holds
-- while its enqueue's transaction lasts (110_enqueue.sql): every job whose transition may end
-- final takes its rows here, so none waits on it. Only the reservation that names the task: one
-- that names another task isn't written. Each probed by its key (rule g).
create function ripresa.tick_lock_waits(p_ids uuid[], p_parents boolean) returns uuid[]
language plpgsql
as $$
declare
  v_ids uuid[];
begin
  v_ids := array(
    select k.id from unnest(p_ids) as k(id)
    left join lateral (select w.task_id from ripresa.waits as w where w.task_id = k.id offset 0
                       for update skip locked) as h on true
    where h.task_id is not null
       or (select w.task_id from ripresa.waits as w where w.task_id = k.id) is null);
  if p_parents then
    v_ids := array(
      select k.id from unnest(v_ids) as k(id)
      left join lateral (select t.parent_id from ripresa.tasks as t where t.id = k.id offset 0) as t on true
      left join lateral (select w.task_id from ripresa.waits as w where w.task_id = t.parent_id offset 0
                         for update skip locked) as h on true
      where t.parent_id is null or h.task_id is not null
         or (select w.task_id from ripresa.waits as w where w.task_id = t.parent_id) is null);
  end if;
  v_ids := array(
    select k.id from unnest(v_ids) with ordinality as k(id, n)
    left join lateral (select t.queue, t.idempotency_key from ripresa.tasks as t where t.id = k.id offset 0) as t on true
    left join lateral (select r.task_id from ripresa.idempotency_keys as r
                       where r.queue = t.queue and r.key = t.idempotency_key and r.task_id = k.id offset 0
                       for update skip locked) as h on true
    where t.idempotency_key is null or h.task_id is not null
       or (select r.task_id from ripresa.idempotency_keys as r
           where r.queue = t.queue and r.key = t.idempotency_key and r.task_id = k.id) is null
    order by k.n);
  return v_ids;
end $$;

-- Takes, without waiting, the rows a transition of p_ids touches besides the task rows the caller
-- holds (rule c): for running tasks their lease and current attempt, with p_parents the parent a
-- trigger (E06) writes when a child finishes, child before parent, and the waits it deletes
-- (tick_lock_waits). Returns the ids whose rows are all held now, or don't exist; the others are
-- left for a later pass. Whether a row that isn't held exists is a probe by its key for each id
-- (rule g).
create function ripresa.tick_lock_related(p_ids uuid[], p_running boolean, p_parents boolean)
returns uuid[]
language plpgsql
as $$
declare
  v_ids uuid[] := p_ids;
  v_held uuid[];
begin
  if p_running then
    v_held := array(select l.task_id from ripresa.leases as l where l.task_id = any (v_ids)
                    order by l.task_id for update skip locked);
    v_ids := array(select i.id from unnest(v_ids) as i(id) left join unnest(v_held) as h(id) on h.id = i.id
                   where h.id is not null
                      or (select l.task_id from ripresa.leases as l where l.task_id = i.id) is null);
    v_held := array(select a.task_id from ripresa.attempts as a
                    join ripresa.tasks as t on t.id = a.task_id and t.epoch = a.epoch
                    where t.id = any (v_ids) order by a.task_id for no key update of a skip locked);
    v_ids := array(select i.id from unnest(v_ids) as i(id) left join unnest(v_held) as h(id) on h.id = i.id
                   where h.id is not null
                      or (select a.task_id from ripresa.tasks as t
                          join ripresa.attempts as a on a.task_id = t.id and a.epoch = t.epoch
                          where t.id = i.id) is null);
  end if;
  if p_parents then
    -- A null parent matches nothing: no parent_id filter, which would make the partial index of
    -- children (E06) a candidate for a full scan.
    v_held := array(select p.id from ripresa.tasks as p
                    where p.id = any (array(select t.parent_id from ripresa.tasks as t where t.id = any (v_ids)))
                    order by p.id for no key update skip locked);
    v_ids := array(select t.id from ripresa.tasks as t left join unnest(v_held) as h(id) on h.id = t.parent_id
                   where t.id = any (v_ids)
                     and (t.parent_id is null or h.id is not null
                          or (select p.id from ripresa.tasks as p where p.id = t.parent_id) is null));
  end if;
  return ripresa.tick_lock_waits(v_ids, p_parents);
end $$;

-- The longest prefix of p_ids, the units of a batch in order, which the caller holds with their
-- related rows, whose transitions write at most p_budget rows (rule f), each counted by what it
-- will really write, its triggers' rows included (E06's, 500_waits.sql; flow control's,
-- 750_flow.sql):
-- - p_extra rows of the job's own a unit (the delete of its deferral or of its queue entry);
-- - nothing more for a task that's gone or final; for p_kind 'cancel' (the cascade) and a running
--   task, its request, unless it was asked already;
-- - otherwise its row, and for p_kind 'running' (the task leaves running) its lease and attempt,
--   for 'final' (deadlines: it fails) a waiting task's wait, for 'cancel' a waiting task's wait and
--   its checkpoint; the slots it holds, three rows each (the holder, the token or debt it pays, a
--   held task the token admits), and its place in its queue's count;
-- - and, since it may end final (a task leaving running may), its parent's row and, once per
--   parent wait, for the unit that satisfies it, the resolution: the wait, its checkpoint, the
--   parent's row and the rows it records (every child for mode all, the winner for first);
-- - and when it may end final, its move (E17, P1; history_move_writes, 070_history.sql): the
--   finished row's insert and the live row's delete, its side rows, and its history, two rows a
--   row moved. 'final' and 'cancel' (not running) always end final; 'running' may only when the
--   task asked to cancel, has its last attempt, has a total deadline or a policy that never
--   retries (running_rows, 410_tick_running.sql: any other leaves running for a retry).
-- When even the first doesn't fit, it keeps its history pending (one row, history_moves; job 72
-- moves it, P3), and when it still doesn't fit, it's taken alone if p_alone: a unit can't be
-- split, so it makes a batch of its own, the one exception to the bound (contract section 8, rule
-- f): a child's transition with the resolution of its parent's wait of up to 1,000 children
-- writes at most 1,022 rows, its deferral, its two slots, its count and its move included.
-- o_rows: what the prefix writes; o_moves: what each unit's move may write of its history
-- (tick_run.moves, 401_tick_run.sql), which the runner hands to the moves of each slice.
create function ripresa.tick_prefix(p_ids uuid[], p_kind text, p_budget int, p_extra int, p_alone boolean,
  out o_ids uuid[], out o_rows int, out o_moves int[])
language plpgsql
as $$
declare
  v_id uuid;
  v_task record;
  -- A row of ripresa.waits (500_waits.sql, created after this file).
  v_wait record;
  v_cost int;
  v_move record;
  v_hist int;
  -- The earliest fence time the batch's transitions can read: tick_batch reads it after this.
  v_now timestamptz := ripresa.fence_now();
  -- Per parent wait met so far: the children it still waits for, those of the prefix not counted.
  v_parents uuid[] := '{}';
  v_left int[] := '{}';
  v_at int;
begin
  o_ids := '{}';
  o_rows := 0;
  o_moves := '{}';
  foreach v_id in array coalesce(p_ids, '{}') loop
    -- The task, its parent and its slots, each probed by its key (rule g).
    select t.state, t.cancel_requested, t.parent_id, t.counted, p.state as parent_state,
           t.queue, t.idempotency_key is not null as idempotent, t.cascade_pending,
           t.failures, t.max_attempts, t.total_deadline_at, t.retry ->> 'kind' as retry_kind,
           (select count(*)::int from ripresa.flow_slots as s where s.task_id = t.id) as slots
    into v_task
    from ripresa.tasks as t left join ripresa.tasks as p on p.id = t.parent_id
    where t.id = v_id;
    v_cost := p_extra;
    v_hist := null;
    if not found or v_task.state in ('succeeded', 'failed', 'cancelled') then
      null;
    elsif p_kind = 'cancel' and v_task.state = 'running' then
      v_cost := v_cost + case when v_task.cancel_requested then 0 else 1 end;
    else
      v_cost := v_cost + 1 + 3 * v_task.slots + case when v_task.counted then 1 else 0 end
        + case when p_kind = 'running' then 2
               when v_task.state = 'waiting' then case when p_kind = 'cancel' then 2 else 1 end
               else 0 end;
      if v_task.parent_state is not null then
        v_cost := v_cost + 1;
        if v_task.parent_state = 'waiting' then
          select * into v_wait from ripresa.waits as w where w.task_id = v_task.parent_id;
          if found and v_wait.kind = 'wait' and v_id = any (v_wait.children) then
            v_at := array_position(v_parents, v_task.parent_id);
            if v_at is null then
              v_parents := v_parents || v_task.parent_id;
              v_left := v_left || case when v_wait.mode = 'first' then 1 else
                (select count(*)::int from unnest(v_wait.children) as k(id)
                 cross join lateral (select ct.state from ripresa.tasks as ct where ct.id = k.id offset 0) as ct
                 where ct.state not in ('succeeded', 'failed', 'cancelled')) end;
              v_at := cardinality(v_parents);
            end if;
            v_left[v_at] := v_left[v_at] - 1;
            if v_left[v_at] = 0 then
              v_cost := v_cost + 3 + case when v_wait.mode = 'all' then cardinality(v_wait.children) else 1 end;
            end if;
          end if;
        end if;
      end if;
      if p_kind <> 'running' or v_task.cancel_requested or v_task.failures + 1 >= v_task.max_attempts
         or v_task.total_deadline_at is not null
         or coalesce(v_task.retry_kind, '') not in ('fixed', 'exponential') then
        -- Its move: a cancelled wait's checkpoint moves with the rest of its history.
        v_move := ripresa.history_move_writes(v_id, v_task.queue, v_task.idempotent, v_task.cascade_pending, v_now,
          case when p_kind = 'cancel' and v_task.state = 'waiting' then 1 else 0 end);
        v_cost := v_cost + v_move.o_fixed + v_move.o_history;
        v_hist := v_move.o_history;
      end if;
    end if;
    if o_rows + v_cost > p_budget then
      exit when cardinality(o_ids) > 0;
      if v_hist is not null and v_move.o_held < v_hist then
        -- The first unit, over the bound with its history: it keeps that pending (-n - 1: held,
        -- n rows reserved).
        v_cost := v_cost - v_hist + v_move.o_held;
        v_hist := -v_move.o_held - 1;
      end if;
      exit when o_rows + v_cost > p_budget and not p_alone;
    end if;
    o_ids := o_ids || v_id;
    o_rows := o_rows + v_cost;
    o_moves := o_moves || coalesce(v_hist, 0);
  end loop;
end $$;

-- Quarantines a row that made a maintenance job fail (T13), from whatever state it's in. The caller
-- holds the task row and has reserved one exception scope for this. Returns 'held' when a row the
-- quarantine touches is held before it starts: it opened no scope. Otherwise it opened its scope,
-- which the caller charges whatever the outcome: 'quarantined'; 'locked' when a row it touched was
-- held after all (55P03 inside the scope); or 'failed' when the quarantine raised a data error.
create function ripresa.quarantine_row(
  p_task_id uuid, p_job text, p_sqlstate text, p_message text, p_now timestamptz)
returns text
language plpgsql
as $$
declare
  v_error jsonb := jsonb_build_object(
    'type', 'maintenance_error', 'message', left(coalesce(p_message, ''), 4000),
    'job', p_job, 'sqlstate', p_sqlstate);
  v_task ripresa.tasks;
begin
  if cardinality(ripresa.tick_lock_related(array[p_task_id], true, true)) = 0 then
    return 'held';
  end if;
  begin
    select * into v_task from ripresa.tasks as t where t.id = p_task_id;
    if v_task.state = 'running' then
      perform ripresa.end_running(p_task_id, v_task.epoch, 'quarantined', 'quarantined', null, p_now, v_error);
    else
      delete from ripresa.leases as l where l.task_id = p_task_id;
      update ripresa.tasks as t set
        state = 'quarantined', entered_by = ripresa.entered_code('quarantined'), entered_at = p_now,
        error = v_error, worker_id = null, lease_token = null, attempt_deadline_at = null,
        rate_admitted = false
      where t.id = p_task_id;
    end if;
  exception
    when serialization_failure or deadlock_detected then raise;
    when others then
      if ripresa.tick_error_kind(sqlstate) = 'fatal' then raise; end if;
      return case ripresa.tick_error_kind(sqlstate) when 'locked' then 'locked' else 'failed' end;
  end;
  raise warning 'ripresa: tick job % quarantined task %: % (%)', p_job, p_task_id, p_message, p_sqlstate;
  return 'quarantined';
end $$;
