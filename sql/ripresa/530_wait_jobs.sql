-- tick jobs for E06: wait timeouts, and the cancellation cascade. Each one runs under its own
-- advisory lock, (ripresa.lock_space(), 10) and (ripresa.lock_space(), 11) (E06 owns 10 to 19), in
-- batches locked with SKIP LOCKED and processed by set-based statements, each writing at most 300
-- rows, every row counted, those the triggers write included (a cancelled child's parent, its wait
-- and checkpoint, a parent wait the cancellation resolves): no subtransaction per row or per batch.
-- The one exception is a cancellation that resolves its parent's child wait: the child's final
-- transition and the resolution its trigger performs are one unit, which records up to 1,000 rows
-- (a wait covers at most 1,000 tasks) and writes at most 1,008 in all; it runs alone in its batch,
-- the fallback's included, even above 300 (contract section 9). They never wait for a row
-- lock: every row a batch writes, including the parent a cancelled child's final transition
-- writes, is locked SKIP LOCKED first, and a row another transaction holds is skipped before the
-- batch's limit counts it, so held work never starves the work after it; it's left for the next
-- call. Nor does an insert wait on another transaction's uncommitted insert or delete of the same
-- key: every unique key they write is a fresh uuidv7 (abandoned, maintenance_errors) or belongs to
-- a task whose row the batch holds, and every other writer of that key holds that row until it
-- commits (a checkpoint or a wait's records: the waiting task's row; a cancel_queue entry: the
-- queued task's parent, the owner of the abandoned row it comes from). The whole fast path of
-- one call runs in a single subtransaction; if it raises, its work is rolled back and one batch is
-- redone one unit at a time, each in its own subtransaction (at most p_subxacts in all, counting
-- the fast path's and every handler's),
-- quarantining the row that fails or recording the failure in maintenance_errors (design rule 3),
-- and the report says more = true. Serialization failures and deadlocks say nothing about a row:
-- they're re-raised, so the tick fails as a whole and its caller retries it. Signature and report
-- follow tick's job framework: (p_now, p_budget_end, p_subxacts), and {processed, quarantined,
-- errors, lag_ms, next_due_at, more, batches, split, subxacts, duration_ms} plus the job's own
-- counters.

-- Errors that say nothing about the row being processed: a serialization failure (40001, which
-- REPEATABLE READ and SERIALIZABLE raise for a row written after the snapshot), a deadlock
-- (40P01) or a lock timeout (55P03). A job re-raises them instead of quarantining a healthy row.
create function ripresa.transient_error(p_sqlstate text) returns boolean
language sql immutable parallel safe
as $$ select p_sqlstate in ('40001', '40P01', '55P03') $$;

-- Records a failure that isn't a task's fault (a parent's flag, a queue entry) in
-- maintenance_errors, and warns. Never raises.
create function ripresa.record_job_error(
  p_task_id uuid, p_job text, p_sqlstate text, p_message text, p_now timestamptz)
returns void
language plpgsql
as $$
begin
  begin
    insert into ripresa.maintenance_errors (id, at, job, task_id, sqlstate, message)
    values (ripresa.uuidv7(), p_now, p_job, p_task_id, p_sqlstate, left(coalesce(p_message, ''), 4000));
  exception when others then
    null;
  end;
  raise warning 'ripresa: tick job % failed on task %: % (%)', p_job, p_task_id, p_message, p_sqlstate;
end $$;

create function ripresa.wait_job_report(
  p_started timestamptz, p_now timestamptz, p_processed int, p_quarantined int, p_errors int,
  p_oldest_due timestamptz, p_next_due timestamptz, p_more boolean, p_batches int, p_subxacts int,
  p_extra jsonb)
returns jsonb
language sql volatile
as $$
  select jsonb_build_object(
    'processed', p_processed, 'quarantined', p_quarantined, 'errors', p_errors,
    'lag_ms', case when p_oldest_due <= p_now then ripresa.ms_between(p_oldest_due, p_now) end,
    'next_due_at', ripresa.iso(p_next_due), 'more', p_more, 'batches', p_batches, 'split', 0,
    'subxacts', p_subxacts,
    -- The job's own elapsed time, for the report only.
    'duration_ms', round(extract(epoch from (clock_timestamp() - p_started)) * 1000, 3)
  ) || p_extra
$$;

-- A batch of due waits, oldest first, locked through their task rows (the lock protocol): task
-- ids. A row another transaction holds is skipped before the limit counts it. A timeout writes at
-- most four rows, the wait, its task, its checkpoint and for a child wait one abandoned row, which
-- the cascade expands later however many children it names: 75 waits write at most 300.
create function ripresa.due_waits(p_now timestamptz) returns uuid[]
language sql
as $$
  select coalesce(array_agg(s.id), '{}') from (
    select t.id
    from ripresa.waits as w
    join ripresa.tasks as t on t.id = w.task_id
    where w.deadline_at <= p_now
    order by w.deadline_at, w.task_id
    limit 75
    for no key update of t skip locked) as s
$$;

-- Times out the due waits of tasks the caller has locked, set-based: {"outcome": "timeout"} as
-- the checkpoint, the task woken (T11), and a child wait's unfinished children queued for
-- cancellation unless it asked to keep them. A new statement, so it sees each wait as it is now:
-- one a send resolved before the lock was granted is gone. Returns how many it resolved.
create function ripresa.time_out_waits(p_ids uuid[], p_now timestamptz) returns int
language plpgsql
as $$
declare
  v_count int;
begin
  -- The caller locked the rows: the expiry check and the writes use the time sampled after.
  p_now := ripresa.fence_now();
  with resolved as (
    delete from ripresa.waits as w
    using ripresa.tasks as t
    where w.task_id = any (p_ids) and t.id = w.task_id and t.state = 'waiting'
      and w.deadline_at <= p_now
    returning w.*
  ), stored as (
    insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at, written_by)
    select r.task_id, r.seq, r.kind, r.name, '{"outcome": "timeout"}', r.epoch, p_now, 'resolver'
    from resolved as r
  ), abandoned as (
    insert into ripresa.abandoned (id, owner_id, children, queued_at)
    select ripresa.uuidv7(), r.task_id, r.children, p_now
    from resolved as r
    where r.kind = 'wait' and r.cancel_on_timeout
  )
  update ripresa.tasks as t set state = 'ready', run_at = p_now
  from resolved as r
  where t.id = r.task_id;
  get diagnostics v_count = row_count;
  -- A wait whose task left waiting without it (none should exist) is dropped.
  delete from ripresa.waits as w
  using ripresa.tasks as t
  where w.task_id = any (p_ids) and t.id = w.task_id and t.state <> 'waiting';
  return v_count;
end $$;

create function ripresa.tick_waits(
  p_now timestamptz, p_budget_end timestamptz, p_subxacts int default 64)
returns jsonb
language plpgsql
as $$
declare
  v_started timestamptz := clock_timestamp();
  v_oldest timestamptz;
  v_subxacts int := 0;
  v_resolved int := 0;
  v_batches int := 0;
  v_quarantined int := 0;
  v_errors int := 0;
  v_more boolean := false;
  v_ids uuid[];
  v_id uuid;
  v_next timestamptz;
begin
  if not pg_try_advisory_xact_lock(ripresa.lock_space(), 10) then
    return jsonb_build_object('skipped', true);
  end if;
  select min(w.deadline_at) into v_oldest from ripresa.waits as w where w.deadline_at is not null;
  if v_oldest is null or v_oldest > p_now or coalesce(p_subxacts, 64) < 1 then
    return ripresa.wait_job_report(v_started, p_now, 0, 0, 0, v_oldest, v_oldest,
      v_oldest <= p_now, 0, 0, jsonb_build_object('resolved', 0));
  end if;
  v_subxacts := 1;
  begin
    loop
      v_ids := ripresa.due_waits(p_now);
      exit when cardinality(v_ids) = 0;
      v_resolved := v_resolved + ripresa.time_out_waits(v_ids, p_now);
      v_batches := v_batches + 1;
      -- The budget is tick's own elapsed time; no task logic depends on it.
      if clock_timestamp() >= p_budget_end then
        v_more := true;
        exit;
      end if;
    end loop;
  exception when others then
    if ripresa.transient_error(sqlstate) then
      raise;
    end if;
    -- Everything above is rolled back. One batch, row by row; due_waits locks the rows here, in
    -- the outer transaction, so they stay locked whatever each row's subtransaction does.
    v_resolved := 0;
    v_batches := 1;
    v_more := true;
    foreach v_id in array ripresa.due_waits(p_now) loop
      -- Every subtransaction counts: the row's, and quarantine_row's two at most.
      exit when v_subxacts + 3 > p_subxacts;
      v_subxacts := v_subxacts + 1;
      begin
        v_resolved := v_resolved + ripresa.time_out_waits(array[v_id], p_now);
      exception when others then
        if ripresa.transient_error(sqlstate) then
          raise;
        end if;
        v_subxacts := v_subxacts + 2;
        -- Its time: sampled after the row lock, not the tick's start (contract section 3).
        if ripresa.quarantine_row(v_id, 'waits', sqlstate, sqlerrm, ripresa.fence_now()) then
          v_quarantined := v_quarantined + 1;
        else
          v_errors := v_errors + 1;
        end if;
      end;
    end loop;
  end;
  select min(w.deadline_at) into v_next from ripresa.waits as w where w.deadline_at is not null;
  return ripresa.wait_job_report(v_started, p_now, v_resolved, v_quarantined, v_errors, v_oldest,
    case when v_more then p_now else v_next end, v_more, v_batches, v_subxacts,
    jsonb_build_object('resolved', v_resolved));
end $$;

-- Cancels the tasks in p_ids, which the caller has locked along with their parents: a running one
-- gets cancel_requested (its lease holder stops at its next renewal, and any way it leaves running
-- then ends it cancelled, except complete); the others that aren't final are cancelled at once
-- (T14), with the error {"type": "cancelled", "reason", "message"}. A waiting one's wait resolves
-- as cancelled, and each final transition writes the task's parent (the trigger in 500_waits.sql).
create function ripresa.cancel_tasks(p_ids uuid[], p_reason text, p_now timestamptz,
  out o_cancelled int, out o_requested int)
language plpgsql
as $$
begin
  update ripresa.tasks as t set cancel_requested = true
  where t.id = any (p_ids) and t.state = 'running' and not t.cancel_requested;
  get diagnostics o_requested = row_count;
  update ripresa.tasks as t set
    state = 'cancelled', cancel_requested = true, finished_at = p_now,
    error = jsonb_build_object('type', 'cancelled', 'reason', p_reason, 'message',
      case p_reason when 'parent_finished' then 'the task''s parent finished first'
                    else 'the task that started it stopped waiting for it' end)
  where t.id = any (p_ids) and t.state not in ('running', 'succeeded', 'failed', 'cancelled');
  get diagnostics o_cancelled = row_count;
end $$;

-- The longest prefix of p_ids (tasks to cancel, in order, which the caller locked with their
-- parents) whose cancellation writes at most p_budget rows, counting what the triggers write:
-- each task, its parent's row, a waiting task's wait and checkpoint, p_extra per entry (a queue
-- entry's delete), and, once per parent wait, for the cancellation that satisfies it, its
-- resolution: the wait, its checkpoint, the parent's row and the rows it records (every child for
-- mode all, the winner for first). A task that's gone or final costs p_extra, a running one one
-- row more (cancel_requested). When even the first doesn't fit, it's taken alone if p_alone: a
-- cancellation can't be split, so it makes a batch of its own. o_rows: what the prefix writes.
create function ripresa.cancel_prefix(p_ids uuid[], p_budget int, p_extra int, p_alone boolean,
  out o_ids uuid[], out o_rows int)
language plpgsql
as $$
declare
  v_id uuid;
  v_task record;
  v_wait ripresa.waits;
  v_cost int;
  -- Per parent wait met so far: the children it still waits for, those of the prefix not counted.
  v_parents uuid[] := '{}';
  v_left int[] := '{}';
  v_at int;
begin
  o_ids := '{}';
  o_rows := 0;
  foreach v_id in array coalesce(p_ids, '{}') loop
    select t.state, t.cancel_requested, t.parent_id, p.state as parent_state into v_task
    from ripresa.tasks as t left join ripresa.tasks as p on p.id = t.parent_id
    where t.id = v_id;
    v_cost := p_extra;
    if not found or v_task.state in ('succeeded', 'failed', 'cancelled') then
      null;
    elsif v_task.state = 'running' then
      v_cost := v_cost + case when v_task.cancel_requested then 0 else 1 end;
    else
      v_cost := v_cost + 1 + case when v_task.state = 'waiting' then 2 else 0 end
        + case when v_task.parent_state is not null then 1 else 0 end;
      if v_task.parent_state = 'waiting' then
        select * into v_wait from ripresa.waits as w where w.task_id = v_task.parent_id;
        if found and v_wait.kind = 'wait' and v_id = any (v_wait.children) then
          v_at := array_position(v_parents, v_task.parent_id);
          if v_at is null then
            v_parents := v_parents || v_task.parent_id;
            v_left := v_left || case when v_wait.mode = 'first' then 1 else
              (select count(*)::int from unnest(v_wait.children) as c(id)
               join ripresa.tasks as ct on ct.id = c.id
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
    if o_rows + v_cost > p_budget and (cardinality(o_ids) > 0 or not p_alone) then
      exit;
    end if;
    o_ids := o_ids || v_id;
    o_rows := o_rows + v_cost;
  end loop;
end $$;

-- Children to cancel because their parent is final and still has cascade_pending, each locked
-- together with its parent, both SKIP LOCKED before the limit of 50 counts them: cancelling a child
-- writes its parent (500_waits.sql), which must not wait. Then the longest prefix of them that
-- writes at most p_budget rows (cancel_prefix): o_ids, and o_rows. p_parents is the previous
-- batch's frontier: the children it cancelled that have children of their own, final parents in
-- turn, which this transaction has locked already; following it takes a deep tree one level per
-- batch without going back to the index, never by recursion. NULL: the oldest final parents in the
-- index. A family another transaction holds is passed over, and the scan goes on to the next, so a
-- held family never starves the others. Running children already asked to cancel are left to their
-- lease holder or to tick's reaper.
create function ripresa.cascade_victims(p_parents uuid[], p_budget int default 100,
  out o_ids uuid[], out o_rows int)
language plpgsql
as $$
declare
  v_ids uuid[];
  v_prefix record;
begin
  if p_parents is not null then
    select coalesce(array_agg(s.id), '{}') into v_ids from (
      select c.id from ripresa.tasks as c
      where c.parent_id = any (p_parents) and c.state not in ('succeeded', 'failed', 'cancelled')
        and not (c.state = 'running' and c.cancel_requested)
      limit 50
      for no key update skip locked) as s;
  else
    select coalesce(array_agg(s.id), '{}') into v_ids from (
      select c.id
      from ripresa.tasks as p
      join ripresa.tasks as c on c.parent_id = p.id
      where p.cascade_pending and p.state in ('succeeded', 'failed', 'cancelled')
        and c.state not in ('succeeded', 'failed', 'cancelled')
        and not (c.state = 'running' and c.cancel_requested)
      order by p.finished_at, p.id
      limit 50
      for no key update of c, p skip locked) as s;
  end if;
  v_prefix := ripresa.cancel_prefix(v_ids, p_budget, 0, true);
  o_ids := v_prefix.o_ids;
  o_rows := v_prefix.o_rows;
end $$;

-- Up to 50 final parents with cascade_pending and no child left to cancel (running children
-- already asked to cancel don't count), locked SKIP LOCKED: their flag can be cleared, one row
-- each. Among p_parents (the frontier) when given, else the oldest in the index.
create function ripresa.cascade_done(p_parents uuid[]) returns uuid[]
language plpgsql
as $$
declare
  v_ids uuid[];
begin
  if p_parents is not null then
    select coalesce(array_agg(s.id), '{}') into v_ids from (
      select p.id from ripresa.tasks as p
      where p.id = any (p_parents)
        and p.cascade_pending and p.state in ('succeeded', 'failed', 'cancelled')
        and not exists (select 1 from ripresa.tasks as c
                        where c.parent_id = p.id and c.state not in ('succeeded', 'failed', 'cancelled')
                          and not (c.state = 'running' and c.cancel_requested))
      limit 50
      for no key update of p skip locked) as s;
    return v_ids;
  end if;
  select coalesce(array_agg(s.id), '{}') into v_ids from (
    select p.id from ripresa.tasks as p
    where p.cascade_pending and p.state in ('succeeded', 'failed', 'cancelled')
      and not exists (select 1 from ripresa.tasks as c
                      where c.parent_id = p.id and c.state not in ('succeeded', 'failed', 'cancelled')
                        and not (c.state = 'running' and c.cancel_requested))
    order by p.finished_at, p.id
    limit 50
    for no key update of p skip locked) as s;
  return v_ids;
end $$;

-- Queues in cancel_queue the unfinished children that timed-out waits abandoned (ripresa.abandoned),
-- oldest first, a bounded chunk at a time: at most p_budget rows written, each queued child and
-- each abandoned row's update (its cursor) or delete counted. Each abandoned row is locked SKIP
-- LOCKED, then its owner's row, SKIP LOCKED too (the queue's order: the job's own row, then the
-- task's). The children are the owner's, and every other transaction that inserts or deletes
-- their entries holds the owner's row until it commits (continue_as_new, through its lease; the
-- cascade's dequeue, which locks each queued task's parent), so once it's held here the insert
-- can't wait on an uncommitted entry for the same task. An abandoned row whose owner another
-- transaction holds is passed over whole, its cursor unchanged, for a later call (the job stays
-- due); an owner that's gone leaves nobody else to queue its children.
create function ripresa.expand_abandoned(p_budget int, out o_queued int, out o_rows int)
language plpgsql
as $$
declare
  r record;
  v_take int;
  v_n int;
begin
  o_queued := 0;
  o_rows := 0;
  for r in select a.id, a.owner_id, a.children, a.next_idx from ripresa.abandoned as a
           order by a.queued_at, a.id
           for update skip locked loop
    exit when o_rows + 2 > p_budget;
    perform 1 from ripresa.tasks as t where t.id = r.owner_id for no key update skip locked;
    continue when not found and exists (select 1 from ripresa.tasks as t where t.id = r.owner_id);
    v_take := least(cardinality(r.children) - r.next_idx, p_budget - o_rows - 1);
    insert into ripresa.cancel_queue (task_id, reason, owner_id, queued_at)
    select t.id, 'abandoned', r.owner_id, ripresa.fence_now()
    from unnest(r.children[r.next_idx + 1 : r.next_idx + v_take]) as c(id)
    join ripresa.tasks as t on t.id = c.id
    where t.state not in ('succeeded', 'failed', 'cancelled')
    on conflict (task_id) do nothing;
    get diagnostics v_n = row_count;
    if r.next_idx + v_take >= cardinality(r.children) then
      delete from ripresa.abandoned as a where a.id = r.id;
    else
      update ripresa.abandoned as a set next_idx = r.next_idx + v_take where a.id = r.id;
    end if;
    o_queued := o_queued + v_n;
    o_rows := o_rows + v_n + 1;
  end loop;
end $$;

-- Entries of cancel_queue that can be handled now, in task id order: an entry is taken only once
-- it, its task and its task's parent (when they exist) are all locked SKIP LOCKED, so entries whose
-- rows another transaction holds are passed over before the limit of 33 counts them and never
-- starve those after them. Then the longest prefix within p_budget rows (cancel_prefix, a row more
-- each for the dequeue, alone if p_alone): o_entries, to dequeue, o_tasks, those of their tasks to
-- cancel (an entry whose task is gone is just dequeued), and o_rows.
create function ripresa.cascade_queue(p_budget int default 300, p_alone boolean default true,
  out o_entries uuid[], out o_tasks uuid[], out o_rows int)
language plpgsql
as $$
declare
  v_id uuid;
  v_parent uuid;
  v_ids uuid[] := '{}';
  v_prefix record;
begin
  for v_id in select q.task_id from ripresa.cancel_queue as q order by q.task_id
              for update skip locked loop
    select t.parent_id into v_parent from ripresa.tasks as t where t.id = v_id
    for no key update skip locked;
    if not found then
      -- Held by another transaction, or gone.
      continue when exists (select 1 from ripresa.tasks as t where t.id = v_id);
    elsif v_parent is not null then
      perform 1 from ripresa.tasks as p where p.id = v_parent for no key update skip locked;
      continue when not found and exists (select 1 from ripresa.tasks as p where p.id = v_parent);
    end if;
    v_ids := v_ids || v_id;
    exit when cardinality(v_ids) >= 33;
  end loop;
  v_prefix := ripresa.cancel_prefix(v_ids, p_budget, 1, p_alone);
  o_entries := v_prefix.o_ids;
  o_rows := v_prefix.o_rows;
  select coalesce(array_agg(t.id), '{}') into o_tasks from ripresa.tasks as t where t.id = any (o_entries);
end $$;

-- One batch of the cascade, set-based, writing at most 300 rows (or one cancellation that can't be
-- split, alone): cancels children of final parents (of p_parents, the previous batch's frontier,
-- when given) within 100 rows, clears the flag of up to 50 parents with nothing left to cancel,
-- queues abandoned children within 50 rows, and handles cancel_queue with the rest. Returns what it
-- did, o_rows (all zero when nothing is left that it can take), and o_frontier: the children it
-- cancelled that have children.
create function ripresa.cascade_batch(p_now timestamptz, p_parents uuid[],
  out o_cancelled int, out o_requested int, out o_parents_done int, out o_dequeued int,
  out o_queued int, out o_rows int, out o_frontier uuid[])
language plpgsql
as $$
declare
  v_victims record := ripresa.cascade_victims(p_parents, 100);
  v_result record;
  v_expand record;
  v_queue record;
  v_done uuid[];
begin
  -- Transitions take their time from after the row locks (contract section 3).
  v_result := ripresa.cancel_tasks(v_victims.o_ids, 'parent_finished', ripresa.fence_now());
  o_cancelled := v_result.o_cancelled;
  o_requested := v_result.o_requested;
  o_rows := v_victims.o_rows;
  select coalesce(array_agg(t.id), '{}') into o_frontier from ripresa.tasks as t
  where t.id = any (v_victims.o_ids) and t.cascade_pending
    and t.state in ('succeeded', 'failed', 'cancelled');
  -- Into a variable first: a volatile function in the WHERE clause would run once per row.
  v_done := ripresa.cascade_done(p_parents);
  update ripresa.tasks as p set cascade_pending = false where p.id = any (v_done);
  get diagnostics o_parents_done = row_count;
  o_rows := o_rows + o_parents_done;
  v_expand := ripresa.expand_abandoned(50);
  o_queued := v_expand.o_queued;
  o_rows := o_rows + v_expand.o_rows;
  v_queue := ripresa.cascade_queue(300 - o_rows, o_rows = 0);
  v_result := ripresa.cancel_tasks(v_queue.o_tasks, 'abandoned', ripresa.fence_now());
  o_cancelled := o_cancelled + v_result.o_cancelled;
  o_requested := o_requested + v_result.o_requested;
  delete from ripresa.cancel_queue as q where q.task_id = any (v_queue.o_entries);
  get diagnostics o_dequeued = row_count;
  o_rows := o_rows + v_queue.o_rows;
end $$;

-- Now while the cascade has work (a final parent with cascade_pending, abandoned children or a
-- queued cancellation), else NULL.
create function ripresa.cascade_next_due(p_now timestamptz) returns timestamptz
language sql stable
as $$
  select case when exists (select 1 from ripresa.tasks as t
                           where t.cascade_pending and t.state in ('succeeded', 'failed', 'cancelled'))
                   or exists (select 1 from ripresa.abandoned)
                   or exists (select 1 from ripresa.cancel_queue)
              then p_now end
$$;

-- When E06's jobs next have work: the earliest wait deadline, or now while the cascade has any.
-- tick reads it whether or not this call ran the jobs, so work a concurrent tick holds, or rows
-- another transaction holds, stay visible.
create function ripresa.wait_jobs_next_due(p_now timestamptz) returns timestamptz
language sql stable
as $$
  select least(
    (select min(w.deadline_at) from ripresa.waits as w where w.deadline_at is not null),
    ripresa.cascade_next_due(p_now))
$$;

-- The cancellation cascade (ownership). A final task with children (cascade_pending) has its open
-- children cancelled; they become final parents in turn, so each batch takes the next level and a
-- tree of any depth is cancelled iteratively, never by recursion. It also expands abandoned
-- children into cancel_queue and drains it.
create function ripresa.tick_cascade(
  p_now timestamptz, p_budget_end timestamptz, p_subxacts int default 64)
returns jsonb
language plpgsql
as $$
declare
  v_started timestamptz := clock_timestamp();
  v_oldest timestamptz;
  v_next timestamptz;
  v_subxacts int := 0;
  v_cancelled int := 0;
  v_requested int := 0;
  v_parents_done int := 0;
  v_dequeued int := 0;
  v_queued int := 0;
  v_batches int := 0;
  v_quarantined int := 0;
  v_errors int := 0;
  v_more boolean := false;
  v_batch record;
  v_frontier uuid[];
  v_queue record;
  v_id uuid;
  v_one record;
  v_victims record;
  v_expand record;
  -- What the fallback's units may write, as planned: the queue gets the rest of the batch's 300.
  v_rows int := 0;
begin
  if not pg_try_advisory_xact_lock(ripresa.lock_space(), 11) then
    return jsonb_build_object('skipped', true);
  end if;
  -- The oldest work: a final parent with children to cancel, abandoned children, or a queued
  -- cancellation.
  select least(
    (select min(t.finished_at) from ripresa.tasks as t
     where t.cascade_pending and t.state in ('succeeded', 'failed', 'cancelled')),
    (select min(a.queued_at) from ripresa.abandoned as a),
    (select min(q.queued_at) from ripresa.cancel_queue as q))
  into v_oldest;
  if v_oldest is null or coalesce(p_subxacts, 64) < 1 then
    return ripresa.wait_job_report(v_started, p_now, 0, 0, 0, v_oldest, v_oldest,
      v_oldest is not null, 0, 0, '{}');
  end if;
  v_subxacts := 1;
  begin
    loop
      v_batch := ripresa.cascade_batch(p_now, v_frontier);
      exit when v_frontier is null and v_batch.o_rows = 0;
      -- Follow the level just cancelled; back to the index when it has no children.
      v_frontier := nullif(v_batch.o_frontier, '{}');
      v_batches := v_batches + 1;
      v_cancelled := v_cancelled + v_batch.o_cancelled;
      v_requested := v_requested + v_batch.o_requested;
      v_parents_done := v_parents_done + v_batch.o_parents_done;
      v_dequeued := v_dequeued + v_batch.o_dequeued;
      v_queued := v_queued + v_batch.o_queued;
      if clock_timestamp() >= p_budget_end then
        v_more := true;
        exit;
      end if;
    end loop;
  exception when others then
    if ripresa.transient_error(sqlstate) then
      raise;
    end if;
    -- Everything above is rolled back. One batch, one unit at a time, each in its own
    -- subtransaction; the rows are locked here, in the outer transaction, so they stay locked
    -- whatever a unit does. A child that can't be cancelled is quarantined; a parent whose flag
    -- can't be cleared, abandoned children that can't be queued, or a queue entry that can't be
    -- dequeued, is recorded in maintenance_errors and left as it is. Nothing is retried outside a
    -- subtransaction. Every time a unit writes is sampled when the unit runs, after its rows were
    -- locked (contract section 3), never the tick's start. The batch stays within 300 rows as on
    -- the fast path: the queue gets what the units before it may have written left, and takes a
    -- cancellation that can't be split only when they wrote nothing, so it runs alone.
    v_cancelled := 0;
    v_requested := 0;
    v_parents_done := 0;
    v_dequeued := 0;
    v_queued := 0;
    v_batches := 1;
    v_more := true;
    v_victims := ripresa.cascade_victims(null, 100);
    v_rows := v_victims.o_rows;
    foreach v_id in array v_victims.o_ids loop
      -- Every subtransaction counts: the unit's, and quarantine_row's two at most.
      exit when v_subxacts + 3 > p_subxacts;
      v_subxacts := v_subxacts + 1;
      begin
        v_one := ripresa.cancel_tasks(array[v_id], 'parent_finished', ripresa.fence_now());
        v_cancelled := v_cancelled + v_one.o_cancelled;
        v_requested := v_requested + v_one.o_requested;
      exception when others then
        if ripresa.transient_error(sqlstate) then
          raise;
        end if;
        v_subxacts := v_subxacts + 2;
        if ripresa.quarantine_row(v_id, 'cascade', sqlstate, sqlerrm, ripresa.fence_now()) then
          v_quarantined := v_quarantined + 1;
        else
          v_errors := v_errors + 1;
        end if;
      end;
    end loop;
    foreach v_id in array ripresa.cascade_done(null) loop
      exit when v_subxacts + 2 > p_subxacts;
      v_subxacts := v_subxacts + 1;
      v_rows := v_rows + 1;
      begin
        update ripresa.tasks as p set cascade_pending = false where p.id = v_id;
        v_parents_done := v_parents_done + 1;
      exception when others then
        if ripresa.transient_error(sqlstate) then
          raise;
        end if;
        v_subxacts := v_subxacts + 1;
        perform ripresa.record_job_error(v_id, 'cascade', sqlstate, sqlerrm, ripresa.fence_now());
        v_errors := v_errors + 1;
      end;
    end loop;
    if v_subxacts + 2 <= p_subxacts then
      v_subxacts := v_subxacts + 1;
      begin
        v_expand := ripresa.expand_abandoned(50);
        v_queued := v_expand.o_queued;
        v_rows := v_rows + v_expand.o_rows;
      exception when others then
        if ripresa.transient_error(sqlstate) then
          raise;
        end if;
        v_subxacts := v_subxacts + 1;
        perform ripresa.record_job_error(null, 'cascade', sqlstate, sqlerrm, ripresa.fence_now());
        v_errors := v_errors + 1;
      end;
    end if;
    v_queue := ripresa.cascade_queue(300 - v_rows, v_rows = 0);
    foreach v_id in array v_queue.o_entries loop
      -- Two units, each with its handler's: at most five.
      exit when v_subxacts + 5 > p_subxacts;
      v_subxacts := v_subxacts + 1;
      begin
        if v_id = any (v_queue.o_tasks) then
          v_one := ripresa.cancel_tasks(array[v_id], 'abandoned', ripresa.fence_now());
          v_cancelled := v_cancelled + v_one.o_cancelled;
          v_requested := v_requested + v_one.o_requested;
        end if;
      exception when others then
        if ripresa.transient_error(sqlstate) then
          raise;
        end if;
        v_subxacts := v_subxacts + 2;
        if ripresa.quarantine_row(v_id, 'cascade', sqlstate, sqlerrm, ripresa.fence_now()) then
          v_quarantined := v_quarantined + 1;
        else
          v_errors := v_errors + 1;
        end if;
      end;
      v_subxacts := v_subxacts + 1;
      begin
        delete from ripresa.cancel_queue as q where q.task_id = v_id;
        v_dequeued := v_dequeued + 1;
      exception when others then
        if ripresa.transient_error(sqlstate) then
          raise;
        end if;
        v_subxacts := v_subxacts + 1;
        perform ripresa.record_job_error(v_id, 'cascade', sqlstate, sqlerrm, ripresa.fence_now());
        v_errors := v_errors + 1;
      end;
    end loop;
  end;
  -- Work left that no batch could take (rows other transactions hold) is due again now.
  v_next := ripresa.cascade_next_due(p_now);
  return ripresa.wait_job_report(v_started, p_now, v_cancelled + v_requested, v_quarantined,
    v_errors, v_oldest, v_next, v_more, v_batches, v_subxacts,
    jsonb_build_object('cancelled', v_cancelled, 'cancel_requested', v_requested,
      'parents_done', v_parents_done, 'queued', v_queued, 'dequeued', v_dequeued));
end $$;

