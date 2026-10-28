-- tick jobs for E06: wait timeouts, and the cancellation cascade. Each one runs under its own
-- advisory lock, (ripresa.lock_space(), 10) and (ripresa.lock_space(), 11) (E06 owns 10 to 19), in
-- batches of up to 100 rows locked with SKIP LOCKED and processed by set-based statements: no
-- subtransaction per row or per batch. The whole fast path of one call runs in a single
-- subtransaction; if it raises, its work is rolled back and one batch is redone row by row, each
-- row in its own subtransaction (at most p_subxacts in all), quarantining the row that fails
-- (design rule 3), and the report says more = true. Signature and report follow tick's job
-- framework: (p_now, p_budget_end, p_subxacts), and {processed, quarantined, errors, lag_ms,
-- next_due_at, more, batches, split, subxacts, duration_ms} plus the job's own counters.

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

-- Up to 100 due waits, locked through their task rows (the lock protocol): task ids.
create function ripresa.due_waits(p_now timestamptz) returns uuid[]
language sql
as $$
  select coalesce(array_agg(s.id), '{}') from (
    select t.id
    from ripresa.waits as w
    join ripresa.tasks as t on t.id = w.task_id
    where w.deadline_at <= p_now
    order by w.deadline_at, w.task_id
    limit 100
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
  with resolved as (
    delete from ripresa.waits as w
    using ripresa.tasks as t
    where w.task_id = any (p_ids) and t.id = w.task_id and t.state = 'waiting'
      and w.deadline_at <= p_now
    returning w.*
  ), stored as (
    insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
    select r.task_id, r.seq, r.kind, r.name, '{"outcome": "timeout"}', r.epoch, p_now
    from resolved as r
  ), abandoned as (
    insert into ripresa.cancel_queue (task_id, reason, owner_id, queued_at)
    select c.id, 'abandoned', r.task_id, p_now
    from resolved as r
    cross join lateral unnest(r.children) as c(id)
    join ripresa.tasks as ct on ct.id = c.id
    where r.kind = 'wait' and r.cancel_on_timeout
      and ct.state not in ('succeeded', 'failed', 'cancelled')
    on conflict (task_id) do nothing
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
      exit when cardinality(v_ids) < 100;
      -- The budget is tick's own elapsed time; no task logic depends on it.
      if clock_timestamp() >= p_budget_end then
        v_more := true;
        exit;
      end if;
    end loop;
  exception when others then
    -- Everything above is rolled back. One batch, row by row.
    v_resolved := 0;
    v_batches := 1;
    v_more := true;
    foreach v_id in array ripresa.due_waits(p_now) loop
      exit when v_subxacts >= p_subxacts;
      v_subxacts := v_subxacts + 1;
      begin
        v_resolved := v_resolved + ripresa.time_out_waits(array[v_id], p_now);
      exception when others then
        if ripresa.quarantine_row(v_id, 'waits', sqlstate, sqlerrm, p_now) then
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

-- Cancels the tasks in p_ids, which the caller has locked: a running one gets cancel_requested
-- (its lease holder stops at its next renewal, and any way it leaves running then ends it
-- cancelled, except complete); the others that aren't final are cancelled at once (T14), with the
-- error {"type": "cancelled", "reason", "message"}. A waiting one's wait resolves as cancelled
-- (the trigger in 500_waits.sql).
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

-- Final parents whose open children are left to cancel, oldest first: up to 100.
create function ripresa.cascade_parents() returns uuid[]
language sql
as $$
  select coalesce(array_agg(s.id), '{}') from (
    select t.id from ripresa.tasks as t
    where t.cascade_pending and t.state in ('succeeded', 'failed', 'cancelled')
    order by t.finished_at, t.id
    limit 100) as s
$$;

-- Up to 100 children of p_parents still to cancel, locked SKIP LOCKED. Running children already
-- asked to cancel are left to their lease holder or to tick's reaper.
create function ripresa.cascade_victims(p_parents uuid[]) returns uuid[]
language sql
as $$
  select coalesce(array_agg(s.id), '{}') from (
    select c.id from ripresa.tasks as c
    where c.parent_id = any (p_parents) and c.state not in ('succeeded', 'failed', 'cancelled')
      and not (c.state = 'running' and c.cancel_requested)
    limit 100
    for no key update skip locked) as s
$$;

-- One batch of the cascade: the children of p_parents (the previous batch's frontier), or of the
-- oldest final parents in the index when it's NULL, and a batch of cancel_queue. Returns what it
-- did, all zero when nothing is left that it can take, and o_frontier: the children it cancelled
-- that have children of their own, the next level, so a deep tree doesn't go back to the index.
create function ripresa.cascade_batch(p_now timestamptz, p_parents uuid[],
  out o_cancelled int, out o_requested int, out o_parents_done int, out o_dequeued int,
  out o_frontier uuid[])
language plpgsql
as $$
declare
  v_parents uuid[] := coalesce(p_parents, ripresa.cascade_parents());
  v_victims uuid[];
  v_ids uuid[];
  v_locked uuid[];
  v_result record;
begin
  o_cancelled := 0;
  o_requested := 0;
  o_parents_done := 0;
  o_dequeued := 0;
  if cardinality(v_parents) > 0 then
    v_victims := ripresa.cascade_victims(v_parents);
    v_result := ripresa.cancel_tasks(v_victims, 'parent_finished', p_now);
    o_cancelled := v_result.o_cancelled;
    o_requested := v_result.o_requested;
    select coalesce(array_agg(t.id), '{}') into o_frontier from ripresa.tasks as t
    where t.id = any (v_victims) and t.cascade_pending
      and t.state in ('succeeded', 'failed', 'cancelled');
    -- Children before parents: each cancelled child has locked its parent already (trigger).
    update ripresa.tasks as p set cascade_pending = false
    where p.id = any (v_parents)
      and not exists (select 1 from ripresa.tasks as c
                      where c.parent_id = p.id and c.state not in ('succeeded', 'failed', 'cancelled')
                        and not (c.state = 'running' and c.cancel_requested));
    get diagnostics o_parents_done = row_count;
  end if;
  select coalesce(array_agg(s.task_id), '{}') into v_ids from (
    select q.task_id from ripresa.cancel_queue as q order by q.task_id limit 100
    for update skip locked) as s;
  if cardinality(v_ids) > 0 then
    select coalesce(array_agg(s.id), '{}') into v_locked from (
      select t.id from ripresa.tasks as t where t.id = any (v_ids)
      for no key update skip locked) as s;
    v_result := ripresa.cancel_tasks(v_locked, 'abandoned', p_now);
    o_cancelled := o_cancelled + v_result.o_cancelled;
    o_requested := o_requested + v_result.o_requested;
    -- Entries whose task another transaction holds stay queued for the next tick.
    delete from ripresa.cancel_queue as q
    where q.task_id = any (v_ids)
      and (q.task_id = any (v_locked) or not exists (select 1 from ripresa.tasks as t where t.id = q.task_id));
    get diagnostics o_dequeued = row_count;
  end if;
end $$;

-- The cancellation cascade (ownership). A final task with children (cascade_pending) has its open
-- children cancelled; they become final parents in turn, so each batch takes the next level and a
-- tree of any depth is cancelled iteratively, never by recursion. It also drains cancel_queue.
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
  v_batches int := 0;
  v_quarantined int := 0;
  v_errors int := 0;
  v_more boolean := false;
  v_batch record;
  v_frontier uuid[];
  v_id uuid;
  v_one record;
begin
  if not pg_try_advisory_xact_lock(ripresa.lock_space(), 11) then
    return jsonb_build_object('skipped', true);
  end if;
  -- The oldest work: a final parent with children to cancel, or a queued cancellation.
  select least(
    (select min(t.finished_at) from ripresa.tasks as t
     where t.cascade_pending and t.state in ('succeeded', 'failed', 'cancelled')),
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
      exit when v_frontier is null
        and v_batch.o_cancelled + v_batch.o_requested + v_batch.o_parents_done
            + v_batch.o_dequeued = 0;
      -- Follow the level just cancelled; back to the index when it has no children.
      v_frontier := nullif(v_batch.o_frontier, '{}');
      v_batches := v_batches + 1;
      v_cancelled := v_cancelled + v_batch.o_cancelled;
      v_requested := v_requested + v_batch.o_requested;
      v_parents_done := v_parents_done + v_batch.o_parents_done;
      v_dequeued := v_dequeued + v_batch.o_dequeued;
      if clock_timestamp() >= p_budget_end then
        v_more := true;
        exit;
      end if;
    end loop;
  exception when others then
    -- Everything above is rolled back. One batch of children, row by row; a parent or queue
    -- entry that still fails is caught on the next call's fast path the same way.
    v_cancelled := 0;
    v_requested := 0;
    v_parents_done := 0;
    v_dequeued := 0;
    v_batches := 1;
    v_more := true;
    foreach v_id in array ripresa.cascade_victims(ripresa.cascade_parents())
                          || array(select q.task_id from ripresa.cancel_queue as q
                                   order by q.task_id limit 100) loop
      exit when v_subxacts >= p_subxacts;
      v_subxacts := v_subxacts + 1;
      begin
        v_one := ripresa.cancel_tasks(array[v_id],
          case when exists (select 1 from ripresa.cancel_queue as q where q.task_id = v_id)
               then 'abandoned' else 'parent_finished' end, p_now);
        delete from ripresa.cancel_queue as q where q.task_id = v_id;
        v_cancelled := v_cancelled + v_one.o_cancelled;
        v_requested := v_requested + v_one.o_requested;
      exception when others then
        if ripresa.quarantine_row(v_id, 'cascade', sqlstate, sqlerrm, p_now) then
          v_quarantined := v_quarantined + 1;
        else
          v_errors := v_errors + 1;
        end if;
        delete from ripresa.cancel_queue as q where q.task_id = v_id;
      end;
    end loop;
  end;
  -- Work left that no batch could take (rows other transactions hold) is due again now.
  select least(
    (select min(t.finished_at) from ripresa.tasks as t
     where t.cascade_pending and t.state in ('succeeded', 'failed', 'cancelled')),
    (select min(q.queued_at) from ripresa.cancel_queue as q))
  into v_next;
  return ripresa.wait_job_report(v_started, p_now, v_cancelled + v_requested, v_quarantined,
    v_errors, v_oldest, case when v_next is not null then p_now end, v_more, v_batches, v_subxacts,
    jsonb_build_object('cancelled', v_cancelled, 'cancel_requested', v_requested,
      'parents_done', v_parents_done, 'dequeued', v_dequeued));
end $$;
