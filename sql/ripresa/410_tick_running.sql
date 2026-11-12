-- Job 2, running: the running set, which worker concurrency bounds. Expired leases (T17), run,
-- progress and total deadlines (T18), and enforced cancellations (OI-7). Contract sections 2 and 8.

-- Requests the cancellation of a running task (contract section 8): the only way to set
-- cancel_requested. Called under the task's row lock, with the fence time read after that lock.
-- The first request records when it was made and the lease length in force then (0 without a
-- lease); a repeat changes neither, so nothing postpones the enforced cancellation (OI-7, T23).
-- The length is read under a share lock of the lease row, as lock_lease reads the expiry: a
-- renewal changes only that row, so under REPEATABLE READ or SERIALIZABLE a renewal committed after
-- the snapshot raises 40001 instead of leaving the length it replaced (contract section 3,
-- "Snapshots"). Every lease writer holds the task row first, so the lock is never held by another
-- transaction; NOWAIT makes sure tick never waits for it, and a 55P03 defers tick's unit.
create function ripresa.request_cancel(p_task_id uuid, p_now timestamptz) returns void
language sql
as $$
  update ripresa.tasks as t set
    cancel_requested = true,
    cancel_requested_at = coalesce(t.cancel_requested_at, p_now),
    cancel_lease_ms = coalesce(t.cancel_lease_ms,
      (select l.lease_ms from ripresa.leases as l where l.task_id = t.id for share nowait), 0)
  where t.id = p_task_id
$$;

-- A request always carries its time and lease, so a writer that sets cancel_requested any other
-- way fails at once instead of having the task cancelled early.
alter table ripresa.tasks add constraint tasks_cancel_request_whole
  check (not cancel_requested or (cancel_requested_at is not null and cancel_lease_ms is not null));

-- When tick enforces a running task's cancellation: one lease (the length in force at the request)
-- after the request (T23); NULL without a request. The CHECK above makes the request's time and
-- lease always present, so a missing one never makes a cancellation due early: it is never due.
create function ripresa.cancel_due_at(p_requested boolean, p_requested_at timestamptz, p_lease_ms int)
returns timestamptz
language sql immutable
as $$
  select case when p_requested then ripresa.add_ms_saturating(p_requested_at, p_lease_ms) end
$$;

-- The recovery backoff (revised OI-14): the delay before a task runs again after its lost lease
-- number p_losses (1 for the first) since the last reset, independent of the handler's retry policy,
-- so retry: none doesn't disable crash recovery. A fixed schedule: the first loss retries at once,
-- since the expired lease already waited a lease and the usual cause (a worker that died, a database
-- restart) is over; a second waits 1 s, a third 10 s, and every later one 60 s, because a task
-- that keeps losing its lease is probably killing its workers. The default budget of 10 losses
-- thus spends at most 6 min 11 s in backoff, besides the leases, before it quarantines the task.
create function ripresa.recovery_delay_ms(p_losses int) returns bigint
language sql immutable parallel safe
as $$ select case when p_losses <= 1 then 0 when p_losses = 2 then 1000 when p_losses = 3 then 10000 else 60000 end::bigint $$;

-- running's set-based statement for one batch of locked running tasks. Decides each row's fate
-- from its own columns and lease, then ends attempts, drops or extends leases and moves tasks in
-- one statement. p_now is the time sampled after the batch's locks. Returns the count of each
-- outcome: cancelled, deadline_total, reaped, deadline_run, deadline_progress.
create function ripresa.running_rows(p_ids uuid[], p_now timestamptz)
returns jsonb
language plpgsql
as $$
declare
  v_counts jsonb;
begin
  with d as (
    select t.id, t.epoch, t.cancel_requested, t.failures, t.max_attempts, t.retry,
      t.losses, t.max_losses, t.total_deadline_at, l.lease_ms,
      l.task_id is null or l.expires_at <= p_now as lease_gone,
      -- Precedence (contract section 2): with the lease gone, a requested cancellation ends the
      -- task cancelled (reaped, not charged), then a passed total deadline fails it, then the
      -- lost lease is reaped and charged to the recovery budget.
      case
        when l.task_id is null or l.expires_at <= p_now then
          case when not t.cancel_requested and t.total_deadline_at <= p_now then 'deadline_total'
               else 'reaped' end
        when ripresa.cancel_due_at(t.cancel_requested, t.cancel_requested_at, t.cancel_lease_ms) <= p_now
          then 'cancelled'
        when t.total_deadline_at <= p_now then 'deadline_total'
        when t.attempt_deadline_at <= p_now then 'deadline_run'
        when t.progress_ms is not null and ripresa.add_ms_saturating(t.progress_at, t.progress_ms) <= p_now
          then 'deadline_progress'
      end as what
    from ripresa.tasks as t
    left join ripresa.leases as l on l.task_id = t.id
    where t.id = any (p_ids) and t.state = 'running'
  ),
  -- What each row is charged: one failure for an attempt that failed with its lease held; one
  -- loss for a lost lease, whether it is retried, quarantined or failed by a passed total deadline
  -- (THE LOST-LEASE CHARGE, contract section 2, expire: the recovery budget, revised OI-14), never
    -- a failure; nothing for a cancellation, enforced or found with the lease gone.
  c as (
    select d.*,
      case when d.what = 'cancelled' or d.lease_gone then d.failures else d.failures + 1 end as failures_after,
      case when d.lease_gone and not d.cancel_requested then d.losses + 1 else d.losses end as losses_after
    from d
  ),
  -- Rows that leave running, with their error and, for a retryable failure, the retry time.
  -- Materialized once: retry_delay_ms draws the jitter.
  f as materialized (
    select c.id, c.epoch, c.what, c.cancel_requested, c.total_deadline_at, c.failures_after, c.losses_after,
      c.lease_gone, c.what = 'reaped' and not c.cancel_requested and c.losses_after >= c.max_losses as exhausted,
      case when c.what = 'reaped' and not c.cancel_requested and c.losses_after >= c.max_losses
        then jsonb_build_object('type', 'recovery_budget_exhausted', 'losses', c.losses_after,
          'message', format('the task lost its lease %s times, its recovery budget (max_losses)', c.losses_after))
      else case c.what
        when 'deadline_total' then jsonb_build_object('type', 'deadline_exceeded', 'deadline', 'total',
          'message', 'the task passed its total deadline')
        when 'reaped' then jsonb_build_object('type', 'lease_expired',
          'message', 'the lease expired before the attempt finished')
        when 'deadline_run' then jsonb_build_object('type', 'deadline_exceeded', 'deadline', 'run',
          'message', 'the attempt passed its run deadline')
        when 'deadline_progress' then jsonb_build_object('type', 'deadline_exceeded', 'deadline', 'progress',
          'message', 'the attempt made no durable progress within its progress deadline')
        when 'cancelled' then jsonb_build_object('type', 'cancel_enforced',
          'message', 'the lease holder did not acknowledge the cancellation within one lease')
      end end as error,
      case when c.cancel_requested then null
        -- A lost lease retries after the recovery backoff while the recovery budget lasts.
        when c.what = 'reaped' and c.losses_after < c.max_losses
          then ripresa.add_ms_saturating(p_now, ripresa.recovery_delay_ms(c.losses_after))
        when c.what in ('deadline_run', 'deadline_progress') and c.failures_after < c.max_attempts
          then ripresa.add_ms_saturating(p_now, ripresa.retry_delay_ms(c.retry, c.failures_after)) end as retry_at
    from c
    where c.what in ('deadline_total', 'reaped', 'deadline_run', 'deadline_progress', 'cancelled')
  ),
  -- A retry due at or after the total deadline fails now instead.
  -- The attempt's outcome, one column for the attempt row and the task's provenance (E18): lost
  -- whenever the lease was gone, even when a total deadline fails the task or a cancellation ends it.
  h as (
    select f.id, f.epoch, f.what, f.cancel_requested, f.error, f.failures_after, f.losses_after, f.exhausted,
      case when f.total_deadline_at is null or f.retry_at < f.total_deadline_at then f.retry_at end as retry_at,
      case when f.what = 'cancelled' then 'cancelled' when f.lease_gone then 'lost' else 'failed' end as outcome
    from f
  ),
  ended as (
    update ripresa.attempts as a set
      ended_at = p_now,
      outcome = h.outcome,
      error = h.error
    from h
    where a.task_id = h.id and a.epoch = h.epoch
  ),
  dropped as (
    delete from ripresa.leases as l using h where l.task_id = h.id
  ),
  moved as (
    update ripresa.tasks as t set
      state = case
        when h.what = 'cancelled' or h.cancel_requested then 'cancelled'
        -- The recovery budget exhausted: quarantined (not final), for an operator to look at.
        when h.exhausted then 'quarantined'
        when h.retry_at is null then 'failed'
        when h.retry_at <= p_now then 'ready'
        else 'scheduled' end,
      entered_by = ripresa.entered_code(h.outcome),
      entered_at = p_now,
      run_at = coalesce(h.retry_at, t.run_at),
      finished_at = case when h.retry_at is null and not h.exhausted then p_now end,
      -- Retention fixed at the final transition (E17): the queue's retention now, probed per row.
      expire_at = case when h.retry_at is null and not h.exhausted
                       then ripresa.add_ms(p_now, (select q.retention_ms from ripresa.queues as q where q.name = t.queue)) end,
      failures = h.failures_after,
      losses = h.losses_after,
      error = h.error,
      worker_id = null,
      lease_token = null,
      attempt_deadline_at = null
    from h
    where t.id = h.id
  )
  select coalesce(jsonb_object_agg(c.what, c.n), '{}') into v_counts
  from (select d.what, count(*) as n from d where d.what is not null group by d.what) as c;
  return v_counts;
end $$;

-- When running's next item falls due: the running set is bounded, so a scan of it, past the rows
-- it deferred, or the earliest of those. Each task's lease and deferral are probes by its id
-- (rule g).
create function ripresa.running_next_due(p_now timestamptz, p_clear boolean default false) returns timestamptz
language plpgsql stable
as $$
begin
  return least(
    (select min(least(coalesce((select l.expires_at from ripresa.leases as l where l.task_id = t.id), p_now),
              t.attempt_deadline_at, t.total_deadline_at,
              case when t.progress_ms is not null then ripresa.add_ms_saturating(t.progress_at, t.progress_ms) end,
              ripresa.cancel_due_at(t.cancel_requested, t.cancel_requested_at, t.cancel_lease_ms)))
     from ripresa.tasks as t
     where t.state = 'running'
       and (p_clear or (select d.task_id from ripresa.tick_deferrals as d where d.job = 2 and d.task_id = t.id) is null)),
    case when not p_clear then ripresa.tick_deferred_next(2) end);
end $$;

-- Job 2, running (405_tick_promote.sql is the template). A batch selects at most 125 tasks, and
-- admits them by the rows their transitions will write (tick_prefix, 400_tick.sql, rule f): four
-- for most (the task, its lease, its attempt and its parent), more for a task whose final
-- transition deletes its parent's wait and records its children, or frees slots, and the move of
-- one that may end final (E17); the rest, which this transaction holds, start the next batch. One
-- that alone writes more than a batch runs alone.
create function ripresa.tick_running(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
set plan_cache_mode = force_generic_plan
as $$
declare
  v_run ripresa.tick_run := ripresa.tick_start(2, 'running', p_subxacts, true, p_now, '{}');
  v_items ripresa.tick_item[];
  v_ids uuid[];
  v_after_id uuid := '00000000-0000-0000-0000-000000000000';
  v_clear boolean := ripresa.tick_deferred_next(2) is null;
  v_pass int := 0;
  v_held uuid[];
  v_sel int;
  v_prefix record;
begin
  if not ripresa.tick_lock(2) then
    return ripresa.tick_skipped(ripresa.running_next_due(p_now));
  end if;
  loop
    if v_pass = 0 then
      v_ids := case when v_clear then '{}' else ripresa.tick_deferred_due(2, p_now, 125) end;
      v_items := array(select row(p_now, t.id, null)::ripresa.tick_item from ripresa.tasks as t
                       where t.id = any (v_ids) order by t.id for no key update skip locked);
    else
      if v_pass > 1 and clock_timestamp() >= p_budget_end then
        v_run.more := true;
        exit;
      end if;
      -- The next batch of due running tasks. Running tasks without a lease row are due too.
      -- Each one's lease is a probe by its id (the limit keeps the planner from turning it into
      -- a join), and so is its deferral.
      v_items := array(
        select row(least(coalesce(l.expires_at, p_now), t.attempt_deadline_at, t.total_deadline_at,
                case when t.progress_ms is not null then ripresa.add_ms_saturating(t.progress_at, t.progress_ms) end,
                ripresa.cancel_due_at(t.cancel_requested, t.cancel_requested_at, t.cancel_lease_ms)
              ), t.id, null)::ripresa.tick_item
        from ripresa.tasks as t
        left join lateral (select l.task_id, l.expires_at from ripresa.leases as l
                           where l.task_id = t.id limit 1) as l on true
        where t.state = 'running' and t.id > v_after_id
          and (l.task_id is null or l.expires_at <= p_now or t.attempt_deadline_at <= p_now
               or t.total_deadline_at <= p_now
               or (t.progress_ms is not null and ripresa.add_ms_saturating(t.progress_at, t.progress_ms) <= p_now)
               or ripresa.cancel_due_at(t.cancel_requested, t.cancel_requested_at, t.cancel_lease_ms) <= p_now)
          and (v_clear or (select d.task_id from ripresa.tick_deferrals as d
                           where d.job = 2 and d.task_id = t.id) is null)
        order by t.id
        limit 125
        for no key update of t skip locked);
      exit when cardinality(v_items) = 0;
    end if;
    v_pass := v_pass + 1;
    continue when cardinality(v_items) = 0;
    -- Its lease, attempt, parent and waits too, without waiting (rule c), then the prefix within
    -- the batch's rows (rule f), a deferral's delete each in a batch of deferred rows; the rows
    -- after it are selected again, held already, by the next batch.
    v_held := ripresa.tick_lock_related(array(select i.id from unnest(v_items) as i), true, true);
    v_sel := cardinality(v_items);
    v_prefix := ripresa.tick_prefix(v_held, 'running', ripresa.tick_batch_size(),
      case when v_pass = 1 then 1 else 0 end, true);
    if cardinality(v_prefix.o_ids) < cardinality(v_held) then
      v_items := v_items[1:array_position(array(select i.id from unnest(v_items) as i),
                                          v_prefix.o_ids[cardinality(v_prefix.o_ids)])];
    end if;
    if v_pass > 1 then
      v_after_id := (v_items[cardinality(v_items)]).id;
    end if;
    v_run := ripresa.tick_batch(v_run, v_prefix.o_ids, (select min(i.due) from unnest(v_items) as i), v_pass = 1);
    -- What each final transition's move may write of its history (rule f; history_move_out).
    v_run.moves := v_prefix.o_moves;
    v_run.locked := v_run.locked + cardinality(v_items) - cardinality(v_run.ids);
    loop
      v_run := ripresa.tick_next(v_run);
      exit when v_run.lo is null;
      begin
        v_run := ripresa.tick_ok(v_run, ripresa.running_rows(v_run.ids[v_run.lo:v_run.hi], v_run.at));
      exception
        when serialization_failure or deadlock_detected then raise;
        when others then
          if ripresa.tick_error_kind(sqlstate) = 'fatal' then raise; end if;
          v_run := ripresa.tick_failed(v_run, sqlstate, sqlerrm);
      end;
    end loop;
    exit when v_run.more or (v_pass > 1 and v_sel < 125 and cardinality(v_items) = v_sel);
  end loop;
  return ripresa.tick_report(v_run, ripresa.running_next_due(p_now, v_clear and v_run.deferred + v_run.locked = 0), null);
end $$;
