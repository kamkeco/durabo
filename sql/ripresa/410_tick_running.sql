-- Job 2, running: the running set, which worker concurrency bounds. Expired leases (T17), run,
-- progress and total deadlines (T18), and enforced cancellations (OI-7). Contract sections 2 and 8.

-- When tick enforces a running task's cancellation: one lease after it noticed the request, now
-- when it hasn't noticed it yet (it notices it then), NULL without a request.
create function ripresa.cancel_due_at(
  p_requested boolean, p_noticed_at timestamptz, p_lease_ms int, p_now timestamptz)
returns timestamptz
language sql stable
as $$
  select case
    when not p_requested then null
    when p_noticed_at is null or p_lease_ms is null then p_now
    else ripresa.add_ms(p_noticed_at, p_lease_ms)
  end
$$;

-- Adds the counters of p_add to p_counts.
create function ripresa.tick_add_counts(p_counts jsonb, p_add jsonb) returns jsonb
language sql immutable
as $$
  select coalesce(jsonb_object_agg(k.key,
    coalesce((p_counts ->> k.key)::int, 0) + coalesce((p_add ->> k.key)::int, 0)), '{}')
  from jsonb_object_keys(p_counts || p_add) as k(key)
$$;

-- running's set-based statement for one batch of locked running tasks. Decides each row's fate
-- from its own columns and lease, then ends attempts, drops or extends leases and moves tasks in
-- one statement. Returns the count of each outcome: deadline_total, reaped, cancelled,
-- deadline_run, deadline_progress, noticed.
create function ripresa.running_rows(p_ids uuid[], p_now timestamptz)
returns jsonb
language plpgsql
as $$
declare
  v_counts jsonb;
begin
  with d as (
    select t.id, t.epoch, t.cancel_requested, t.failures, t.max_attempts, t.retry,
      t.total_deadline_at, l.lease_ms,
      case
        when t.total_deadline_at <= p_now then 'deadline_total'
        when l.task_id is null or l.expires_at <= p_now then 'reaped'
        when t.cancel_requested and t.cancel_noticed_at is not null
             and ripresa.add_ms(t.cancel_noticed_at, l.lease_ms) <= p_now then 'cancelled'
        when t.attempt_deadline_at <= p_now then 'deadline_run'
        when t.progress_ms is not null and ripresa.add_ms(t.progress_at, t.progress_ms) <= p_now
          then 'deadline_progress'
        when t.cancel_requested and t.cancel_noticed_at is null then 'noticed'
      end as what
    from ripresa.tasks as t
    left join ripresa.leases as l on l.task_id = t.id
    where t.id = any (p_ids) and t.state = 'running'
  ),
  -- What each row is charged: one failure for a failed attempt, nothing for an enforced
  -- cancellation.
  c as (
    select d.*,
      case d.what
        when 'cancelled' then d.failures
        -- THE LOST-LEASE CHARGE (contract section 2, expire): a reaped lease counts as a failure.
        -- Kept in this one place so it can move to a recovery budget of its own.
        when 'reaped' then d.failures + 1
        else d.failures + 1
      end as failures_after
    from d
  ),
  -- Rows that leave running, with their error and, for a retryable failure, the retry time.
  -- Materialized once: retry_delay_ms draws the jitter.
  f as materialized (
    select c.id, c.epoch, c.what, c.cancel_requested, c.total_deadline_at, c.failures_after,
      case c.what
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
      end as error,
      case when c.what in ('reaped', 'deadline_run', 'deadline_progress') and not c.cancel_requested
             and c.failures_after < c.max_attempts
        then ripresa.add_ms(p_now, ripresa.retry_delay_ms(c.retry, c.failures_after)) end as retry_at
    from c
    where c.what in ('deadline_total', 'reaped', 'deadline_run', 'deadline_progress', 'cancelled')
  ),
  -- A retry due at or after the total deadline fails now instead.
  h as (
    select f.id, f.epoch, f.what, f.cancel_requested, f.error, f.failures_after,
      case when f.total_deadline_at is null or f.retry_at < f.total_deadline_at then f.retry_at end as retry_at
    from f
  ),
  ended as (
    update ripresa.attempts as a set
      ended_at = p_now,
      outcome = case h.what when 'reaped' then 'lost' when 'cancelled' then 'cancelled' else 'failed' end,
      error = h.error
    from h
    where a.task_id = h.id and a.epoch = h.epoch
  ),
  dropped as (
    delete from ripresa.leases as l using h where l.task_id = h.id
  ),
  noticed as (
    update ripresa.tasks as t set cancel_noticed_at = p_now
    from d where t.id = d.id and d.what = 'noticed'
  ),
  moved as (
    update ripresa.tasks as t set
      state = case
        when h.what = 'cancelled' or h.cancel_requested then 'cancelled'
        when h.retry_at is null then 'failed'
        when h.retry_at <= p_now then 'ready'
        else 'scheduled' end,
      run_at = coalesce(h.retry_at, t.run_at),
      finished_at = case when h.retry_at is null then p_now end,
      failures = h.failures_after,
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

create function ripresa.tick_running(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
as $$
declare
  v_started timestamptz := clock_timestamp();
  v_ids uuid[];
  v_n int;
  v_after_id uuid := '00000000-0000-0000-0000-000000000000';
  v_batch_oldest timestamptz;
  v_oldest timestamptz;
  v_next timestamptz;
  v_counts jsonb := '{}';
  v_todo int[];
  v_lo int;
  v_hi int;
  v_quarantined int := 0;
  v_errors int := 0;
  v_batches int := 0;
  v_split int := 0;
  v_subxacts int := 0;
  v_more boolean := false;
  v_processed int;
begin
  if not ripresa.tick_lock(2) then
    return ripresa.tick_skipped();
  end if;
  loop
    -- The next batch of due running tasks. Running tasks without a lease row are due too.
    select coalesce(array_agg(s.id order by s.id), '{}'), min(s.due)
    into v_ids, v_batch_oldest
    from (select t.id,
            least(coalesce(l.expires_at, p_now), t.attempt_deadline_at, t.total_deadline_at,
              case when t.progress_ms is not null then ripresa.add_ms(t.progress_at, t.progress_ms) end,
              ripresa.cancel_due_at(t.cancel_requested, t.cancel_noticed_at, l.lease_ms, p_now)
            ) as due
          from ripresa.tasks as t
          left join ripresa.leases as l on l.task_id = t.id
          where t.state = 'running' and t.id > v_after_id
            and (l.task_id is null or l.expires_at <= p_now or t.attempt_deadline_at <= p_now
                 or t.total_deadline_at <= p_now
                 or (t.progress_ms is not null and ripresa.add_ms(t.progress_at, t.progress_ms) <= p_now)
                 or ripresa.cancel_due_at(t.cancel_requested, t.cancel_noticed_at, l.lease_ms, p_now) <= p_now)
          order by t.id
          limit 500
          for no key update of t skip locked) as s;
    v_n := cardinality(v_ids);
    exit when v_n = 0;
    v_oldest := least(v_oldest, v_batch_oldest);
    v_after_id := v_ids[v_n];

    v_todo := array[1, v_n];
    while cardinality(v_todo) > 0 loop
      if v_subxacts >= p_subxacts then
        v_more := true;
        exit;
      end if;
      v_lo := v_todo[cardinality(v_todo) - 1];
      v_hi := v_todo[cardinality(v_todo)];
      v_todo := v_todo[1:cardinality(v_todo) - 2];
      v_subxacts := v_subxacts + 1;
      v_batches := v_batches + 1;
      begin
        v_counts := ripresa.tick_add_counts(v_counts,
          ripresa.running_rows(v_ids[v_lo:v_hi], p_now));
      exception when others then
        if v_lo = v_hi then
          v_subxacts := v_subxacts + 1;
          if ripresa.quarantine_row(v_ids[v_lo], 'running', sqlstate, sqlerrm, p_now) then
            v_quarantined := v_quarantined + 1;
          else
            v_errors := v_errors + 1;
          end if;
        else
          if v_lo = 1 and v_hi = v_n then
            v_split := v_split + 1;
          end if;
          v_todo := v_todo || array[(v_lo + v_hi) / 2 + 1, v_hi, v_lo, (v_lo + v_hi) / 2];
        end if;
      end;
    end loop;
    exit when v_more or v_n < 500;
    if clock_timestamp() >= p_budget_end then
      v_more := true;
      exit;
    end if;
  end loop;

  -- When the next running task falls due: the running set is bounded, so a scan of it.
  select min(least(coalesce(l.expires_at, p_now), t.attempt_deadline_at, t.total_deadline_at,
           case when t.progress_ms is not null then ripresa.add_ms(t.progress_at, t.progress_ms) end,
           ripresa.cancel_due_at(t.cancel_requested, t.cancel_noticed_at, l.lease_ms, p_now)))
  into v_next
  from ripresa.tasks as t
  left join ripresa.leases as l on l.task_id = t.id
  where t.state = 'running';

  select coalesce(sum(c.value::int), 0) into v_processed from jsonb_each_text(v_counts) as c;
  return ripresa.tick_job_report(v_started, p_now, v_processed, v_quarantined, v_errors, v_oldest,
    v_next, v_more, v_batches, v_split, v_subxacts, v_counts);
end $$;
