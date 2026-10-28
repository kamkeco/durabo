-- tick: maintenance off the claim path (contract section 8; design rules 3 and 4). Each job is a
-- function ripresa.tick_<job>(p_now, p_budget_end, p_subxacts) returning its report, called once
-- per tick by ripresa_v1.tick (490_tick_api.sql). A job:
-- - takes its own transaction-scoped advisory lock and skips when another caller holds it;
-- - finds due work with an index probe, in batches of at most tick_batch_size() rows, locked
--   FOR NO KEY UPDATE SKIP LOCKED;
-- - processes a batch with one set-based statement in one exception block (one subtransaction),
--   and only when that raises retries the batch in halves, down to the bad row, which it
--   quarantines. A clean batch costs one subtransaction, one bad row in 500 about ten;
-- - stops on its wall-clock and subtransaction budgets, and reports what it did.
-- tick_promote, below, is the template for new jobs.

-- Finished tasks keep their history this long per queue: index for the retention job.
create index tasks_finished on ripresa.tasks (queue, finished_at, id)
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
-- next_due_at folds skipped work too (contract section 8).
create function ripresa.tick_skipped(p_next_due timestamptz) returns jsonb
language sql stable
as $$ select jsonb_build_object('skipped', true, 'next_due_at', ripresa.iso(p_next_due)) $$;

-- Rows per batch: what one pass may touch.
create function ripresa.tick_batch_size() returns int
language sql immutable
as $$ select 500 $$;

-- Subtransactions all of one tick's jobs may use: PostgreSQL caches 64 per backend, and a
-- transaction with more slows every snapshot in the cluster until it ends.
create function ripresa.tick_max_subxacts() returns int
language sql immutable
as $$ select 48 $$;

-- A job's report (contract section 8): the standard keys, then the job's own counters.
create function ripresa.tick_job_report(
  p_started timestamptz, p_now timestamptz, p_processed int, p_quarantined int, p_errors int,
  p_oldest_due timestamptz, p_next_due timestamptz, p_more boolean, p_batches int, p_split int,
  p_subxacts int, p_extra jsonb default '{}')
returns jsonb
language sql volatile
as $$
  select jsonb_build_object(
    'processed', p_processed, 'quarantined', p_quarantined, 'errors', p_errors,
    'lag_ms', case when p_oldest_due is not null then greatest(0, ripresa.ms_between(p_oldest_due, p_now)) end,
    'next_due_at', ripresa.iso(p_next_due), 'more', p_more, 'batches', p_batches, 'split', p_split,
    'subxacts', p_subxacts,
    -- The job's own wall-clock time: the one other use of the wall clock, for the report only.
    'duration_ms', round(extract(epoch from (clock_timestamp() - p_started)) * 1000, 3)
  ) || p_extra
$$;

-- Quarantines a row that made a maintenance job fail (T13), from whatever state it's in. If even
-- that fails, records the error in ripresa.maintenance_errors and warns. Returns whether the row
-- was quarantined. Uses one subtransaction.
create function ripresa.quarantine_row(
  p_task_id uuid, p_job text, p_sqlstate text, p_message text, p_now timestamptz)
returns boolean
language plpgsql
as $$
declare
  v_error jsonb := jsonb_build_object(
    'type', 'maintenance_error', 'message', left(coalesce(p_message, ''), 4000),
    'job', p_job, 'sqlstate', p_sqlstate);
  v_task ripresa.tasks;
begin
  begin
    select * into v_task from ripresa.tasks as t where t.id = p_task_id for no key update;
    if v_task.state = 'running' then
      perform ripresa.end_attempt(p_task_id, v_task.epoch, 'quarantined', v_error, p_now);
    end if;
    delete from ripresa.leases as l where l.task_id = p_task_id;
    update ripresa.tasks as t set
      state = 'quarantined', error = v_error, worker_id = null, lease_token = null,
      attempt_deadline_at = null
    where t.id = p_task_id;
    raise warning 'ripresa: tick job % quarantined task %: % (%)', p_job, p_task_id, p_message, p_sqlstate;
    return true;
  exception when others then
    begin
      insert into ripresa.maintenance_errors (id, at, job, task_id, sqlstate, message)
      values (ripresa.uuidv7(), p_now, p_job, p_task_id, p_sqlstate, p_message);
    exception when others then
      null;
    end;
    raise warning 'ripresa: tick job % could not process or quarantine task %: % (%)',
      p_job, p_task_id, p_message, p_sqlstate;
    return false;
  end;
end $$;

-- promote's set-based statement: scheduled → ready (T02) for the due rows of one batch.
create function ripresa.promote_rows(p_ids uuid[], p_now timestamptz) returns int
language plpgsql
as $$
declare
  v_n int;
begin
  update ripresa.tasks as t set state = 'ready'
  where t.id = any (p_ids) and t.state = 'scheduled' and t.run_at <= p_now;
  get diagnostics v_n = row_count;
  return v_n;
end $$;

-- When promote's next item falls due: the head of tasks_scheduled.
create function ripresa.promote_next_due() returns timestamptz
language sql stable
as $$
  select t.run_at from ripresa.tasks as t
  where t.state = 'scheduled' order by t.run_at, t.id limit 1
$$;

-- Job 1, promote: due scheduled tasks become ready. The template for every job.
create function ripresa.tick_promote(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
as $$
declare
  v_started timestamptz := clock_timestamp();
  v_items ripresa.tick_item[];
  v_at timestamptz;
  v_ids uuid[];
  v_n int;
  v_after_due timestamptz := '-infinity';
  v_after_id uuid := '00000000-0000-0000-0000-000000000000';
  v_oldest timestamptz;
  v_next timestamptz;
  v_todo int[];
  v_lo int;
  v_hi int;
  v_processed int := 0;
  v_quarantined int := 0;
  v_errors int := 0;
  v_batches int := 0;
  v_split int := 0;
  v_subxacts int := 0;
  v_more boolean := false;
begin
  if not ripresa.tick_lock(1) then
    return ripresa.tick_skipped(ripresa.promote_next_due());
  end if;
  loop
    -- The next batch: an index probe on tasks_scheduled, after the previous batch's key.
    v_items := array(
      select row(t.run_at, t.id, null)::ripresa.tick_item from ripresa.tasks as t
      where t.state = 'scheduled' and t.run_at <= p_now
        and (t.run_at, t.id) > (v_after_due, v_after_id)
      order by t.run_at, t.id
      limit 500
      for no key update skip locked);
    v_n := cardinality(v_items);
    exit when v_n = 0;
    v_ids := array(select i.id from unnest(v_items) as i);
    v_oldest := coalesce(v_oldest, (v_items[1]).due);
    v_after_due := (v_items[v_n]).due;
    v_after_id := (v_items[v_n]).id;
    v_at := ripresa.fence_now();

    -- One statement for the whole batch; halves, down to single rows, only when it raises.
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
        v_processed := v_processed + ripresa.promote_rows(v_ids[v_lo:v_hi], v_at);
      exception when others then
        if v_lo = v_hi then
          v_subxacts := v_subxacts + 1;
          if ripresa.quarantine_row(v_ids[v_lo], 'promote', sqlstate, sqlerrm, p_now) then
            v_quarantined := v_quarantined + 1;
          else
            v_errors := v_errors + 1;
          end if;
        else
          if v_lo = 1 and v_hi = v_n then
            v_split := v_split + 1;
          end if;
          -- The left half is processed first.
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

  v_next := ripresa.promote_next_due();
  return ripresa.tick_job_report(v_started, p_now, v_processed, v_quarantined, v_errors, v_oldest,
    v_next, v_more, v_batches, v_split, v_subxacts, jsonb_build_object('promoted', v_processed));
end $$;
