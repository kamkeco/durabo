-- tick: maintenance off the claim path (design rules 3 and 4). Each job takes its own
-- transaction-scoped advisory lock, so concurrent callers never run the same job at once, and
-- works in batches of 100 rows locked with SKIP LOCKED. Every row is processed in its own
-- subtransaction: a row that raises is quarantined with the error recorded, and the rest proceed.
-- E05 hardens this.

-- Finished tasks keep their history this long per queue: index for the retention job.
create index tasks_finished on ripresa.tasks (queue, finished_at)
  where state in ('succeeded', 'failed', 'cancelled');

-- Advisory lock keys: (ripresa.lock_space(), job number).
create function ripresa.lock_space() returns int
language sql immutable parallel safe
as $$ select 1380536402 $$; -- 'RIPR'

-- Quarantines a row that made a maintenance job fail. If even that fails, records the error in
-- ripresa.maintenance_errors and warns. Returns whether the row was quarantined.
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

-- Promotes due scheduled tasks to ready.
create function ripresa.tick_promote(p_now timestamptz, p_budget_end timestamptz) returns jsonb
language plpgsql
as $$
declare
  v_done int := 0;
  v_quarantined int := 0;
  v_errors int := 0;
  v_more boolean := false;
  v_batch int;
  v_last_run_at timestamptz := '-infinity';
  v_last_id uuid := '00000000-0000-0000-0000-000000000000';
  r record;
begin
  if not pg_try_advisory_xact_lock(ripresa.lock_space(), 1) then
    return jsonb_build_object('skipped', true);
  end if;
  loop
    v_batch := 0;
    for r in
      select t.id, t.run_at from ripresa.tasks as t
      where t.state = 'scheduled' and t.run_at <= p_now
        and (t.run_at, t.id) > (v_last_run_at, v_last_id)
      order by t.run_at, t.id
      limit 100
      for no key update skip locked
    loop
      v_batch := v_batch + 1;
      v_last_run_at := r.run_at;
      v_last_id := r.id;
      begin
        update ripresa.tasks as t set state = 'ready' where t.id = r.id and t.state = 'scheduled';
        v_done := v_done + 1;
      exception when others then
        if ripresa.quarantine_row(r.id, 'promote', sqlstate, sqlerrm, p_now) then
          v_quarantined := v_quarantined + 1;
        else
          v_errors := v_errors + 1;
        end if;
      end;
    end loop;
    exit when v_batch < 100;
    -- The budget is real elapsed time, the one other use of the wall clock: it bounds tick's own
    -- work and no task logic depends on it.
    if clock_timestamp() >= p_budget_end then
      v_more := true;
      exit;
    end if;
  end loop;
  return jsonb_build_object('promoted', v_done, 'quarantined', v_quarantined, 'errors', v_errors,
    'more', v_more);
end $$;

-- One running task, locked by the caller: reaps an expired lease or enforces a deadline.
-- Returns what it did, or NULL when the task needs nothing.
create function ripresa.tick_running_row(p_task_id uuid, p_now timestamptz) returns text
language plpgsql
as $$
declare
  v_error jsonb;
  v_result record;
  v_task ripresa.tasks;
  v_expires timestamptz;
begin
  select * into v_task from ripresa.tasks as t where t.id = p_task_id for no key update;
  if v_task.state is distinct from 'running' then
    return null;
  end if;
  select l.expires_at into v_expires from ripresa.leases as l where l.task_id = p_task_id;
  return ripresa.tick_running_task(v_task, v_expires, p_now);
end $$;

create function ripresa.tick_running_task(
  p_task ripresa.tasks, p_lease_expires_at timestamptz, p_now timestamptz)
returns text
language plpgsql
as $$
declare
  v_error jsonb;
  v_result record;
begin
  if p_task.total_deadline_at <= p_now then
    v_error := jsonb_build_object('type', 'deadline_exceeded', 'deadline', 'total',
      'message', 'the task passed its total deadline');
    perform ripresa.end_attempt(p_task.id, p_task.epoch, 'failed', v_error, p_now);
    update ripresa.tasks as t set failures = t.failures + 1, error = v_error where t.id = p_task.id;
    perform ripresa.leave_running(p_task.id,
      case when p_task.cancel_requested then 'cancelled' else 'failed' end, null, p_now);
    return 'deadline_total';
  elsif p_lease_expires_at is null or p_lease_expires_at <= p_now then
    v_result := ripresa.fail_attempt(p_task, 'lost', jsonb_build_object('type', 'lease_expired',
      'message', 'the lease expired before the attempt finished'), true, p_now);
    return 'reaped';
  elsif p_task.attempt_deadline_at <= p_now then
    v_result := ripresa.fail_attempt(p_task, 'failed', jsonb_build_object('type', 'deadline_exceeded',
      'deadline', 'run', 'message', 'the attempt passed its run deadline'), true, p_now);
    return 'deadline_run';
  elsif p_task.progress_ms is not null and ripresa.add_ms(p_task.progress_at, p_task.progress_ms) <= p_now then
    v_result := ripresa.fail_attempt(p_task, 'failed', jsonb_build_object('type', 'deadline_exceeded',
      'deadline', 'progress', 'message', 'the attempt made no durable progress within its progress deadline'),
      true, p_now);
    return 'deadline_progress';
  end if;
  return null;
end $$;

-- Reaps expired leases and enforces run, progress and total deadlines on the running set,
-- which worker concurrency bounds.
create function ripresa.tick_running(p_now timestamptz, p_budget_end timestamptz) returns jsonb
language plpgsql
as $$
declare
  v_counts jsonb := '{}';
  v_quarantined int := 0;
  v_errors int := 0;
  v_more boolean := false;
  v_batch int;
  v_last_id uuid := '00000000-0000-0000-0000-000000000000';
  v_what text;
  r record;
begin
  if not pg_try_advisory_xact_lock(ripresa.lock_space(), 2) then
    return jsonb_build_object('skipped', true);
  end if;
  loop
    v_batch := 0;
    -- Running tasks without a lease row are found too, and reaped as lost.
    for r in
      select t.id from ripresa.tasks as t
      left join ripresa.leases as l on l.task_id = t.id
      where t.state = 'running' and t.id > v_last_id
        and (l.expires_at is null or l.expires_at <= p_now or t.attempt_deadline_at <= p_now
             or t.total_deadline_at <= p_now
             or (t.progress_ms is not null and ripresa.add_ms(t.progress_at, t.progress_ms) <= p_now))
      order by t.id
      limit 100
      for no key update of t skip locked
    loop
      v_batch := v_batch + 1;
      v_last_id := r.id;
      begin
        v_what := ripresa.tick_running_row(r.id, p_now);
        if v_what is not null then
          v_counts := jsonb_set(v_counts, array[v_what],
            to_jsonb(coalesce((v_counts ->> v_what)::int, 0) + 1));
        end if;
      exception when others then
        if ripresa.quarantine_row(r.id, 'running', sqlstate, sqlerrm, p_now) then
          v_quarantined := v_quarantined + 1;
        else
          v_errors := v_errors + 1;
        end if;
      end;
    end loop;
    exit when v_batch < 100;
    if clock_timestamp() >= p_budget_end then
      v_more := true;
      exit;
    end if;
  end loop;
  return v_counts || jsonb_build_object('quarantined', v_quarantined, 'errors', v_errors,
    'more', v_more);
end $$;

-- Fails tasks that aren't running and passed their start or total deadline.
create function ripresa.tick_deadlines(p_now timestamptz, p_budget_end timestamptz) returns jsonb
language plpgsql
as $$
declare
  v_done int := 0;
  v_quarantined int := 0;
  v_errors int := 0;
  v_more boolean := false;
  v_batch int;
  v_last_at timestamptz := '-infinity';
  v_last_id uuid := '00000000-0000-0000-0000-000000000000';
  v_which text;
  r record;
begin
  if not pg_try_advisory_xact_lock(ripresa.lock_space(), 3) then
    return jsonb_build_object('skipped', true);
  end if;
  loop
    v_batch := 0;
    for r in
      select t.id, least(t.start_deadline_at, t.total_deadline_at) as due,
             t.start_deadline_at, t.total_deadline_at
      from ripresa.tasks as t
      where t.state in ('scheduled', 'ready', 'held', 'waiting')
        and (t.start_deadline_at is not null or t.total_deadline_at is not null)
        and least(t.start_deadline_at, t.total_deadline_at) <= p_now
        and (least(t.start_deadline_at, t.total_deadline_at), t.id) > (v_last_at, v_last_id)
      order by least(t.start_deadline_at, t.total_deadline_at), t.id
      limit 100
      for no key update skip locked
    loop
      v_batch := v_batch + 1;
      v_last_at := r.due;
      v_last_id := r.id;
      begin
        v_which := case when r.total_deadline_at <= p_now then 'total' else 'start' end;
        update ripresa.tasks as t set
          state = 'failed', finished_at = p_now,
          error = jsonb_build_object('type', 'deadline_exceeded', 'deadline', v_which,
            'message', format('the task passed its %s deadline', v_which))
        where t.id = r.id and t.state in ('scheduled', 'ready', 'held', 'waiting');
        v_done := v_done + 1;
      exception when others then
        if ripresa.quarantine_row(r.id, 'deadlines', sqlstate, sqlerrm, p_now) then
          v_quarantined := v_quarantined + 1;
        else
          v_errors := v_errors + 1;
        end if;
      end;
    end loop;
    exit when v_batch < 100;
    if clock_timestamp() >= p_budget_end then
      v_more := true;
      exit;
    end if;
  end loop;
  return jsonb_build_object('failed', v_done, 'quarantined', v_quarantined, 'errors', v_errors,
    'more', v_more);
end $$;
