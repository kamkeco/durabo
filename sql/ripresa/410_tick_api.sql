-- tick, continued: retention and the public function.

-- Deletes finished tasks (with their attempts and checkpoints) once their queue's retention has
-- passed, and keeps their idempotency key reserved for one more retention period. Then drops
-- reservations that have run out. Costs one index probe per queue when there is nothing to do.
create function ripresa.tick_retention(p_now timestamptz, p_budget_end timestamptz) returns jsonb
language plpgsql
as $$
declare
  v_deleted int := 0;
  v_keys int := 0;
  v_errors int := 0;
  v_more boolean := false;
  v_queue record;
  r record;
begin
  if not pg_try_advisory_xact_lock(ripresa.lock_space(), 4) then
    return jsonb_build_object('skipped', true);
  end if;
  for v_queue in select q.name, q.retention_ms from ripresa.queues as q order by q.name loop
    for r in
      select t.id, t.idempotency_key from ripresa.tasks as t
      where t.queue = v_queue.name and t.state in ('succeeded', 'failed', 'cancelled')
        and t.finished_at <= p_now - v_queue.retention_ms * interval '1 millisecond'
      order by t.finished_at
      limit 100
      for update skip locked
    loop
      begin
        if r.idempotency_key is not null then
          update ripresa.idempotency_keys as k
          set expires_at = ripresa.add_ms(p_now, v_queue.retention_ms)
          where k.queue = v_queue.name and k.key = r.idempotency_key and k.task_id = r.id;
        end if;
        delete from ripresa.tasks as t where t.id = r.id;
        v_deleted := v_deleted + 1;
      exception when others then
        -- A row that can't be deleted stays, and is reported; it never blocks the others.
        v_errors := v_errors + 1;
        begin
          insert into ripresa.maintenance_errors (id, at, job, task_id, sqlstate, message)
          values (ripresa.uuidv7(), p_now, 'retention', r.id, sqlstate, sqlerrm);
        exception when others then
          null;
        end;
      end;
    end loop;
    if clock_timestamp() >= p_budget_end then
      v_more := true;
      exit;
    end if;
  end loop;
  delete from ripresa.idempotency_keys as k
  where k.ctid = any (array(
    select k2.ctid from ripresa.idempotency_keys as k2
    where k2.expires_at <= p_now
      and not exists (select 1 from ripresa.tasks as t where t.id = k2.task_id)
    limit 1000));
  get diagnostics v_keys = row_count;
  return jsonb_build_object('deleted', v_deleted, 'keys_expired', v_keys, 'errors', v_errors,
    'more', v_more);
end $$;

-- When tick next has work: the earliest due scheduled task, lease expiry or deadline. NULL when
-- nothing is pending.
create function ripresa.next_due_at() returns timestamptz
language sql stable
as $$
  select least(
    (select min(t.run_at) from ripresa.tasks as t where t.state = 'scheduled'),
    (select min(least(l.expires_at, t.attempt_deadline_at, t.total_deadline_at,
                      case when t.progress_ms is not null then ripresa.add_ms(t.progress_at, t.progress_ms) end))
     from ripresa.tasks as t join ripresa.leases as l on l.task_id = t.id
     where t.state = 'running'),
    (select min(least(t.start_deadline_at, t.total_deadline_at))
     from ripresa.tasks as t
     where t.state in ('scheduled', 'ready', 'held', 'waiting')
       and (t.start_deadline_at is not null or t.total_deadline_at is not null)))
$$;

-- Runs every maintenance job once, for about p_max_ms (1 to 60,000) of work each at most, and
-- returns when the next item falls due (never before now; NULL when nothing is pending) and a
-- report of what each job did. Concurrent callers skip jobs another caller is running.
create function ripresa_v1.tick(p_worker_id uuid default null, p_max_ms int default 100)
returns table (next_due_at timestamptz, report jsonb)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
as $$
#variable_conflict use_column
declare
  v_now timestamptz := ripresa.now();
  v_budget_end timestamptz;
  v_report jsonb := '{}';
  v_job jsonb;
  v_more boolean := false;
  v_next timestamptz;
begin
  perform ripresa.check_int('max_ms', p_max_ms, 1, 60000);
  v_budget_end := clock_timestamp() + p_max_ms * interval '1 millisecond';

  v_job := ripresa.tick_promote(v_now, v_budget_end);
  v_report := v_report || jsonb_build_object('promote', v_job);
  v_more := v_more or coalesce((v_job ->> 'more')::boolean, false);

  v_job := ripresa.tick_running(v_now, v_budget_end);
  v_report := v_report || jsonb_build_object('running', v_job);
  v_more := v_more or coalesce((v_job ->> 'more')::boolean, false);

  v_job := ripresa.tick_deadlines(v_now, v_budget_end);
  v_report := v_report || jsonb_build_object('deadlines', v_job);
  v_more := v_more or coalesce((v_job ->> 'more')::boolean, false);

  v_job := ripresa.tick_retention(v_now, v_budget_end);
  v_report := v_report || jsonb_build_object('retention', v_job);
  v_more := v_more or coalesce((v_job ->> 'more')::boolean, false);

  -- Work left over is due now; NULL (nothing pending) stays NULL.
  v_next := ripresa.next_due_at();
  -- E06 begin (sql/ripresa/530_wait_jobs.sql): wait timeouts, then the cancellation cascade.
  -- One subtransaction budget for both, 30 of the 64 a transaction caches: each job counts every
  -- subtransaction it opens, and the cascade gets what the waits job left.
  v_job := ripresa.tick_waits(v_now, v_budget_end, 30);
  v_report := v_report || jsonb_build_object('waits', v_job);
  v_more := v_more or coalesce((v_job ->> 'more')::boolean, false);
  v_job := ripresa.tick_cascade(v_now, v_budget_end, 30 - coalesce((v_job ->> 'subxacts')::int, 0));
  v_report := v_report || jsonb_build_object('cascade', v_job);
  v_more := v_more or coalesce((v_job ->> 'more')::boolean, false);
  -- Their pending work, read after they ran, whether they ran or a concurrent tick holds them.
  v_next := least(v_next, ripresa.wait_jobs_next_due(v_now));
  -- E06 end
  if v_more then
    v_next := v_now;
  elsif v_next is not null then
    v_next := greatest(v_next, v_now);
  end if;
  next_due_at := v_next;
  report := v_report || jsonb_build_object('now', ripresa.iso(v_now));
  return next;
end $$;
