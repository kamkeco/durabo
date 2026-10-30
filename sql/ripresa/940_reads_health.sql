-- Reads for the CLI and the web UI (E19), part 5: what `ripresa doctor` asks the engine.

-- What tick's jobs (contract section 8) have waiting for them on the database clock: for each job
-- with something due, the earliest item that fell due and isn't done, how long ago (lag_ms) and
-- which. Workers call tick about once a second, so a lag of more than a few seconds means nothing
-- calls it, or not often enough. Each probe reads an index head, retention one per queue (at most
-- 1,000 queues) past the tasks retention set aside (tick_deferrals, job 4).
create function ripresa_v1.maintenance_lag()
returns table (job text, due_at timestamptz, lag_ms bigint, item text)
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
as $$
#variable_conflict use_column
declare
  v_now timestamptz := ripresa.now();
  r record;
  q record;
  v_due timestamptz;
  v_best timestamptz;
  v_item text;
begin
  -- promote: the scheduled task due first.
  select t.run_at as at, t.id into r from ripresa.tasks as t
  where t.state = 'scheduled' order by t.run_at, t.id limit 1;
  if found and r.at <= v_now then
    job := 'promote'; due_at := r.at; item := format('scheduled task %s', r.id);
    lag_ms := ripresa.ms_between(due_at, v_now);
    return next;
  end if;
  -- running: expired leases, from the running set, which worker concurrency bounds.
  select min(l.expires_at) as at, count(*) filter (where l.expires_at <= v_now) as n into r
  from ripresa.tasks as t join ripresa.leases as l on l.task_id = t.id
  where t.state = 'running';
  if r.at is not null and r.at <= v_now then
    job := 'running'; due_at := r.at; item := format('%s expired lease(s)', r.n);
    lag_ms := ripresa.ms_between(due_at, v_now);
    return next;
  end if;
  -- schedules: the active schedule due first.
  select s.due_at as at, s.name into r from ripresa.schedules as s
  where s.state = 'active' order by s.due_at, s.name limit 1;
  if found and r.at <= v_now then
    job := 'schedules'; due_at := r.at; item := format('schedule %s', r.name);
    lag_ms := ripresa.ms_between(due_at, v_now);
    return next;
  end if;
  -- deadlines: a start or total deadline of a task that isn't running (tasks_pending_deadline).
  select least(t.start_deadline_at, t.total_deadline_at) as at, t.id into r from ripresa.tasks as t
  where t.state in ('scheduled', 'ready', 'held', 'waiting')
    and (t.start_deadline_at is not null or t.total_deadline_at is not null)
  order by least(t.start_deadline_at, t.total_deadline_at), t.id limit 1;
  if found and r.at <= v_now then
    job := 'deadlines'; due_at := r.at; item := format('task %s', r.id);
    lag_ms := ripresa.ms_between(due_at, v_now);
    return next;
  end if;
  -- waits: the wait whose timeout passed first.
  select w.deadline_at as at, w.task_id as id into r from ripresa.waits as w
  where w.deadline_at is not null order by w.deadline_at, w.task_id limit 1;
  if found and r.at <= v_now then
    job := 'waits'; due_at := r.at; item := format('waiting task %s', r.id);
    lag_ms := ripresa.ms_between(due_at, v_now);
    return next;
  end if;
  -- cascade: tasks queued for cancellation, then final parents whose open children wait for it.
  select c.queued_at as at, c.task_id as id into r from ripresa.cancel_queue as c order by c.queued_at limit 1;
  if found then
    v_best := r.at;
    v_item := format('task %s queued for cancellation', r.id);
  end if;
  select t.finished_at as at, t.id into r from ripresa.tasks as t
  where t.cascade_pending and t.state in ('succeeded', 'failed', 'cancelled')
  order by t.finished_at, t.id limit 1;
  if found and (v_best is null or r.at < v_best) then
    v_best := r.at;
    v_item := format('children of task %s', r.id);
  end if;
  if v_best is not null and v_best <= v_now then
    job := 'cascade'; due_at := v_best; item := v_item;
    lag_ms := ripresa.ms_between(due_at, v_now);
    return next;
  end if;
  -- retention: per queue, its oldest finished task that retention hasn't set aside.
  v_best := null;
  for q in select x.name, x.retention_ms from ripresa.queues as x order by x.name limit 1000 loop
    for r in select t.id, t.finished_at as at from ripresa.tasks as t
             where t.state in ('succeeded', 'failed', 'cancelled') and t.queue = q.name
             order by t.queue, t.finished_at, t.id limit 20 loop
      continue when exists (select 1 from ripresa.tick_deferrals as d where d.job = 4 and d.task_id = r.id);
      v_due := ripresa.add_ms_saturating(r.at, q.retention_ms);
      if v_due <= v_now and (v_best is null or v_due < v_best) then
        v_best := v_due;
        v_item := format('task %s of queue %s', r.id, q.name);
      end if;
      exit;
    end loop;
  end loop;
  if v_best is not null then
    job := 'retention'; due_at := v_best; item := v_item;
    lag_ms := ripresa.ms_between(due_at, v_now);
    return next;
  end if;
end $$;

-- The role map (960_roles.sql) as it applies to the caller: each Ripresa role's functions by
-- signature, whether that function is installed, and whether the session's user holds the role
-- through configure_grants's mapping (member, with inherited privileges, of a mapped role).
-- `ripresa doctor` compares it with what the caller can execute. Every role that connects may call
-- it. PL/pgSQL, so it may refer to the role map defined after it.
create function ripresa_v1.role_map()
returns table (role text, signature text, installed boolean, mapped boolean)
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
begin
  return query
    select f.role, f.signature,
           exists (select 1 from pg_proc as p
                   where p.pronamespace = 'ripresa_v1'::regnamespace and ripresa.signature_of(p.oid) = f.signature),
           exists (select 1 from ripresa.role_grantees as g
                   where g.role = f.role and pg_has_role(session_user, g.grantee, 'USAGE'))
    from ripresa.role_functions as f;
end $$;
