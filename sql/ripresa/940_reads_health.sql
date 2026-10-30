-- Reads for the CLI and the web UI (E19), part 5: what `ripresa doctor` asks the engine.

-- What tick's jobs (contract section 8) have waiting for them on the database clock: for each job
-- with something due, the earliest item that fell due and isn't done, how long ago (lag_ms) and
-- which. Workers call tick about once a second, so a lag of more than a few seconds means nothing
-- calls it, or not often enough. Most probes read an index head. Two read more, within the call's
-- budget: running reads the running set (by id, two entries a task with its lease) up to half the
-- budget, and retention one queue after another (at most 1,000), past the tasks retention set
-- aside (tick_deferrals, job 4), with what's left. A probe the budget stopped says capped: its row
-- is what it found in what it read, or, when that was nothing, a row with no due_at or lag_ms that
-- says how far it got.
create function ripresa_v1.maintenance_lag()
returns table (job text, due_at timestamptz, lag_ms bigint, item text, capped boolean)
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
  v_left int := ripresa.cli_scan_rows();
  v_max int;
  v_queues int := 0;
  r record;
  q record;
  v_due timestamptz;
  v_best timestamptz;
  v_item text;
  v_stopped boolean := false;
begin
  capped := false;
  -- promote: the scheduled task due first.
  select t.run_at as at, t.id into r from ripresa.tasks as t
  where t.state = 'scheduled' order by t.run_at, t.id limit 1;
  if found and r.at <= v_now then
    job := 'promote'; due_at := r.at; item := format('scheduled task %s', r.id);
    lag_ms := ripresa.ms_between(due_at, v_now);
    return next;
  end if;
  -- running: expired leases, from the running set, which worker concurrency bounds; at most half
  -- the budget, two entries a task (its entry in tasks_running and its lease's). One task more
  -- than that tells there are more. The lease is looked up task by task: a join could read the
  -- whole of leases.
  v_max := v_left / 4;
  select min(x.at) as at, count(*) filter (where x.at <= v_now) as n, count(*) as read into r
  from (select (select l.expires_at from ripresa.leases as l where l.task_id = t.id) as at
        from ripresa.tasks as t where t.state = 'running' limit v_max + 1) as x;
  v_left := v_left - 2 * r.read;
  if r.at is not null and r.at <= v_now then
    job := 'running'; due_at := r.at; capped := r.read > v_max;
    item := format('%s expired lease(s)%s', r.n, case when capped then format(' among the first %s running tasks', v_max) else '' end);
    lag_ms := ripresa.ms_between(due_at, v_now);
    return next;
  elsif r.read > v_max then
    job := 'running'; due_at := null; lag_ms := null; capped := true;
    item := format('no expired lease among the first %s running tasks; the call''s budget stopped it there', v_max);
    return next;
  end if;
  capped := false;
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
  -- retention: per queue, its oldest finished task that retention hasn't set aside, looking at 20
  -- at most, one task at a time: an entry for the queue, and two a task (its entry in
  -- tasks_finished and the probe for its deferral), within what the budget has left after the six
  -- heads above.
  v_best := null;
  v_left := v_left - 6;
  <<queues>>
  for q in select x.name, x.retention_ms from ripresa.queues as x order by x.name limit 1000 loop
    v_left := v_left - 1;
    if v_left <= 0 then
      v_stopped := true;
      exit;
    end if;
    v_queues := v_queues + 1;
    select t.id, t.finished_at as at into r from ripresa.tasks as t
    where t.state in ('succeeded', 'failed', 'cancelled') and t.queue = q.name
    order by t.queue, t.finished_at, t.id limit 1;
    for i in 1 .. 20 loop
      exit when r.id is null;
      v_left := v_left - 2;
      if not exists (select 1 from ripresa.tick_deferrals as d where d.job = 4 and d.task_id = r.id) then
        v_due := ripresa.add_ms_saturating(r.at, q.retention_ms);
        if v_due <= v_now and (v_best is null or v_due < v_best) then
          v_best := v_due;
          v_item := format('task %s of queue %s', r.id, q.name);
        end if;
        exit;
      end if;
      if v_left <= 0 then
        v_stopped := true;
        exit queues;
      end if;
      select t.id, t.finished_at as at into r from ripresa.tasks as t
      where t.state in ('succeeded', 'failed', 'cancelled') and t.queue = q.name
        and (t.finished_at, t.id) > (r.at, r.id)
      order by t.queue, t.finished_at, t.id limit 1;
    end loop;
  end loop;
  if v_best is not null then
    job := 'retention'; due_at := v_best; capped := v_stopped;
    item := v_item || case when v_stopped then format(' (in the first %s queues: the call''s budget stopped it there)', v_queues) else '' end;
    lag_ms := ripresa.ms_between(due_at, v_now);
    return next;
  elsif v_stopped then
    job := 'retention'; due_at := null; lag_ms := null; capped := true;
    item := format('nothing past retention in the first %s queues; the call''s budget stopped it there', v_queues);
    return next;
  end if;
end $$;

-- The role map (960_roles.sql) as it applies to the caller: each Ripresa role's functions by
-- signature, whether that function is installed, and whether the session's user holds the role
-- through configure_grants's mapping (member, with inherited privileges, of a mapped role).
-- `ripresa doctor` compares it with what the caller can execute. Every role that connects may call
-- it. PL/pgSQL, so it may refer to the role map defined after it. A name the mapping still holds
-- for a role dropped since (configure_grants forgets it when next run) is skipped: it can't be the
-- caller's, and asking pg_has_role about it would fail every caller's call.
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
           exists (select 1 from ripresa.role_grantees as g join pg_roles as r on r.rolname = g.grantee
                   where g.role = f.role and pg_has_role(session_user, r.oid, 'USAGE'))
    from ripresa.role_functions as f;
end $$;
