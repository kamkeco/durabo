-- Reads for the CLI and the web UI (E19), part 5: what `ripresa doctor` asks the engine.

-- What tick's jobs (contract section 8) have waiting for them on the database clock: for each job
-- with something due, the earliest item that fell due and isn't done, how long ago (lag_ms) and
-- which. Workers call tick about once a second, so a lag of more than a few seconds means nothing
-- calls it, or not often enough. Most probes read an index head. Two read more: running reads the
-- running set (by id, two entries a task with its lease) up to half the call's budget, and a probe
-- the budget stopped says capped: its row is what it found in what it read, or, when that was
-- nothing, a row with no due_at or lag_ms that says how far it got; retention reads finished tasks
-- in the order of their expire_at (E17), past the tasks it set aside (tick_deferrals, job 4), 20 at
-- most, two entries each, well within what the budget has left: when all 20 are set aside, it says
-- so in a capped row, since a task behind them may be overdue.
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
  r record;
  v_best timestamptz;
  v_item text;
  v_read int;
  v_head boolean;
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
  -- retention: the finished task whose expire_at passed first, of those retention hasn't set aside
  -- (an expire_at at the profile's last instant never passes), looking at 20 at most: two entries a
  -- task, its entry in tasks_expire and the probe for its deferral. When all 20 are set aside, the
  -- head is unknown: a capped row with no due_at or lag_ms says so, rather than no row.
  v_best := null;
  v_read := 0;
  v_head := false;
  for r in select t.id, t.queue, t.expire_at as at from ripresa.tasks as t
           where t.state in ('succeeded', 'failed', 'cancelled') and t.expire_at < ripresa.max_ts()
           order by t.expire_at, t.id limit 20 loop
    v_read := v_read + 1;
    continue when exists (select 1 from ripresa.tick_deferrals as d where d.job = 4 and d.task_id = r.id);
    v_head := true;
    if r.at <= v_now then
      v_best := r.at;
      v_item := format('task %s of queue %s', r.id, r.queue);
    end if;
    exit;
  end loop;
  if v_best is not null then
    job := 'retention'; due_at := v_best; item := v_item; capped := false;
    lag_ms := ripresa.ms_between(due_at, v_now);
    return next;
  elsif not v_head and v_read = 20 then
    job := 'retention'; due_at := null; lag_ms := null; capped := true;
    item := 'the first 20 finished tasks in expiry order are all set aside by retention (tick_deferrals, until they can go); the probe reads no further, so whether a task behind them is overdue is unknown';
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
