-- Reads for the CLI and the web UI (E19), part 5: what `ripresa doctor` asks the engine.

-- What tick's jobs (contract section 8) have waiting for them on the database clock: for each job
-- with something due, the earliest item that fell due and isn't done, how long ago (lag_ms) and
-- which. Workers call tick about once a second, so a lag of more than a few seconds means nothing
-- calls it, or not often enough. Most probes read an index head. Two read more: running reads the
-- running set (by id, two entries a task with its lease) up to p_running_tasks tasks (1 to 2,500;
-- by default half the call's budget, 2,500; E18's scrape asks for 100, so its whole call is bounded
-- whatever the running set, E05), and a probe
-- the budget stopped says capped: its row is what it found in what it read, or, when that was
-- nothing, a row with no due_at or lag_ms that says how far it got; retention reads finished tasks
-- in the order of their expire_at (E17), past the tasks it set aside (tick_deferrals, job 4), 20 at
-- most, two entries each, well within what the budget has left: when all 20 are set aside, it says
-- so in a capped row, since a task behind them may be overdue.
create function ripresa_v1.maintenance_lag(p_running_tasks int default null)
returns table (job text, due_at timestamptz, lag_ms bigint, item text, capped boolean)
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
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
  -- whole of leases. A caller may ask for fewer tasks (the scrape: 100).
  if p_running_tasks is not null then
    perform ripresa.check_int('running_tasks', p_running_tasks, 1, v_left / 4);
  end if;
  v_max := coalesce(p_running_tasks, v_left / 4);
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
  -- A final parent that has moved is in E06's side table (E17, 070_history.sql), by its index.
  select p.finished_at as at, p.task_id as id into r from ripresa.final_parents as p
  order by p.finished_at, p.task_id limit 1;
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
  -- E17: a finished task leaves with its bucket's partitions or, row_delete, by the row-delete
  -- cursor (430_tick_retention.sql): the due list (ripresa.retention_due) from the cursor, by its
  -- key, each task the cursor set aside in its deferrals passed over. A head past the settled fence
  -- waits for the fence (B, "The horizon"): its item says what holds it (retention_fence_text, 430).
  for r in select d.task_id as id, null::text as queue, d.expire_at as at, c.settled_fence as settled
           from ripresa.retention_cursor as c
           cross join lateral (
             select d.task_id, d.expire_at from ripresa.retention_due as d
             where (d.expire_at, d.task_id) > (coalesce(c.cursor_expire_at, '-infinity'),
                                               coalesce(c.cursor_id, '00000000-0000-0000-0000-000000000000'))
               and d.expire_at < ripresa.max_ts()
             order by d.expire_at, d.task_id limit 20) as d loop
    v_read := v_read + 1;
    continue when exists (select 1 from ripresa.retention_deferred as d where d.task_id = r.id);
    v_head := true;
    if r.at <= v_now then
      v_best := r.at;
      v_item := format('task %s of queue %s', r.id,
        coalesce(r.queue, (select f.queue from ripresa.cli_finished_rows as f where f.id = r.id limit 1)))
        || case when r.at > coalesce(r.settled, '-infinity') then ripresa.retention_fence_text(v_now) else '' end;
    end if;
    exit;
  end loop;
  if v_best is not null then
    job := 'retention'; due_at := v_best; item := v_item; capped := false;
    lag_ms := ripresa.ms_between(due_at, v_now);
    return next;
  elsif not v_head and v_read = 20 then
    job := 'retention'; due_at := null; lag_ms := null; capped := true;
    item := 'the first 20 finished tasks in expiry order are all set aside by retention (retention_deferred, until they can go); the probe reads no further, so whether a task behind them is overdue is unknown';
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

-- The schema version and the migrations the engine registered (E17, 970-974), for `ripresa doctor`
-- to compare with the bundle the CLI carries: a migration that bundle doesn't know is a newer
-- release's (CLI slice 5, item 8). Returns {"schema_version": the highest migration applied, as
-- ripresa.schema_version() says, "migrations": [{"version", "name", "checksum", "steps",
-- "recorded_by", "registered_at", "applied_at"}], "next": the last version shown when more follow,
-- else null}: the migrations after version p_after (0 for the first page), p_limit (1 to 1,000) a
-- page, in version order through the primary key. PL/pgSQL: the tables it reads come after it.
create function ripresa_v1.schema_migrations(p_after int default 0, p_limit int default 100)
returns jsonb
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
declare
  -- Not ripresa.migrations[]: that type doesn't exist yet when this is created.
  v_items jsonb[];
begin
  perform ripresa.check_int('after', p_after, 0, 2147483647);
  perform ripresa.check_int('limit', p_limit, 1, 1000);
  v_items := array(select jsonb_build_object('version', m.version, 'name', m.name, 'checksum', m.checksum,
                     'steps', m.steps, 'recorded_by', m.recorded_by, 'registered_at', ripresa.iso(m.registered_at),
                     'applied_at', ripresa.iso(m.applied_at))
                   from ripresa.migrations as m where m.version > p_after order by m.version limit p_limit + 1);
  return jsonb_build_object('schema_version', ripresa.schema_version(), 'migrations', to_jsonb(v_items[1:p_limit]),
    'next', case when cardinality(v_items) > p_limit then (v_items[p_limit] ->> 'version')::int end);
end $$;

-- Worker health for `ripresa doctor` (CLI slice 5, item 9), on the database clock, through
-- workers_seen alone. Workers heartbeat every 5 s: the live ones were seen within p_live_ms (1,000
-- to 3,600,000), and of those the draining ones finish their tasks and claim no more; the silent
-- ones are registered but weren't seen within p_live_ms, though within p_stale_ms (p_live_ms to
-- 7 days), most recently seen first; the stale ones weren't seen for p_stale_ms, registrations
-- that processes since gone left behind, oldest first, each with deleted_at: when retention
-- deletes it, at its first call after retention_worker_ms() (a week) from last_seen_at
-- (430_tick_retention.sql; a live worker's next heartbeat registers it again). Each range is read to 1,001 entries at most, so
-- each count stops at 1,000 (capped), and each list holds p_limit (1 to 100) workers, as
-- list_workers shows them but without running. Returns {"live": {"count", "capped"}, "draining",
-- "silent", "stale": {"count", "capped", "workers"}}; draining counts among the live entries read,
-- to 1,000 too, and is capped with them: a capped count of 0 is none among them, unknown beyond.
create function ripresa_v1.worker_health(p_live_ms int default 30000, p_stale_ms int default 3600000, p_limit int default 20)
returns jsonb
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
declare
  v_now timestamptz := ripresa.now();
  v_live timestamptz;
  v_stale timestamptz;
  v_cap constant int := 1000;
  v_ws ripresa.workers[];
  v_live_n int;
  v_draining jsonb;
  v_silent jsonb;
begin
  perform ripresa.check_int('live_ms', p_live_ms, 1000, 3600000);
  perform ripresa.check_int('stale_ms', p_stale_ms, p_live_ms, 604800000);
  perform ripresa.check_int('limit', p_limit, 1, 100);
  v_live := v_now - p_live_ms * interval '1 millisecond';
  v_stale := v_now - p_stale_ms * interval '1 millisecond';
  v_ws := array(select x from ripresa.workers as x where x.last_seen_at >= v_live
                order by x.last_seen_at desc, x.id desc limit v_cap + 1);
  v_live_n := cardinality(v_ws);
  v_draining := jsonb_build_object('count', least((select count(*) from unnest(v_ws) as w where w.draining), v_cap), 'capped', v_live_n > v_cap,
    'workers', to_jsonb(array(select ripresa.cli_worker_item(w, v_now, p_live_ms, '{}') - 'running'
                              from unnest(v_ws) as w where w.draining limit p_limit)));
  v_ws := array(select x from ripresa.workers as x where x.last_seen_at < v_live and x.last_seen_at >= v_stale
                order by x.last_seen_at desc, x.id desc limit v_cap + 1);
  v_silent := jsonb_build_object('count', least(cardinality(v_ws), v_cap), 'capped', cardinality(v_ws) > v_cap,
    'workers', to_jsonb(array(select ripresa.cli_worker_item(w, v_now, p_live_ms, '{}') - 'running'
                              from unnest(v_ws[1:p_limit]) as w)));
  v_ws := array(select x from ripresa.workers as x where x.last_seen_at < v_stale
                order by x.last_seen_at, x.id limit v_cap + 1);
  return jsonb_build_object(
    'live', jsonb_build_object('count', least(v_live_n, v_cap), 'capped', v_live_n > v_cap),
    'draining', v_draining,
    'silent', v_silent,
    'stale', jsonb_build_object('count', least(cardinality(v_ws), v_cap), 'capped', cardinality(v_ws) > v_cap,
      'workers', to_jsonb(array(select (ripresa.cli_worker_item(w, v_now, p_live_ms, '{}') - 'running')
                                  || jsonb_build_object('deleted_at', ripresa.iso(ripresa.add_ms_saturating(w.last_seen_at, ripresa.retention_worker_ms())))
                                from unnest(v_ws[1:p_limit]) as w))));
end $$;
