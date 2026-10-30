-- Reads for the CLI and the web UI (E19), part 4: queues, workers, schedules and the versions ready
-- tasks need (930_reads_tasks.sql explains the bounds).

-- Workers by when they were last seen: the live ones (seen recently) are a short range of it,
-- however many registrations dead processes left behind (nothing deletes them yet). Heartbeats
-- update last_seen_at, so they are no longer HOT; a worker heartbeats every few seconds.
create index workers_seen on ripresa.workers (last_seen_at, id);

-- A queue as a page shows it: its settings, its task counts per state (at most p_cap of each, as
-- ripresa_v1.task_counts counts them) and when its oldest finished task finished.
create function ripresa.cli_queue_item(p_queue ripresa.queues, p_cap int) returns jsonb
language sql stable
as $$
  select jsonb_build_object(
    'queue', p_queue.name, 'paused', p_queue.paused, 'retention_ms', p_queue.retention_ms,
    'default_max_attempts', p_queue.default_max_attempts, 'default_lease_ms', p_queue.default_lease_ms,
    'default_retry', p_queue.default_retry, 'created_at', ripresa.iso(p_queue.created_at),
    'updated_at', ripresa.iso(p_queue.updated_at),
    'counts', (select jsonb_object_agg(c.state, jsonb_build_object('count', c.count, 'capped', c.capped))
               from ripresa_v1.task_counts(p_queue.name, p_cap) as c),
    'oldest_finished_at', (select ripresa.iso(t.finished_at) from ripresa.tasks as t
                           where t.state in ('succeeded', 'failed', 'cancelled') and t.queue = p_queue.name
                           order by t.queue, t.finished_at, t.id limit 1))
$$;

-- A page of queues by name (ripresa.cli_queue_item). p_limit is 1 to 100, p_cap 1 to 10,000, and
-- p_after the previous page's next: the last name it showed. Returns {"queues": [...], "next":
-- name or null}.
create function ripresa_v1.list_queues(p_after text default null, p_limit int default 50, p_cap int default 1000)
returns jsonb
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
as $$
declare
  q ripresa.queues;
  v_items jsonb[] := '{}';
  v_n int := 0;
begin
  perform ripresa.check_int('limit', p_limit, 1, 100);
  perform ripresa.check_int('cap', p_cap, 1, 10000);
  if p_after is null then
    for q in select * from ripresa.queues as x order by x.name limit p_limit + 1 loop
      v_n := v_n + 1;
      exit when v_n > p_limit;
      v_items := v_items || ripresa.cli_queue_item(q, p_cap);
    end loop;
  else
    perform ripresa.check_name('after', p_after);
    for q in select * from ripresa.queues as x where x.name > p_after order by x.name limit p_limit + 1 loop
      v_n := v_n + 1;
      exit when v_n > p_limit;
      v_items := v_items || ripresa.cli_queue_item(q, p_cap);
    end loop;
  end if;
  return jsonb_build_object('queues', to_jsonb(v_items),
    'next', case when v_n > p_limit then v_items[p_limit] ->> 'queue' end);
end $$;

-- A page of workers, most recently seen first: by default the live ones, seen within p_live_ms
-- (1,000 to 3,600,000; workers heartbeat every 5 s), with p_all every registration. Each has what
-- register_worker and heartbeat_worker recorded, live, seen_ms_ago and running (its running tasks,
-- from the running set). p_limit is 1 to 1,000; p_after is the previous page's next. Returns
-- {"workers": [...], "next": cursor or null}.
create function ripresa_v1.list_workers(p_all boolean default false, p_live_ms int default 30000,
  p_after jsonb default null, p_limit int default 50)
returns jsonb
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
as $$
declare
  v_now timestamptz := ripresa.now();
  v_since timestamptz;
  v_running jsonb;
  v_key jsonb;
  k_at timestamptz;
  k_id uuid;
  w ripresa.workers;
  v_items jsonb[] := '{}';
  v_n int := 0;
  v_last ripresa.workers;
  -- JSON null, a last page's next, is no cursor.
  v_after jsonb := nullif(p_after, 'null'::jsonb);
begin
  perform ripresa.check_int('live_ms', p_live_ms, 1000, 3600000);
  perform ripresa.check_int('limit', p_limit, 1, 1000);
  if p_all is null then
    perform ripresa.invalid('all', 'must not be null');
  end if;
  v_since := case when p_all then '-infinity'::timestamptz else v_now - p_live_ms * interval '1 millisecond' end;
  if v_after is not null then
    v_key := ripresa.cli_after(v_after, jsonb_build_object('all', p_all), 2);
    k_at := ripresa.json_timestamp('after', v_key -> 0);
    k_id := ripresa.json_uuid('after', v_key -> 1);
  end if;
  -- Running tasks per worker, from the running set: once for the page.
  select coalesce(jsonb_object_agg(x.worker_id, x.n), '{}') into v_running from (
    select t.worker_id, count(*) as n from ripresa.tasks as t where t.state = 'running' group by t.worker_id) as x;
  if v_after is null then
    for w in select * from ripresa.workers as x where x.last_seen_at >= v_since
             order by x.last_seen_at desc, x.id desc limit p_limit + 1 loop
      v_n := v_n + 1;
      exit when v_n > p_limit;
      v_items := v_items || ripresa.cli_worker_item(w, v_now, p_live_ms, v_running);
      v_last := w;
    end loop;
  else
    for w in select * from ripresa.workers as x where x.last_seen_at >= v_since
               and (x.last_seen_at, x.id) < (k_at, k_id)
             order by x.last_seen_at desc, x.id desc limit p_limit + 1 loop
      v_n := v_n + 1;
      exit when v_n > p_limit;
      v_items := v_items || ripresa.cli_worker_item(w, v_now, p_live_ms, v_running);
      v_last := w;
    end loop;
  end if;
  return jsonb_build_object('workers', to_jsonb(v_items), 'next', case when v_n > p_limit then
    jsonb_build_object('all', p_all, 'key', jsonb_build_array(ripresa.iso(v_last.last_seen_at), v_last.id)) end);
end $$;

create function ripresa.cli_worker_item(p_worker ripresa.workers, p_now timestamptz, p_live_ms int, p_running jsonb)
returns jsonb
language sql stable
as $$
  select jsonb_build_object(
    'worker_id', p_worker.id, 'queues', to_jsonb(p_worker.queues), 'capabilities', p_worker.capabilities,
    'sdk', p_worker.sdk, 'host', p_worker.host, 'pid', p_worker.pid, 'draining', p_worker.draining,
    'registered_at', ripresa.iso(p_worker.registered_at), 'last_seen_at', ripresa.iso(p_worker.last_seen_at),
    'seen_ms_ago', greatest(0, ripresa.ms_between(p_worker.last_seen_at, p_now)),
    'live', p_worker.last_seen_at >= p_now - p_live_ms * interval '1 millisecond',
    'running', coalesce((p_running ->> p_worker.id::text)::int, 0))
$$;

-- A page of schedules by name, as ripresa_v1.schedule shows each. p_limit is 1 to 1,000; p_after
-- is the previous page's next: the last name it showed. Returns {"schedules": [...], "next": name
-- or null}.
create function ripresa_v1.list_schedules(p_after text default null, p_limit int default 50)
returns jsonb
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
as $$
declare
  v_items jsonb[];
begin
  perform ripresa.check_int('limit', p_limit, 1, 1000);
  if p_after is not null then
    perform ripresa.check_name('after', p_after);
  end if;
  v_items := array(
    select jsonb_build_object(
      'name', s.name, 'owner', s.owner, 'state', s.state, 'spec', s.spec,
      'next_fire_at', ripresa.iso(s.next_fire_at), 'pending_fire_at', ripresa.iso(s.pending_fire_at),
      'last_fire_at', ripresa.iso(s.last_fire_at), 'last_task_id', s.last_task_id, 'fired', s.fired,
      'overlapped', s.overlapped, 'dropped', s.dropped, 'missed_through', ripresa.iso(s.missed_through),
      'handled_through', ripresa.iso(s.handled_through), 'error', s.error,
      'created_at', ripresa.iso(s.created_at), 'updated_at', ripresa.iso(s.updated_at))
    from ripresa.schedules as s
    where s.name > coalesce(p_after, '')
    order by s.name limit p_limit + 1);
  return jsonb_build_object('schedules', to_jsonb(v_items[1:p_limit]),
    'next', case when cardinality(v_items) > p_limit then v_items[p_limit] ->> 'name' end);
end $$;

-- The versions ready tasks need, one row per routing key (queue, task, version) of the ready
-- structure, found by skipping along tasks_ready one key at a time: at most p_limit (1 to 1,000)
-- keys. ready counts the key's tasks (at most 1,000: capped when more), oldest_run_at is when its
-- head became ready, and workers counts the live workers (seen within p_live_ms) whose
-- registration names the queue and the task at that version: none means nothing will claim them.
create function ripresa_v1.ready_versions(p_live_ms int default 30000, p_limit int default 100)
returns table (queue text, task text, version int, ready int, capped boolean, oldest_run_at timestamptz, workers int)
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
  v_since timestamptz;
  v_key record;
  v_n int := 0;
  v_count int;
begin
  perform ripresa.check_int('live_ms', p_live_ms, 1000, 3600000);
  perform ripresa.check_int('limit', p_limit, 1, 1000);
  v_since := ripresa.now() - p_live_ms * interval '1 millisecond';
  select t.queue, t.task, t.handler_version, t.run_at into v_key from ripresa.tasks as t
  where t.state = 'ready' order by t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id limit 1;
  while found and v_n < p_limit loop
    v_n := v_n + 1;
    select count(*) into v_count from (
      select 1 from ripresa.tasks as t
      where t.state = 'ready' and t.queue = v_key.queue and t.task = v_key.task
        and t.handler_version = v_key.handler_version limit 1001) as x;
    queue := v_key.queue;
    task := v_key.task;
    version := v_key.handler_version;
    ready := least(v_count, 1000);
    capped := v_count > 1000;
    oldest_run_at := v_key.run_at;
    select count(*) into workers from ripresa.workers as w
    where w.last_seen_at >= v_since and not w.draining and v_key.queue = any (w.queues)
      and exists (select 1 from jsonb_array_elements(w.capabilities) as c (cap)
                  where c.cap ->> 'task' = v_key.task and c.cap ->> 'version' = v_key.handler_version::text);
    return next;
    select t.queue, t.task, t.handler_version, t.run_at into v_key from ripresa.tasks as t
    where t.state = 'ready' and (t.queue, t.task, t.handler_version) > (v_key.queue, v_key.task, v_key.handler_version)
    order by t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id limit 1;
  end loop;
end $$;
