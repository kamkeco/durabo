-- Reads for the CLI and the web UI (E19), part 4: queues, workers, schedules and the versions ready
-- tasks need (930_reads_tasks.sql explains the bounds and the budget).

-- Workers by when they were last seen: the live ones (seen recently) are a short range of it,
-- however many registrations dead processes left behind (nothing deletes them yet). Heartbeats
-- update last_seen_at, so they are no longer HOT; a worker heartbeats every few seconds.
create index workers_seen on ripresa.workers (last_seen_at, id);

-- The history buckets still held (E17; neither retiring nor gone) by their start: the oldest is
-- list_queues' estimate of when a queue's oldest moved task finished (ripresa.cli_queue_item).
create index history_buckets_held on ripresa.history_buckets (lo) where state in ('open', 'closing', 'sealed');

-- A queue as a page shows it: its settings, flow control's included (E09: null for no limit; the
-- rate limits' interval and burst as put_queue returns them, their defaults resolved), its
-- task counts per state (p_counts, as ripresa.cli_counts counted them for the page) and when its
-- oldest finished task finished. That read repeats list_queues's planner settings, as
-- ripresa.cli_counts does, since a cached plan doesn't see who calls (CLI Astra review 6, S1).
create function ripresa.cli_queue_item(p_queue ripresa.queues, p_counts jsonb) returns jsonb
language sql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
  select jsonb_build_object(
    'queue', p_queue.name, 'paused', p_queue.paused, 'retention_ms', p_queue.retention_ms,
    'default_max_attempts', p_queue.default_max_attempts, 'default_max_losses', p_queue.default_max_losses,
    'default_lease_ms', p_queue.default_lease_ms,
    'default_retry', p_queue.default_retry,
    'flow', jsonb_build_object('max_running', p_queue.max_running, 'max_running_per_key', p_queue.max_running_per_key,
                               'keep_slots', p_queue.keep_slots, 'keep_slots_per_key', p_queue.keep_slots_per_key,
                               'max_outstanding', p_queue.max_outstanding,
                               'rate_limit', p_queue.rate_limit,
                               'rate_interval_ms', coalesce(p_queue.rate_interval_ms, case when p_queue.rate_limit is not null then 1000 end),
                               'rate_burst', coalesce(p_queue.rate_burst, p_queue.rate_limit),
                               'rate_limit_per_key', p_queue.rate_limit_per_key,
                               'rate_interval_ms_per_key', coalesce(p_queue.rate_interval_ms_per_key, case when p_queue.rate_limit_per_key is not null then 1000 end),
                               'rate_burst_per_key', coalesce(p_queue.rate_burst_per_key, p_queue.rate_limit_per_key)),
    'created_at', ripresa.iso(p_queue.created_at),
    'updated_at', ripresa.iso(p_queue.updated_at), 'counts', p_counts,
    -- The live final tasks' oldest, exact. Once they have moved (E17), no index finds a queue's
    -- oldest moved task (the finished tables have no queue index: B, "Partitions and reads"), so
    -- when the page's counts found a finished task of the queue (or stopped before finding out) it
    -- is estimated to the bucket: the oldest held bucket's start less the queue's retention, the
    -- earliest a task of the queue's retention whose expiry that bucket holds finished. One probe of
    -- history_buckets_held; NULL only for a queue without finished tasks (or with no bucket held).
    'oldest_finished_at', ripresa.iso(coalesce(
      (select t.finished_at from ripresa.tasks as t
       where t.state in ('succeeded', 'failed', 'cancelled') and t.queue = p_queue.name
       order by t.queue, t.finished_at, t.id limit 1),
      (select ripresa.add_ms(b.lo, -p_queue.retention_ms) from ripresa.history_buckets as b
       where b.state in ('open', 'closing', 'sealed')
         and ((p_counts -> 'finished' ->> 'count')::int > 0 or (p_counts -> 'finished' ->> 'capped')::boolean)
       order by b.lo limit 1))))
$$;

-- A page of queues by name (ripresa.cli_queue_item). p_limit is 1 to 100, p_cap 1 to 10,000, and
-- p_after the previous page's next: the last name it showed. No index leads the running set by
-- queue, so it is read once for the page, at most a ninth of the call's budget (running's share in
-- task_counts): a queue's running count is capped when the running set has more. The queues share
-- what's left in turn: each one's other counts may read what the queues before it left
-- (ripresa.cli_counts), and a queue the budget stopped short (a count capped below p_cap) is left
-- to the next page, whose budget starts afresh, unless it is the page's first. So with p_cap up to
-- 1,000 every count but running is exact or capped at p_cap. Returns {"queues": [...], "next":
-- name or null, "capped": boolean}: capped says the budget ended the page before p_limit queues,
-- and next says where to go on.
create function ripresa_v1.list_queues(p_after text default null, p_limit int default 50, p_cap int default 1000)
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
  q ripresa.queues;
  v_queues ripresa.queues[];
  v_names text[];
  v_items jsonb[] := '{}';
  v_n int := 0;
  v_left int := ripresa.cli_scan_rows();
  v_running jsonb;
  v_rmax int;
  v_run int;
  v_rcapped boolean;
  v_counts jsonb;
  v_read int;
  v_short boolean;
  v_more boolean := false;
  v_capped boolean := false;
begin
  perform ripresa.check_int('limit', p_limit, 1, 100);
  perform ripresa.check_int('cap', p_cap, 1, 10000);
  -- One queue more than the page shows tells there are more.
  if p_after is null then
    v_queues := array(select x from ripresa.queues as x order by x.name limit p_limit + 1);
  else
    perform ripresa.check_name('after', p_after);
    v_queues := array(select x from ripresa.queues as x where x.name > p_after order by x.name limit p_limit + 1);
  end if;
  v_left := v_left - cardinality(v_queues);
  v_names := array(select x.name from unnest(v_queues[1:p_limit]) as x);
  v_rmax := v_left / 9;
  select coalesce(jsonb_object_agg(x.queue, x.n) filter (where x.queue = any (v_names)), '{}'),
         coalesce(sum(x.n), 0)::int
    into v_running, v_read
    from (select t.queue, count(*) as n
          from (select r.queue from ripresa.tasks as r where r.state = 'running' limit v_rmax + 1) as t
          group by t.queue) as x;
  v_rcapped := v_read > v_rmax;
  v_left := v_left - v_read;
  foreach q in array v_queues loop
    if v_n = p_limit then
      v_more := true;
      exit;
    end if;
    if v_n > 0 and v_left <= 1 then
      v_more := true;
      v_capped := true;
      exit;
    end if;
    -- Its oldest finished task's entries (a live one's, else the oldest held bucket's), then its
    -- counts.
    v_left := v_left - 2;
    select jsonb_object_agg(x.state, jsonb_build_object('count', x.count, 'capped', x.capped)),
           sum(x.read)::int, bool_or(x.capped and x.count < p_cap)
      into v_counts, v_read, v_short
      from ripresa.cli_counts(q.name, p_cap, v_left, false) as x;
    if v_short and v_n > 0 then
      v_more := true;
      v_capped := true;
      exit;
    end if;
    v_left := v_left - v_read;
    v_run := coalesce((v_running ->> q.name)::int, 0);
    v_counts := v_counts || jsonb_build_object('running',
      jsonb_build_object('count', least(v_run, p_cap), 'capped', v_run > p_cap or v_rcapped));
    v_items := v_items || ripresa.cli_queue_item(q, v_counts);
    v_n := v_n + 1;
  end loop;
  return jsonb_build_object('queues', to_jsonb(v_items),
    'next', case when v_more then v_items[v_n] ->> 'queue' end, 'capped', v_capped);
end $$;

-- One queue's settings, the columns put_queue returns (the rate limits' defaults resolved as it
-- resolves them); no row for a queue that doesn't exist
-- (nothing deletes queues). put_queue creates the queue it's given, so the CLI's queue commands
-- (pause, resume, set) refuse an unknown name with this read first. One lookup of the queue's key.
create function ripresa_v1.queue(p_name text)
returns table (
  name text, paused boolean, retention_ms bigint, default_max_attempts int,
  default_retry jsonb, default_lease_ms int, created_at timestamptz, updated_at timestamptz,
  max_running int, max_running_per_key int, keep_slots boolean, keep_slots_per_key boolean,
  max_outstanding bigint, default_max_losses int, rate_limit int, rate_interval_ms int, rate_burst int,
  rate_limit_per_key int, rate_interval_ms_per_key int, rate_burst_per_key int,
  max_task_messages int, max_task_children int, max_log_entries int)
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
begin
  perform ripresa.check_name('name', p_name);
  return query
    select q.name, q.paused, q.retention_ms, q.default_max_attempts, q.default_retry,
           q.default_lease_ms, q.created_at, q.updated_at, q.max_running, q.max_running_per_key,
           q.keep_slots, q.keep_slots_per_key, q.max_outstanding, q.default_max_losses,
           q.rate_limit, coalesce(q.rate_interval_ms, case when q.rate_limit is not null then 1000 end),
         coalesce(q.rate_burst, q.rate_limit), q.rate_limit_per_key,
         coalesce(q.rate_interval_ms_per_key, case when q.rate_limit_per_key is not null then 1000 end),
         coalesce(q.rate_burst_per_key, q.rate_limit_per_key), q.max_task_messages, q.max_task_children,
         q.max_log_entries
    from ripresa.queues as q where q.name = p_name;
end $$;

-- A page of workers. By default the live ones, seen within p_live_ms (1,000 to 3,600,000; workers
-- heartbeat every 5 s), most recently seen first (key [last_seen_at, id]). That key moves with each
-- heartbeat, so a worker not yet shown that heartbeats between two pages moves ahead of the cursor
-- and the walk misses it (CLI review 2, N2): the complete live list is one page, p_limit up to
-- 1,000. With p_all, every registration by id (key [id]), the one column of a registration that
-- never changes (heartbeats move last_seen_at, a re-registration registered_at), so its pages miss
-- and repeat no registration. Each has what register_worker and heartbeat_worker recorded, live,
-- seen_ms_ago and running: its running tasks among the running set's entries the budget has left
-- after the page (running_capped says the running set has more, so each running is a lower bound).
-- p_limit is 1 to 1,000; p_after is the previous page's next. Returns {"workers": [...], "next":
-- cursor or null, "running_capped": boolean}.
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
set plan_cache_mode = force_generic_plan
as $$
declare
  v_now timestamptz := ripresa.now();
  v_since timestamptz;
  v_running jsonb;
  v_read int;
  v_left int := ripresa.cli_scan_rows();
  v_key jsonb;
  k_at timestamptz;
  k_id uuid;
  w ripresa.workers;
  v_page ripresa.workers[] := '{}';
  v_ids uuid[] := '{}';
  v_items jsonb[] := '{}';
  v_n int := 0;
  -- JSON null, a last page's next, is no cursor.
  v_after jsonb := nullif(p_after, 'null'::jsonb);
begin
  perform ripresa.check_int('live_ms', p_live_ms, 1000, 3600000);
  perform ripresa.check_int('limit', p_limit, 1, 1000);
  if p_all is null then
    perform ripresa.invalid('all', 'must not be null');
  end if;
  v_since := case when p_all then '-infinity'::timestamptz else v_now - p_live_ms * interval '1 millisecond' end;
  if v_after is not null and p_all then
    v_key := ripresa.cli_after(v_after, jsonb_build_object('all', p_all), 1);
    k_id := ripresa.json_uuid('after', v_key -> 0);
  elsif v_after is not null then
    v_key := ripresa.cli_after(v_after, jsonb_build_object('all', p_all), 2);
    k_at := ripresa.json_timestamp('after', v_key -> 0);
    k_id := ripresa.json_uuid('after', v_key -> 1);
  end if;
  -- One worker more than the page shows tells there are more.
  if p_all and v_after is null then
    v_page := array(select x from ripresa.workers as x order by x.id limit p_limit + 1);
  elsif p_all then
    v_page := array(select x from ripresa.workers as x where x.id > k_id order by x.id limit p_limit + 1);
  elsif v_after is null then
    v_page := array(select x from ripresa.workers as x where x.last_seen_at >= v_since
                    order by x.last_seen_at desc, x.id desc limit p_limit + 1);
  else
    v_page := array(select x from ripresa.workers as x where x.last_seen_at >= v_since
                      and (x.last_seen_at, x.id) < (k_at, k_id)
                    order by x.last_seen_at desc, x.id desc limit p_limit + 1);
  end if;
  v_n := cardinality(v_page);
  v_page := v_page[1:p_limit];
  v_ids := array(select x.id from unnest(v_page) as x);
  v_left := greatest(v_left - v_n, 0);
  -- Running tasks per worker of the page, from the running set (which worker concurrency bounds),
  -- reading at most what the budget has left: one entry more tells there are more.
  select coalesce(jsonb_object_agg(x.worker_id, x.n) filter (where x.worker_id = any (v_ids)), '{}'),
         coalesce(sum(x.n), 0)::int
    into v_running, v_read
    from (select t.worker_id, count(*) as n
          from (select r.worker_id from ripresa.tasks as r where r.state = 'running' limit v_left + 1) as t
          group by t.worker_id) as x;
  foreach w in array v_page loop
    v_items := v_items || ripresa.cli_worker_item(w, v_now, p_live_ms, v_running);
  end loop;
  return jsonb_build_object('workers', to_jsonb(v_items), 'next', case
      when v_n > p_limit and p_all then jsonb_build_object('all', true, 'key', jsonb_build_array(v_page[p_limit].id))
      when v_n > p_limit then jsonb_build_object('all', false,
        'key', jsonb_build_array(ripresa.iso(v_page[p_limit].last_seen_at), v_page[p_limit].id)) end,
    'running_capped', v_read > v_left);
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

-- A page of schedules by name. Like the task lists, it carries no values (CLI review 2, N1): each
-- schedule as ripresa_v1.schedule shows it, but its spec without the payload and the headers
-- (payload_bytes instead), so its timing, policies and other options, and of its error only the
-- type (error_type). The whole spec and error are ripresa_v1.schedule's, for one schedule. p_limit
-- is 1 to 1,000; p_after is the previous page's next: the last name it showed. Returns
-- {"schedules": [...], "next": name or null}.
create function ripresa_v1.list_schedules(p_after text default null, p_limit int default 50)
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
  v_items jsonb[];
begin
  perform ripresa.check_int('limit', p_limit, 1, 1000);
  if p_after is not null then
    perform ripresa.check_name('after', p_after);
  end if;
  v_items := array(
    select jsonb_build_object(
      'name', s.name, 'owner', s.owner, 'state', s.state,
      'spec', (s.spec - 'payload') || jsonb_build_object('options', (s.spec -> 'options') - 'headers'),
      'payload_bytes', octet_length(s.payload::text),
      'next_fire_at', ripresa.iso(s.next_fire_at), 'pending_fire_at', ripresa.iso(s.pending_fire_at),
      'last_fire_at', ripresa.iso(s.last_fire_at), 'last_task_id', s.last_task_id, 'fired', s.fired,
      'overlapped', s.overlapped, 'dropped', s.dropped, 'missed_through', ripresa.iso(s.missed_through),
      'handled_through', ripresa.iso(s.handled_through), 'error_type', s.error ->> 'type',
      'created_at', ripresa.iso(s.created_at), 'updated_at', ripresa.iso(s.updated_at))
    from ripresa.schedules as s
    where s.name > coalesce(p_after, '')
    order by s.name limit p_limit + 1);
  return jsonb_build_object('schedules', to_jsonb(v_items[1:p_limit]),
    'next', case when cardinality(v_items) > p_limit then v_items[p_limit] ->> 'name' end);
end $$;

-- The versions ready tasks need, a page of routing keys (queue, task, version) of the ready
-- structure, found by skipping along tasks_ready one key at a time: at most p_limit (1 to 1,000).
-- ready counts the key's tasks (at most 1,000: capped when more), oldest_run_at is its head's run_at
-- (when it was last due: a task a limit admitted keeps the run_at it was held with), and workers counts the live workers (seen within p_live_ms, not draining) whose
-- registration names the queue and the task at that version: none means nothing will claim them.
-- The live workers are read once, at most half the call's budget of them (workers_capped says
-- there are more, so workers is a lower bound); the keys share what's left, and a key whose count
-- the budget stopped short is left to the next page, which ends this one early (capped). p_after
-- is the previous page's next. Returns {"versions": [{"queue", "task", "version", "ready",
-- "capped", "oldest_run_at", "workers"}], "next": cursor or null, "capped": boolean,
-- "workers_capped": boolean}.
create function ripresa_v1.ready_versions(p_live_ms int default 30000, p_limit int default 100,
  p_after jsonb default null)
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
  v_since timestamptz;
  v_after jsonb := nullif(p_after, 'null'::jsonb);
  v_key jsonb;
  k record;
  v_has boolean;
  v_left int := ripresa.cli_scan_rows();
  v_workers ripresa.workers[];
  v_wmax int;
  v_limit int;
  v_count int;
  v_served int;
  v_items jsonb[] := '{}';
  v_more boolean := false;
  v_capped boolean := false;
begin
  perform ripresa.check_int('live_ms', p_live_ms, 1000, 3600000);
  perform ripresa.check_int('limit', p_limit, 1, 1000);
  v_since := ripresa.now() - p_live_ms * interval '1 millisecond';
  if v_after is null then
    select t.queue, t.task, t.handler_version, t.run_at into k from ripresa.tasks as t
    where t.state = 'ready' order by t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id limit 1;
  else
    v_key := ripresa.cli_after(v_after, '{}'::jsonb, 3);
    select t.queue, t.task, t.handler_version, t.run_at into k from ripresa.tasks as t
    where t.state = 'ready'
      and (t.queue, t.task, t.handler_version) > (ripresa.json_name('after', v_key -> 0),
           ripresa.json_name('after', v_key -> 1), ripresa.json_int('after', v_key -> 2, 1, 2147483647))
    order by t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id limit 1;
  end if;
  v_has := found;
  v_left := v_left - 1;
  if v_has then
    -- The live workers, once for the page.
    v_wmax := v_left / 2;
    v_workers := array(select w from ripresa.workers as w where w.last_seen_at >= v_since
                       order by w.last_seen_at desc, w.id desc limit v_wmax + 1);
    v_left := v_left - cardinality(v_workers);
  end if;
  while v_has loop
    if cardinality(v_items) = p_limit then
      v_more := true;
      exit;
    end if;
    v_limit := least(1000, greatest(v_left, 0)) + 1;
    select count(*) into v_count from (
      select 1 from ripresa.tasks as t
      where t.state = 'ready' and t.queue = k.queue and t.task = k.task
        and t.handler_version = k.handler_version limit v_limit) as x;
    if v_count >= v_limit and v_limit <= 1000 and cardinality(v_items) > 0 then
      v_more := true;
      v_capped := true;
      exit;
    end if;
    v_left := v_left - v_count;
    select count(*) into v_served from unnest(v_workers) as w
    where w.last_seen_at >= v_since and not w.draining and k.queue = any (w.queues)
      and exists (select 1 from jsonb_array_elements(w.capabilities) as c (cap)
                  where c.cap ->> 'task' = k.task and c.cap ->> 'version' = k.handler_version::text);
    v_items := v_items || jsonb_build_object('queue', k.queue, 'task', k.task, 'version', k.handler_version,
      'ready', least(v_count, v_limit - 1), 'capped', v_count >= v_limit, 'oldest_run_at', ripresa.iso(k.run_at),
      'workers', v_served);
    -- The next key: the first entry past this one's.
    select t.queue, t.task, t.handler_version, t.run_at into k from ripresa.tasks as t
    where t.state = 'ready' and (t.queue, t.task, t.handler_version) > (k.queue, k.task, k.handler_version)
    order by t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id limit 1;
    v_has := found;
    v_left := v_left - 1;
    if v_has and v_left <= 0 then
      v_more := true;
      v_capped := true;
      exit;
    end if;
  end loop;
  return jsonb_build_object('versions', to_jsonb(v_items),
    'next', case when v_more then jsonb_build_object('key', jsonb_build_array(
      v_items[cardinality(v_items)] -> 'queue', v_items[cardinality(v_items)] -> 'task',
      v_items[cardinality(v_items)] -> 'version')) end,
    'capped', v_capped, 'workers_capped', coalesce(cardinality(v_workers) > v_wmax, false));
end $$;
