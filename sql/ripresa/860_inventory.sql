-- The version inventory (E11; contract sections "Changing workflow code (E11)", "Versions and
-- drains", and "Operator reads (E19)"; design docs/design/versioning.md, section 2.5). An operator
-- read: observers and administrators call it (960_roles.sql), it writes nothing, so it runs on a hot
-- standby too, and it keeps to the reads' rules: plans that keep to indexes, one budget of
-- cli_scan_rows() (10,000) index entries a call, every count capped, and a capped source never
-- reported as exact. It reads tasks_versions (855_drains.sql), tasks_ready and the running set, and
-- adds no index. Once E18's per-key gauges exist, E18's build round 7 moves it onto them.

-- Each routing key's (queue, task, version) live tasks, by state, a page of keys at a time, in key
-- order (contract, "Changing workflow code (E11)": version_inventory's row has the field rules).
--
-- The page's keys are the union of two skip scans, one probe per key (along tasks_ready and along
-- tasks_versions), the keys met in the running set and the drained keys (version_drains), so a
-- drained key with nothing left still shows. The running set (tasks_running, in id order) is read
-- once a page, at most an eighth of the budget (1,250 entries), from p_after's running_after; the
-- live workers once a page, at most a quarter (2,500 rows). Every other count is the key's range in
-- tasks_ready or in one tasks_versions state, read to 1,000 in its index's order, or to what is left
-- of the budget: a count is exact only when its range was read to its end, otherwise a lower bound
-- named in the key's capped. scheduled and sleeping split the scheduled state's one range by
-- started_at (null: a delayed enqueue that hasn't run in its current run), so both are exact only
-- when that range was read to its end, and both are lower bounds, a 0 included, when it reached
-- 1,000 (round 3's S4). running is exact only when the call read the whole running set
-- (running_exact), else null, with the keys this call's part met, and their counts, in
-- running_seen. oldest: the lowest id among each tasks_versions state's first entry (exact by
-- construction: each range is in id order), the ready entries read and the key's first entry in the
-- running part; exact only when the ready count is exact and the running set was read whole, or
-- from its start past an id above the oldest found (tasks_ready is in claim order, so its first
-- 1,000 entries don't show the oldest). workers: the live workers (seen within p_live_ms, not
-- draining) whose registration names the queue and the task at that version; a lower bound unless
-- every live worker was read (workers_exact). stranded: true only when the key has a live task other
-- than a quarantined one (a count of 1 or more, exact or not) and every live worker was read and none
-- matches; false when one matches, or every count but quarantined is exact and 0; else null. drain:
-- the key's drain as drain_status last recorded it, {"state": "settling", "since": drained_at} until
-- its barrier passed, then {"state": "draining", "since": settled_at} (only drain_status's exact
-- check says empty), or null.
--
-- A key the budget can't finish goes to the next page, which ends this one (capped), unless it is
-- the page's first: then it is returned with the counts the budget stopped named in capped. p_limit
-- keys at most (1 to 1,000). p_after is the previous page's next: {"key": [queue, task, version] or
-- null, "running_after": id or null}; next is null once the keys and the running set are both done.
-- Returns {"versions": [...], "running_seen": [{"key", "count"}], "next", "capped",
-- "running_exact", "workers_exact"}.
create function ripresa_v1.version_inventory(p_queue text default null, p_live_ms int default 30000,
  p_after jsonb default null, p_limit int default 100)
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
  v_after jsonb := nullif(p_after, 'null'::jsonb);
  v_since timestamptz;
  v_left int := ripresa.cli_scan_rows();
  -- The cursor's key, or a key below every key: names are never empty.
  cq text := '';
  ct text := '';
  cv int := 0;
  v_run_after uuid;
  -- The running part read: ids and keys in id order, then by key.
  v_rid uuid[];
  v_rq text[];
  v_rt text[];
  v_rv int[];
  v_rn int;
  v_run_exact boolean;
  v_run_next uuid;
  v_run_last uuid;
  v_kq text[];
  v_kt text[];
  v_kv int[];
  v_kn int[];
  v_kfirst uuid[];
  v_ki int := 1;
  v_seen jsonb;
  v_workers ripresa.workers[];
  v_wexact boolean;
  -- Each source's next key: tasks_ready's (with its head's ready time), tasks_versions', the drains'.
  rq text;
  rt text;
  rv int;
  r_since timestamptz;
  sq text;
  st text;
  sv int;
  dq text;
  dt text;
  dv int;
  d_drained timestamptz;
  d_settled timestamptz;
  -- The key.
  kq text;
  kt text;
  kv int;
  v_lim int;
  v_n int;
  v_a int;
  v_b int;
  v_first uuid;
  v_ready int;
  v_sched int;
  v_sleep int;
  v_held int;
  v_wait int;
  v_quar int;
  v_running int;
  v_capped_f text[];
  v_stopped boolean;
  v_oldest uuid;
  v_oldest_exact boolean;
  v_ready_exact boolean;
  v_ostate text;
  v_oenq timestamptz;
  v_served int;
  v_stranded boolean;
  v_items jsonb[] := '{}';
  v_more boolean := false;
  v_capped boolean := false;
  v_lq text;
  v_lt text;
  v_lv int;
begin
  if p_queue is not null then
    perform ripresa.check_name('queue', p_queue);
  end if;
  perform ripresa.check_int('live_ms', p_live_ms, 1000, 3600000);
  perform ripresa.check_int('limit', p_limit, 1, 1000);
  if v_after is not null then
    if jsonb_typeof(v_after) is distinct from 'object'
       or (select array_agg(k order by k) from jsonb_object_keys(v_after) as k) is distinct from array['key', 'running_after']
       or (jsonb_typeof(v_after -> 'key') <> 'null'
           and (jsonb_typeof(v_after -> 'key') <> 'array' or jsonb_array_length(v_after -> 'key') <> 3)) then
      perform ripresa.invalid('after', 'must be the cursor of a page of version_inventory: {"key": [queue, task, version] or null, "running_after": id or null}');
    end if;
    if jsonb_typeof(v_after -> 'key') = 'array' then
      cq := ripresa.json_name('after', v_after -> 'key' -> 0);
      ct := ripresa.json_name('after', v_after -> 'key' -> 1);
      cv := ripresa.json_int('after', v_after -> 'key' -> 2, 1, 2147483647);
    end if;
    if jsonb_typeof(v_after -> 'running_after') <> 'null' then
      v_run_after := ripresa.json_uuid('after', v_after -> 'running_after');
    end if;
  end if;
  v_lq := nullif(cq, '');
  v_lt := nullif(ct, '');
  v_lv := nullif(cv, 0);
  -- With a queue, the keys start at its first.
  if p_queue is not null and (cq, ct, cv) < (p_queue, '', 0) then
    cq := p_queue;
    ct := '';
    cv := 0;
  end if;
  v_since := ripresa.now() - p_live_ms * interval '1 millisecond';

  -- The running set, once a page: at most 1,250 entries from running_after, and one more that says
  -- the part didn't reach the set's end.
  if v_run_after is null then
    select array_agg(r.id), array_agg(r.queue), array_agg(r.task), array_agg(r.handler_version)
    into v_rid, v_rq, v_rt, v_rv
    from (select t.id, t.queue, t.task, t.handler_version from ripresa.tasks as t
          where t.state = 'running' order by t.id limit 1251) as r;
  else
    select array_agg(r.id), array_agg(r.queue), array_agg(r.task), array_agg(r.handler_version)
    into v_rid, v_rq, v_rt, v_rv
    from (select t.id, t.queue, t.task, t.handler_version from ripresa.tasks as t
          where t.state = 'running' and t.id > v_run_after order by t.id limit 1251) as r;
  end if;
  v_rn := coalesce(cardinality(v_rid), 0);
  v_left := v_left - v_rn;
  if v_rn > 1250 then
    v_rn := 1250;
    v_run_next := v_rid[1250];
    v_run_exact := false;
  else
    v_run_exact := v_run_after is null;
  end if;
  v_run_last := case when v_rn > 0 then v_rid[v_rn] end;
  select array_agg(g.q), array_agg(g.t), array_agg(g.v), array_agg(g.n), array_agg(g.first)
  into v_kq, v_kt, v_kv, v_kn, v_kfirst
  from (select u.q, u.t, u.v, count(*)::int as n, min(u.id::text collate "C")::uuid as first
        from unnest(v_rq[1:v_rn], v_rt[1:v_rn], v_rv[1:v_rn], v_rid[1:v_rn]) as u (q, t, v, id)
        where p_queue is null or u.q = p_queue
        group by u.q, u.t, u.v order by u.q, u.t, u.v) as g;
  v_seen := coalesce((select jsonb_agg(jsonb_build_object('key', jsonb_build_array(u.q, u.t, u.v), 'count', u.n) order by u.i)
                      from unnest(v_kq, v_kt, v_kv, v_kn) with ordinality as u (q, t, v, n, i)), '[]'::jsonb);
  while v_ki <= coalesce(cardinality(v_kq), 0) and (v_kq[v_ki], v_kt[v_ki], v_kv[v_ki]) <= (cq, ct, cv) loop
    v_ki := v_ki + 1;
  end loop;

  -- The live workers, once a page: at most 2,500, and one more that says there are more.
  v_workers := array(select w from ripresa.workers as w where w.last_seen_at >= v_since
                     order by w.last_seen_at desc, w.id desc limit 2501);
  v_left := v_left - cardinality(v_workers);
  v_wexact := cardinality(v_workers) <= 2500;
  v_workers := v_workers[1:2500];

  -- Each source's first key after the cursor: one probe each.
  select t.queue, t.task, t.handler_version, t.run_at into rq, rt, rv, r_since from ripresa.tasks as t
  where t.state = 'ready' and (t.queue, t.task, t.handler_version) > (cq, ct, cv)
  order by t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id limit 1;
  if p_queue is not null and rq is distinct from p_queue then rq := null; end if;
  select t.queue, t.task, t.handler_version into sq, st, sv from ripresa.tasks as t
  where t.state in ('scheduled', 'held', 'waiting', 'quarantined') and (t.queue, t.task, t.handler_version) > (cq, ct, cv)
  order by t.queue, t.task, t.handler_version, t.state, t.id limit 1;
  if p_queue is not null and sq is distinct from p_queue then sq := null; end if;
  select d.queue, d.task, d.version, d.drained_at, d.settled_at into dq, dt, dv, d_drained, d_settled
  from ripresa.version_drains as d where (d.queue, d.task, d.version) > (cq, ct, cv)
  order by d.queue, d.task, d.version limit 1;
  if p_queue is not null and dq is distinct from p_queue then dq := null; end if;
  v_left := v_left - 3;

  loop
    -- The key: the lowest of the sources' next keys.
    kq := rq; kt := rt; kv := rv;
    if sq is not null and (kq is null or (sq, st, sv) < (kq, kt, kv)) then kq := sq; kt := st; kv := sv; end if;
    if v_ki <= coalesce(cardinality(v_kq), 0) and (kq is null or (v_kq[v_ki], v_kt[v_ki], v_kv[v_ki]) < (kq, kt, kv)) then
      kq := v_kq[v_ki]; kt := v_kt[v_ki]; kv := v_kv[v_ki];
    end if;
    if dq is not null and (kq is null or (dq, dt, dv) < (kq, kt, kv)) then kq := dq; kt := dt; kv := dv; end if;
    exit when kq is null;
    if cardinality(v_items) = p_limit then
      v_more := true;
      exit;
    end if;
    if v_left <= 0 and cardinality(v_items) > 0 then
      v_more := true;
      v_capped := true;
      exit;
    end if;

    v_capped_f := '{}';
    v_stopped := false;
    v_oldest := null;
    v_ready := 0; v_sched := 0; v_sleep := 0; v_held := 0; v_wait := 0; v_quar := 0;
    v_ready_exact := true;
    -- ready: the key's range in tasks_ready, in claim order; the oldest among the entries counted,
    -- not the one more that says the range goes on.
    if (rq, rt, rv) = (kq, kt, kv) then
      v_lim := least(1000, greatest(v_left, 0)) + 1;
      select count(*)::int, min(x.id::text collate "C") filter (where x.n < v_lim)::uuid into v_n, v_first
      from (select y.id, row_number() over () as n
            from (select t.id from ripresa.tasks as t
                  where t.state = 'ready' and t.queue = kq and t.task = kt and t.handler_version = kv
                  order by t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id limit v_lim) as y) as x;
      v_left := v_left - v_n;
      v_ready := least(v_n, v_lim - 1);
      if v_n >= v_lim then
        v_capped_f := v_capped_f || 'ready'::text;
        v_ready_exact := false;
        v_stopped := v_stopped or v_lim <= 1000;
      end if;
      v_oldest := v_first;
    end if;
    if (sq, st, sv) = (kq, kt, kv) then
      -- scheduled and sleeping: the scheduled state's one range, split by started_at.
      v_lim := least(1000, greatest(v_left, 0)) + 1;
      select count(*)::int, (count(*) filter (where x.n < v_lim and x.started_at is null))::int,
             (count(*) filter (where x.n < v_lim and x.started_at is not null))::int,
             min(x.id::text collate "C")::uuid
      into v_n, v_a, v_b, v_first
      from (select y.id, y.started_at, row_number() over () as n
            from (select t.id, t.started_at from ripresa.tasks as t
                  where t.state = 'scheduled' and t.queue = kq and t.task = kt and t.handler_version = kv
                  order by t.queue, t.task, t.handler_version, t.state, t.id limit v_lim) as y) as x;
      v_left := v_left - v_n;
      v_sched := v_a;
      v_sleep := v_b;
      if v_n >= v_lim then
        v_capped_f := v_capped_f || array['scheduled', 'sleeping'];
        v_stopped := v_stopped or v_lim <= 1000;
      end if;
      if v_first is not null and (v_oldest is null or v_first < v_oldest) then v_oldest := v_first; end if;
      -- held, waiting and quarantined: one range each.
      v_lim := least(1000, greatest(v_left, 0)) + 1;
      select count(*)::int, min(x.id::text collate "C")::uuid into v_n, v_first
      from (select t.id from ripresa.tasks as t
            where t.state = 'held' and t.queue = kq and t.task = kt and t.handler_version = kv
            order by t.queue, t.task, t.handler_version, t.state, t.id limit v_lim) as x;
      v_left := v_left - v_n;
      v_held := least(v_n, v_lim - 1);
      if v_n >= v_lim then
        v_capped_f := v_capped_f || 'held'::text;
        v_stopped := v_stopped or v_lim <= 1000;
      end if;
      if v_first is not null and (v_oldest is null or v_first < v_oldest) then v_oldest := v_first; end if;
      v_lim := least(1000, greatest(v_left, 0)) + 1;
      select count(*)::int, min(x.id::text collate "C")::uuid into v_n, v_first
      from (select t.id from ripresa.tasks as t
            where t.state = 'waiting' and t.queue = kq and t.task = kt and t.handler_version = kv
            order by t.queue, t.task, t.handler_version, t.state, t.id limit v_lim) as x;
      v_left := v_left - v_n;
      v_wait := least(v_n, v_lim - 1);
      if v_n >= v_lim then
        v_capped_f := v_capped_f || 'waiting'::text;
        v_stopped := v_stopped or v_lim <= 1000;
      end if;
      if v_first is not null and (v_oldest is null or v_first < v_oldest) then v_oldest := v_first; end if;
      v_lim := least(1000, greatest(v_left, 0)) + 1;
      select count(*)::int, min(x.id::text collate "C")::uuid into v_n, v_first
      from (select t.id from ripresa.tasks as t
            where t.state = 'quarantined' and t.queue = kq and t.task = kt and t.handler_version = kv
            order by t.queue, t.task, t.handler_version, t.state, t.id limit v_lim) as x;
      v_left := v_left - v_n;
      v_quar := least(v_n, v_lim - 1);
      if v_n >= v_lim then
        v_capped_f := v_capped_f || 'quarantined'::text;
        v_stopped := v_stopped or v_lim <= 1000;
      end if;
      if v_first is not null and (v_oldest is null or v_first < v_oldest) then v_oldest := v_first; end if;
    end if;
    -- A key the budget stopped short goes to the next page, unless it is the page's first.
    if v_stopped and cardinality(v_items) > 0 then
      v_more := true;
      v_capped := true;
      exit;
    end if;
    v_capped := v_capped or v_stopped;
    -- running: the key's entries in this call's part of the running set.
    v_running := 0;
    if v_ki <= coalesce(cardinality(v_kq), 0) and (v_kq[v_ki], v_kt[v_ki], v_kv[v_ki]) = (kq, kt, kv) then
      v_running := v_kn[v_ki];
      if v_oldest is null or v_kfirst[v_ki] < v_oldest then v_oldest := v_kfirst[v_ki]; end if;
    end if;
    v_oldest_exact := v_ready_exact and (v_run_exact or (v_run_after is null and v_run_last > v_oldest));
    v_ostate := null;
    v_oenq := null;
    if v_oldest is not null then
      select t.state, t.enqueued_at into v_ostate, v_oenq from ripresa.tasks as t where t.id = v_oldest;
      v_left := v_left - 1;
    end if;
    select count(*)::int into v_served from unnest(v_workers) as w
    where not w.draining and kq = any (w.queues)
      and exists (select 1 from jsonb_array_elements(w.capabilities) as c (cap)
                  where c.cap ->> 'task' = kt and c.cap ->> 'version' = kv::text);
    v_stranded := case
      when v_served > 0 then false
      when v_ready + v_sched + v_sleep + v_held + v_wait + v_running > 0 and v_wexact then true
      when v_ready + v_sched + v_sleep + v_held + v_wait + v_running = 0 and v_run_exact
           and (cardinality(v_capped_f) = 0 or v_capped_f = array['quarantined']) then false
    end;
    v_items := v_items || jsonb_build_object(
      'queue', kq, 'task', kt, 'version', kv,
      'ready', v_ready, 'scheduled', v_sched, 'sleeping', v_sleep, 'held', v_held, 'waiting', v_wait,
      'running', case when v_run_exact then v_running end, 'quarantined', v_quar,
      'capped', to_jsonb(v_capped_f),
      'oldest', case when v_oldest is not null then jsonb_build_object('task_id', v_oldest, 'state', v_ostate,
        'enqueued_at', ripresa.iso(v_oenq), 'exact', v_oldest_exact) end,
      'ready_since', case when (rq, rt, rv) = (kq, kt, kv) then ripresa.iso(r_since) end,
      'workers', v_served, 'stranded', v_stranded,
      'drain', case when (dq, dt, dv) = (kq, kt, kv) then
        case when d_settled is null then jsonb_build_object('state', 'settling', 'since', ripresa.iso(d_drained))
             else jsonb_build_object('state', 'draining', 'since', ripresa.iso(d_settled)) end end);
    v_lq := kq;
    v_lt := kt;
    v_lv := kv;

    -- The sources that were at this key move on: one probe each.
    if (rq, rt, rv) = (kq, kt, kv) then
      select t.queue, t.task, t.handler_version, t.run_at into rq, rt, rv, r_since from ripresa.tasks as t
      where t.state = 'ready' and (t.queue, t.task, t.handler_version) > (kq, kt, kv)
      order by t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id limit 1;
      if p_queue is not null and rq is distinct from p_queue then rq := null; end if;
      v_left := v_left - 1;
    end if;
    if (sq, st, sv) = (kq, kt, kv) then
      select t.queue, t.task, t.handler_version into sq, st, sv from ripresa.tasks as t
      where t.state in ('scheduled', 'held', 'waiting', 'quarantined') and (t.queue, t.task, t.handler_version) > (kq, kt, kv)
      order by t.queue, t.task, t.handler_version, t.state, t.id limit 1;
      if p_queue is not null and sq is distinct from p_queue then sq := null; end if;
      v_left := v_left - 1;
    end if;
    if (dq, dt, dv) = (kq, kt, kv) then
      select d.queue, d.task, d.version, d.drained_at, d.settled_at into dq, dt, dv, d_drained, d_settled
      from ripresa.version_drains as d where (d.queue, d.task, d.version) > (kq, kt, kv)
      order by d.queue, d.task, d.version limit 1;
      if p_queue is not null and dq is distinct from p_queue then dq := null; end if;
      v_left := v_left - 1;
    end if;
    if v_ki <= coalesce(cardinality(v_kq), 0) and (v_kq[v_ki], v_kt[v_ki], v_kv[v_ki]) = (kq, kt, kv) then
      v_ki := v_ki + 1;
    end if;
  end loop;

  return jsonb_build_object('versions', to_jsonb(v_items), 'running_seen', v_seen,
    'next', case when v_more or v_run_next is not null then jsonb_build_object(
      'key', case when v_lq is not null then jsonb_build_array(v_lq, v_lt, v_lv) end,
      'running_after', v_run_next) end,
    'capped', v_capped, 'running_exact', v_run_exact, 'workers_exact', v_wexact);
end $$;
