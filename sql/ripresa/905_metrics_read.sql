-- The reads of the counts (E18, contract "Observability (E18)", design 2.2 and 2.4): metrics, the
-- scrape; demand, for autoscalers; metric_key_now, the per-key read E11's drain count takes.
--
-- Each runs at READ COMMITTED only, raising 25000 at REPEATABLE READ or SERIALIZABLE (an imported
-- snapshot exists only there) before it reads anything, and is VOLATILE, so its statement's
-- snapshot is newer than the call: a READ COMMITTED statement sees every generation, cut row and
-- pending row committed before it began, and the metrics job writes at most one of each a key per
-- run and runs once a transaction, so a probe passes at most one entry an open run wrote.
-- The counts are read in one statement, so they are one snapshot's: a default read takes the
-- newest published generation and, per queue and routing key, the newest cut row at or below it,
-- and reads no delta; an exact-now read adds each key's newest cut row of any generation, its live
-- pending row of the open round and the deltas with low <= id < low + K, and answers only while the
-- last delta id allocated is below low + K. Static branches for one queue and for all (S5), each
-- with an equality index condition on the queue.

-- K, the exact-now reads' physical bound: 20,000 delta ids. A session may lower it (a test-sized
-- bound, ripresa.metrics_k), never raise it.
create function ripresa.metric_k() returns int
language sql stable
as $$ select least(20000, greatest(1, coalesce(nullif(current_setting('ripresa.metrics_k', true), '')::int, 20000))) $$;

-- The isolation restriction of every E18 read (contract section 3).
create function ripresa.metric_read_committed(p_call text) returns void
language plpgsql volatile
as $$
begin
  if current_setting('transaction_isolation') in ('repeatable read', 'serializable') then
    raise exception '%: must run at READ COMMITTED, not %', p_call, upper(current_setting('transaction_isolation'))
      using errcode = '25000',
        detail = 'Its bound needs a snapshot newer than the call: a transaction snapshot, or one imported from another '
                 'transaction, may be older than every generation of the counts published since.',
        hint = 'Call it in autocommit or in a READ COMMITTED transaction of its own, as the SDKs and the CLI do.';
  end if;
end $$;

-- The newest published generation, its seal's time and its low-water mark, from the head of the
-- table's key; with the last delta id allocated (0 before the first).
create function ripresa.metric_last() returns bigint
language sql volatile
as $$ select coalesce(pg_sequence_last_value('ripresa.metric_deltas_id_seq'::regclass), 0) $$;

-- A queue's samples from its counts (a metric_sum with its totals): design 2.8's names.
create function ripresa.metric_samples(p_s ripresa.metric_sum, p_histograms boolean)
returns table (name text, queue text, label text, le double precision, value double precision)
language plpgsql immutable
as $$
#variable_conflict use_column
declare
  v_t jsonb := coalesce(p_s.t, '{}');
begin
  return query
    select 'ripresa_tasks', p_s.queue, x.state, null::float8, x.v::float8
    from (values ('scheduled', p_s.scheduled), ('ready', p_s.ready), ('held', p_s.held), ('running', p_s.running),
                 ('waiting', p_s.waiting), ('quarantined', p_s.quarantined)) as x(state, v);
  return query
    with e as (
      select split_part(j.key, ':', 2) as f, split_part(j.key, ':', 3) as t, split_part(j.key, ':', 4) as op,
             split_part(j.key, ':', 5) as cause, j.value::bigint as n
      from jsonb_each(v_t) as j where j.key like 'e:%'
    )
    select 'ripresa_tasks_enqueued_total', p_s.queue, null::text, null::float8,
           coalesce((select sum(e.n) from e where e.op = 'c'), 0)::float8
    union all
    select 'ripresa_tasks_resumed_total', p_s.queue, null, null, coalesce((select sum(e.n) from e where e.op = 'R'), 0)::float8
    union all
    select 'ripresa_tasks_finished_total', p_s.queue, x.state, null,
           coalesce((select sum(e.n) from e where e.t = x.state), 0)::float8
    from (values ('succeeded'), ('failed'), ('cancelled')) as x(state)
    union all
    select 'ripresa_attempts_total', p_s.queue, ripresa.entered_name(e.op::"char"), null, sum(e.n)::float8
    from e where e.f = 'running' and e.t <> 'running' group by e.op
    union all
    select 'ripresa_task_retries_total', p_s.queue, e.cause, null, sum(e.n)::float8
    from e where e.f = 'running' and e.op in ('f', 'l') and e.t in ('scheduled', 'ready') group by e.cause
    union all
    select 'ripresa_quarantines_total', p_s.queue, e.cause, null, sum(e.n)::float8
    from e where e.t = 'quarantined' group by e.cause;
  if p_histograms then
    -- Cumulative buckets (le in seconds, the last +Inf), then _sum (s) and _count.
    return query
      select x.name || '_bucket', p_s.queue, x.label,
             case when b.i < 16 then (ripresa.metric_bounds_ms())[b.i + 1] / 1000.0 else 'Infinity'::float8 end,
             (select coalesce(sum((v_t ->> ('h:' || x.series || ':' || j))::bigint), 0)
              from generate_series(0, b.i) as j)::float8
      from (values ('ripresa_schedule_to_start_seconds', null, 's'), ('ripresa_attempt_duration_seconds', 'succeeded', 'succeeded'),
                   ('ripresa_attempt_duration_seconds', 'failed', 'failed'),
                   ('ripresa_attempt_duration_seconds', 'suspended', 'suspended')) as x(name, label, series)
      cross join generate_series(0, 16) as b(i)
      union all
      select x.name || '_sum', p_s.queue, x.label, null, coalesce((v_t ->> ('hs:' || x.series))::bigint, 0) / 1000.0
      from (values ('ripresa_schedule_to_start_seconds', null, 's'), ('ripresa_attempt_duration_seconds', 'succeeded', 'succeeded'),
                   ('ripresa_attempt_duration_seconds', 'failed', 'failed'),
                   ('ripresa_attempt_duration_seconds', 'suspended', 'suspended')) as x(name, label, series)
      union all
      select x.name || '_count', p_s.queue, x.label, null,
             (select coalesce(sum((v_t ->> ('h:' || x.series || ':' || j))::bigint), 0) from generate_series(0, 16) as j)::float8
      from (values ('ripresa_schedule_to_start_seconds', null, 's'), ('ripresa_attempt_duration_seconds', 'succeeded', 'succeeded'),
                   ('ripresa_attempt_duration_seconds', 'failed', 'failed'),
                   ('ripresa_attempt_duration_seconds', 'suspended', 'suspended')) as x(name, label, series);
  end if;
end $$;

-- The oldest ready task's age in ms, a lower bound (design 2.2): over the queue's routing keys in
-- directory order, 1,000 at most, the head of claim order of each, one probe of tasks_ready; with
-- p_gen, only the keys whose cut at p_gen has ready tasks (else every key). 0 with none found.
create function ripresa.metric_oldest_ready_ms(p_queue text, p_gen bigint, p_now timestamptz) returns bigint
language plpgsql stable
as $$
begin
  return coalesce((
    select max(ripresa.ms_between(h.run_at, p_now))
    from (select k.task, k.version from ripresa.metric_key_dir as k where k.queue = p_queue
          order by k.queue, k.task, k.version limit 1000) as k
    cross join lateral (
      select t.run_at from ripresa.tasks as t
      where t.state = 'ready' and t.queue = p_queue and t.task = k.task and t.handler_version = k.version
      order by t.claim_rank, t.run_at, t.id limit 1 offset 0) as h
    where p_gen is null or (select c.ready from ripresa.metric_key_cut as c
                            where c.queue = p_queue and c.task = k.task and c.version = k.version and c.gen <= p_gen
                            order by c.gen desc limit 1) > 0), 0);
end $$;

-- The scrape (design 2.2): one row per sample of design 2.8's engine metrics, for one queue or
-- all; with p_fresh the counts of its own snapshot when the bound lets it say so.
create function ripresa_v1.metrics(p_queue text default null, p_histograms boolean default true, p_fresh boolean default false)
returns table (name text, queue text, label text, le double precision, value double precision)
language plpgsql volatile security definer
set search_path = pg_catalog, ripresa, pg_temp
set plan_cache_mode = force_generic_plan
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
as $$
#variable_conflict use_column
declare
  v_k int := ripresa.metric_k();
  v_now timestamptz;
  v_rows ripresa.metric_sum[];
  v_gen bigint;
  v_as_of timestamptz;
  v_low bigint;
  v_last bigint;
  v_exact boolean := false;
  r ripresa.metric_sum;
  v_n bigint;
  v_lim int;
begin
  perform ripresa.metric_read_committed('metrics');
  if p_queue is not null then
    perform ripresa.check_name('queue', p_queue);
  end if;
  v_now := ripresa.now();
  if coalesce(p_fresh, false) and p_queue is not null then
    -- Exact now, one queue: its newest cut row of any generation, its live pending row of the open
    -- round and the deltas of the range, in one statement.
    with g as (
      select pb.gen, pb.as_of, pb.low, ripresa.metric_last() as last from ripresa.metric_published as pb
      order by pb.gen desc limit 1
    ), d as (
      select x.* from g cross join lateral (
        select d.kind, d.from_state, d.to_state, d.op, d.cause, d.ms, d.n from ripresa.metric_deltas as d
        where d.id >= g.low and d.id < g.low + v_k and d.queue = p_queue offset 0) as x
    ), i as (
      select it.k, sum(it.v)::bigint as v from d
      cross join lateral ripresa.metric_items(d.kind, d.from_state, d.to_state, d.op, d.cause, d.ms, d.n) as it
      group by it.k
    ), s as (
      select coalesce(sum(ripresa.metric_gauge('scheduled', d.kind, d.from_state, d.to_state, d.n)), 0)::bigint as sc,
             coalesce(sum(ripresa.metric_gauge('ready', d.kind, d.from_state, d.to_state, d.n)), 0)::bigint as re,
             coalesce(sum(ripresa.metric_gauge('held', d.kind, d.from_state, d.to_state, d.n)), 0)::bigint as he,
             coalesce(sum(ripresa.metric_gauge('running', d.kind, d.from_state, d.to_state, d.n)), 0)::bigint as ru,
             coalesce(sum(ripresa.metric_gauge('waiting', d.kind, d.from_state, d.to_state, d.n)), 0)::bigint as wa,
             coalesce(sum(ripresa.metric_gauge('quarantined', d.kind, d.from_state, d.to_state, d.n)), 0)::bigint as qu,
             (select jsonb_object_agg(i.k, i.v) from i) as t
      from d
    )
    select g.gen, g.as_of, g.low, g.last,
      case when g.last < g.low + v_k then array[row(p_queue, '', 0,
        coalesce(c.scheduled, 0) + coalesce(p.scheduled, 0) + s.sc, coalesce(c.ready, 0) + coalesce(p.ready, 0) + s.re,
        coalesce(c.held, 0) + coalesce(p.held, 0) + s.he, coalesce(c.running, 0) + coalesce(p.running, 0) + s.ru,
        coalesce(c.waiting, 0) + coalesce(p.waiting, 0) + s.wa, coalesce(c.quarantined, 0) + coalesce(p.quarantined, 0) + s.qu,
        coalesce(ripresa.metric_tadd(ripresa.metric_tadd(c.t, p.t), s.t), '{}'))::ripresa.metric_sum] end
    into v_gen, v_as_of, v_low, v_last, v_rows
    from g cross join s
    left join lateral (
      select c.scheduled, c.ready, c.held, c.running, c.waiting, c.quarantined, c.t from ripresa.metric_queue_cut as c
      where c.queue = p_queue order by c.gen desc limit 1 offset 0) as c on true
    left join lateral (
      select pp.scheduled, pp.ready, pp.held, pp.running, pp.waiting, pp.quarantined, pp.t from ripresa.metric_pending as pp
      where pp.round = g.gen + 1 and pp.queue = p_queue and pp.task = '' and pp.version = 0
      order by pp.batch desc limit 1 offset 0) as p on true;
    v_exact := v_rows is not null;
  elsif coalesce(p_fresh, false) then
    -- Exact now, every queue: the deltas of the range once, summed per queue.
    with g as (
      select pb.gen, pb.as_of, pb.low, ripresa.metric_last() as last from ripresa.metric_published as pb
      order by pb.gen desc limit 1
    ), d as (
      select x.* from g cross join lateral (
        select d.queue, d.kind, d.from_state, d.to_state, d.op, d.cause, d.ms, d.n from ripresa.metric_deltas as d
        where d.id >= g.low and d.id < g.low + v_k offset 0) as x
    ), i as (
      select d.queue, it.k, sum(it.v)::bigint as v from d
      cross join lateral ripresa.metric_items(d.kind, d.from_state, d.to_state, d.op, d.cause, d.ms, d.n) as it
      group by d.queue, it.k
    ), s as (
      select d.queue,
             sum(ripresa.metric_gauge('scheduled', d.kind, d.from_state, d.to_state, d.n))::bigint as sc,
             sum(ripresa.metric_gauge('ready', d.kind, d.from_state, d.to_state, d.n))::bigint as re,
             sum(ripresa.metric_gauge('held', d.kind, d.from_state, d.to_state, d.n))::bigint as he,
             sum(ripresa.metric_gauge('running', d.kind, d.from_state, d.to_state, d.n))::bigint as ru,
             sum(ripresa.metric_gauge('waiting', d.kind, d.from_state, d.to_state, d.n))::bigint as wa,
             sum(ripresa.metric_gauge('quarantined', d.kind, d.from_state, d.to_state, d.n))::bigint as qu,
             (select jsonb_object_agg(i.k, i.v) from i where i.queue = d.queue) as t
      from d group by d.queue
    )
    select g.gen, g.as_of, g.low, g.last,
      case when g.last < g.low + v_k then array(
        select row(q.name, '', 0,
          coalesce(c.scheduled, 0) + coalesce(p.scheduled, 0) + coalesce(s.sc, 0), coalesce(c.ready, 0) + coalesce(p.ready, 0) + coalesce(s.re, 0),
          coalesce(c.held, 0) + coalesce(p.held, 0) + coalesce(s.he, 0), coalesce(c.running, 0) + coalesce(p.running, 0) + coalesce(s.ru, 0),
          coalesce(c.waiting, 0) + coalesce(p.waiting, 0) + coalesce(s.wa, 0),
          coalesce(c.quarantined, 0) + coalesce(p.quarantined, 0) + coalesce(s.qu, 0),
          coalesce(ripresa.metric_tadd(ripresa.metric_tadd(c.t, p.t), s.t), '{}'))::ripresa.metric_sum
        from ripresa.queues as q
        left join lateral (
          select c.scheduled, c.ready, c.held, c.running, c.waiting, c.quarantined, c.t from ripresa.metric_queue_cut as c
          where c.queue = q.name order by c.gen desc limit 1 offset 0) as c on true
        left join lateral (
          select pp.scheduled, pp.ready, pp.held, pp.running, pp.waiting, pp.quarantined, pp.t from ripresa.metric_pending as pp
          where pp.round = g.gen + 1 and pp.queue = q.name and pp.task = '' and pp.version = 0
          order by pp.batch desc limit 1 offset 0) as p on true
        left join lateral (select s.* from s where s.queue = q.name offset 0) as s on true
        order by q.name) end
    into v_gen, v_as_of, v_low, v_last, v_rows
    from g;
    v_exact := v_rows is not null;
  end if;
  if not v_exact and p_queue is not null then
    -- The default read, one queue: the newest published generation and the queue's newest cut row
    -- at or below it. No delta, no pending row.
    select g.gen, g.as_of, g.low, g.last,
      array[row(p_queue, '', 0, coalesce(c.scheduled, 0), coalesce(c.ready, 0), coalesce(c.held, 0),
                coalesce(c.running, 0), coalesce(c.waiting, 0), coalesce(c.quarantined, 0), coalesce(c.t, '{}'))::ripresa.metric_sum]
    into v_gen, v_as_of, v_low, v_last, v_rows
    from (select pb.gen, pb.as_of, pb.low, ripresa.metric_last() as last from ripresa.metric_published as pb
          order by pb.gen desc limit 1) as g
    left join lateral (
      select c.scheduled, c.ready, c.held, c.running, c.waiting, c.quarantined, c.t from ripresa.metric_queue_cut as c
      where c.queue = p_queue and c.gen <= g.gen order by c.gen desc limit 1 offset 0) as c on true;
  elsif not v_exact then
    -- The default read, every queue.
    select g.gen, g.as_of, g.low, g.last,
      array(select row(q.name, '', 0, coalesce(c.scheduled, 0), coalesce(c.ready, 0), coalesce(c.held, 0),
                       coalesce(c.running, 0), coalesce(c.waiting, 0), coalesce(c.quarantined, 0), coalesce(c.t, '{}'))::ripresa.metric_sum
            from ripresa.queues as q
            left join lateral (
              select c.scheduled, c.ready, c.held, c.running, c.waiting, c.quarantined, c.t from ripresa.metric_queue_cut as c
              where c.queue = q.name and c.gen <= g.gen order by c.gen desc limit 1 offset 0) as c on true
            order by q.name)
    into v_gen, v_as_of, v_low, v_last, v_rows
    from (select pb.gen, pb.as_of, pb.low, ripresa.metric_last() as last from ripresa.metric_published as pb
          order by pb.gen desc limit 1) as g;
  end if;

  -- Per queue: its counts, whether it is paused, its own concurrency limit, its oldest ready task.
  foreach r in array coalesce(v_rows, '{}') loop
    return query select * from ripresa.metric_samples(r, coalesce(p_histograms, true));
    select q.paused::int into v_n from ripresa.queues as q where q.name = r.queue;
    if found then
      name := 'ripresa_queue_paused'; queue := r.queue; label := null; le := null; value := v_n;
      return next;
    end if;
    select k.max_running, (select count(*) from ripresa.flow_slots as s where s.key_id = k.id) into v_lim, v_n
    from ripresa.flow_keys as k where k.queue = r.queue and k.key is null;
    if found then
      name := 'ripresa_flow_slots_in_use'; queue := r.queue; label := null; le := null; value := v_n;
      return next;
      name := 'ripresa_flow_slots_limit'; value := v_lim;
      return next;
    end if;
    name := 'ripresa_ready_oldest_age_seconds'; queue := r.queue; label := null; le := null;
    value := ripresa.metric_oldest_ready_ms(r.queue, case when not v_exact then v_gen end, v_now) / 1000.0;
    return next;
  end loop;

  -- Install-wide. The tick lag reads the running set to 100 tasks (maintenance_lag's bound, E05),
  -- not to its default 2,500, so the scrape's whole call is bounded whatever the running set; with
  -- more running and no expired lease among the first 100, running's lag is unknown and left out.
  return query
    select 'ripresa_tick_lag_seconds', null::text, l.job, null::float8, (l.lag_ms / 1000.0)::float8
    from ripresa_v1.maintenance_lag(100) as l where l.lag_ms is not null;
  return query
    select 'ripresa_maintenance_errors_total', null::text, e.job, null::float8, e.n::float8
    from ripresa.metric_job_errors as e order by e.job;
  -- E17's decision 3: 1 while the owner-run maintainer is missing (history_status's "missing").
  name := 'ripresa_maintainer_missing'; queue := null; label := null; le := null;
  value := ripresa.history_missing(v_now)::int;
  return next;
  name := 'ripresa_workers_live';
  value := (select count(*) from ripresa.workers as w where w.last_seen_at >= v_now - interval '30 seconds');
  return next;
  name := 'ripresa_notification_queue_usage_ratio'; value := pg_notification_queue_usage();
  return next;
  name := 'ripresa_metrics_age_seconds';
  value := case when v_exact then 0 else greatest(0, extract(epoch from v_now - v_as_of)) end;
  return next;
  name := 'ripresa_metrics_exact'; value := v_exact::int;
  return next;
  name := 'ripresa_metrics_unfolded'; value := greatest(0, v_last - v_low + 1);
  return next;
end $$;

-- The per-key read (design 2.2): a routing key's six live gauges exact for the statement's
-- snapshot, its newest cut row of any generation, its live pending row of the open round and the
-- range's deltas of the key; answered false, every state null, past the bound. E11's inventory and
-- drain count (E18's build round 7) take that as "can't say".
create function ripresa.metric_key_now(p_queue text, p_task text, p_version int)
returns table (answered boolean, scheduled bigint, ready bigint, held bigint, running bigint, waiting bigint,
               quarantined bigint, as_of timestamptz)
language plpgsql volatile
set plan_cache_mode = force_generic_plan
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
as $$
#variable_conflict use_column
declare
  v_k int := ripresa.metric_k();
  v_now timestamptz;
begin
  perform ripresa.metric_read_committed('metric_key_now');
  v_now := ripresa.now();
  return query
    with g as (
      select pb.gen, pb.low, ripresa.metric_last() as last from ripresa.metric_published as pb order by pb.gen desc limit 1
    ), s as (
      select coalesce(sum(ripresa.metric_gauge('scheduled', x.kind, x.from_state, x.to_state, x.n)), 0)::bigint as sc,
             coalesce(sum(ripresa.metric_gauge('ready', x.kind, x.from_state, x.to_state, x.n)), 0)::bigint as re,
             coalesce(sum(ripresa.metric_gauge('held', x.kind, x.from_state, x.to_state, x.n)), 0)::bigint as he,
             coalesce(sum(ripresa.metric_gauge('running', x.kind, x.from_state, x.to_state, x.n)), 0)::bigint as ru,
             coalesce(sum(ripresa.metric_gauge('waiting', x.kind, x.from_state, x.to_state, x.n)), 0)::bigint as wa,
             coalesce(sum(ripresa.metric_gauge('quarantined', x.kind, x.from_state, x.to_state, x.n)), 0)::bigint as qu
      from g cross join lateral (
        select d.kind, d.from_state, d.to_state, d.n from ripresa.metric_deltas as d
        where d.id >= g.low and d.id < g.low + v_k and d.queue = p_queue and d.task = p_task and d.version = p_version
        offset 0) as x
    )
    select g.last < g.low + v_k,
      case when g.last < g.low + v_k then coalesce(c.scheduled, 0) + coalesce(p.scheduled, 0) + s.sc end,
      case when g.last < g.low + v_k then coalesce(c.ready, 0) + coalesce(p.ready, 0) + s.re end,
      case when g.last < g.low + v_k then coalesce(c.held, 0) + coalesce(p.held, 0) + s.he end,
      case when g.last < g.low + v_k then coalesce(c.running, 0) + coalesce(p.running, 0) + s.ru end,
      case when g.last < g.low + v_k then coalesce(c.waiting, 0) + coalesce(p.waiting, 0) + s.wa end,
      case when g.last < g.low + v_k then coalesce(c.quarantined, 0) + coalesce(p.quarantined, 0) + s.qu end,
      case when g.last < g.low + v_k then v_now end
    from g cross join s
    left join lateral (
      select c.scheduled, c.ready, c.held, c.running, c.waiting, c.quarantined from ripresa.metric_key_cut as c
      where c.queue = p_queue and c.task = p_task and c.version = p_version order by c.gen desc limit 1 offset 0) as c on true
    left join lateral (
      select pp.scheduled, pp.ready, pp.held, pp.running, pp.waiting, pp.quarantined from ripresa.metric_pending as pp
      where pp.round = g.gen + 1 and pp.queue = p_queue and pp.task = p_task and pp.version = p_version
      order by pp.batch desc limit 1 offset 0) as p on true;
end $$;

-- The demand read for autoscalers (design 2.4): one row for one queue, each field exact only for
-- its own time. ready and running from one source: the published cut while it is less than 10 s old
-- (counts_as_of its seal's time), else counted, ready through tasks_ready to p_cap and running
-- through the running set (counts_as_of the read's time, counts_exact false when ready reached
-- p_cap). due: the queue's scheduled tasks whose run_at has passed and its waiting tasks whose wait
-- timed out, which no tick has moved yet, along tasks_scheduled and waits_deadline from their heads:
-- global walks in due order, due entries only, each checked for its queue, p_cap entries each. A
-- walk that stops at p_cap with entries still due can't exclude due work of this queue: due_unknown,
-- due then a lower bound, never an exact 0. All of it in one statement; oldest_ready_age_ms is
-- metrics' lower bound.
create function ripresa_v1.demand(p_queue text, p_cap int default 10000)
returns table (ready bigint, running bigint, counts_as_of timestamptz, counts_exact boolean, due bigint,
               due_as_of timestamptz, due_unknown boolean, oldest_ready_age_ms bigint)
language plpgsql volatile security definer
set search_path = pg_catalog, ripresa, pg_temp
set plan_cache_mode = force_generic_plan
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
as $$
#variable_conflict use_column
declare
  v_now timestamptz;
  v_gen bigint;
  v_cut boolean;
begin
  perform ripresa.metric_read_committed('demand');
  perform ripresa.check_name('queue', p_queue);
  perform ripresa.check_int('cap', p_cap, 1, 1000000);
  v_now := ripresa.now();
  with g as (
    select pb.gen, pb.as_of, pb.as_of between v_now - interval '10 seconds' and v_now as recent
    from ripresa.metric_published as pb order by pb.gen desc limit 1
  ), c as (
    select x.ready, x.running from g cross join lateral (
      select c.ready, c.running from ripresa.metric_queue_cut as c
      where c.queue = p_queue and c.gen <= g.gen order by c.gen desc limit 1 offset 0) as x
    where g.recent
  ), n as (
    select (select count(*) from (select 1 from ripresa.tasks as t where t.state = 'ready' and t.queue = p_queue
                                  limit p_cap) as x) as ready,
           (select count(*) from ripresa.tasks as t where t.state = 'running' and t.queue = p_queue) as running
    from g where not g.recent
  ), ds as (
    select row_number() over () as rn, t.queue = p_queue as mine from ripresa.tasks as t
    where t.state = 'scheduled' and t.run_at <= v_now order by t.run_at, t.id limit p_cap + 1
  ), dw as (
    select row_number() over () as rn,
           coalesce((select t.queue = p_queue and t.state = 'waiting' from ripresa.tasks as t where t.id = w.task_id), false) as mine
    from ripresa.waits as w where w.deadline_at is not null and w.deadline_at <= v_now
    order by w.deadline_at, w.task_id limit p_cap + 1
  )
  select case when g.recent then coalesce(c.ready, 0) else n.ready end,
         case when g.recent then coalesce(c.running, 0) else n.running end,
         case when g.recent then g.as_of else v_now end,
         case when g.recent then true else n.ready < p_cap end,
         (select count(*) from ds where ds.mine and ds.rn <= p_cap) + (select count(*) from dw where dw.mine and dw.rn <= p_cap),
         v_now,
         (select count(*) from ds) > p_cap or (select count(*) from dw) > p_cap,
         g.gen, g.recent
  into ready, running, counts_as_of, counts_exact, due, due_as_of, due_unknown, v_gen, v_cut
  from g left join c on true left join n on true;
  oldest_ready_age_ms := ripresa.metric_oldest_ready_ms(p_queue, case when v_cut then v_gen end, v_now);
  return next;
end $$;
