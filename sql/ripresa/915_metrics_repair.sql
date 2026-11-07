-- The repair of the counts (E18, contract "Observability (E18)", design 2.1 "Drift and its
-- repair"): the counts drift only when a transition bypasses the trigger (a disabled trigger,
-- session_replication_role = replica, writes by hand as the owner, or a bug). recount_metrics
-- corrects one queue's live gauges with deltas of kind r, which move gauges only: never an
-- enqueue, an edge, an event or a histogram. Monotonic totals aren't repaired.

-- The witness of each queue's repairs: a repair's first statement writes its queue's row and holds
-- the row lock until it commits, so a concurrent repair of the queue waits there and computes only
-- from a snapshot that holds the first's correction.
create table ripresa.metric_repairs (
  queue text primary key,
  repairs bigint not null,
  at timestamptz not null
);

-- Repairs one queue (administrator, audited), at READ COMMITTED only (25000 otherwise, before it
-- reads anything): its first statement takes the witness row, its second, one statement from a
-- snapshot taken after the witness was granted, counts the queue's live tasks per routing key and
-- state, compares them with everything the counts hold for that snapshot (each key's newest cut
-- row of any generation, the open round's live pending row and every visible delta of the queue
-- from low, uncapped: never the published cut nor p_fresh's bounded read, either of which could
-- count a transition twice or not at all) and inserts one correcting delta per difference. Two
-- statements could see a fold batch between them, so the computation is one. Transitions
-- committed after its snapshot carry their own deltas and those in flight are in neither read, so
-- once it commits the gauges equal the table whatever rounds ran meanwhile. Returns the
-- corrections, each gauge as the counts had it (was) and as the table has it (now), none when the
-- counts were right. Options on_behalf_of and reason, for the audit.
create function ripresa_v1.recount_metrics(p_queue text, p_options jsonb default '{}')
returns table (task text, version int, state text, was bigint, now bigint)
language plpgsql volatile security definer
set search_path = pg_catalog, ripresa, pg_temp
set plan_cache_mode = force_generic_plan
set jit = off
as $$
#variable_conflict use_column
declare
  v_fixed jsonb;
  v_opts record;
begin
  perform ripresa.metric_read_committed('recount_metrics');
  perform ripresa.check_name('queue', p_queue);
  v_opts := ripresa.admin_options(p_options);
  -- The witness, first.
  insert into ripresa.metric_repairs as r (queue, repairs, at) values (p_queue, 1, ripresa.now())
  on conflict (queue) do update set repairs = r.repairs + 1, at = excluded.at;
  -- Then the correction, in one statement.
  with pub as (
    select pb.gen, pb.low from ripresa.metric_published as pb order by pb.gen desc limit 1
  ), t as (
    select t.task, t.handler_version as version, t.state, count(*)::bigint as n from ripresa.tasks as t
    where t.queue = p_queue and t.state in ('scheduled', 'ready', 'held', 'running', 'waiting', 'quarantined')
    group by t.task, t.handler_version, t.state
  ), k as (
    select distinct on (c.task, c.version) c.task, c.version, c.scheduled, c.ready, c.held, c.running, c.waiting, c.quarantined
    from ripresa.metric_key_cut as c where c.queue = p_queue
    order by c.task, c.version, c.gen desc
  ), p as (
    select distinct on (pp.task, pp.version) pp.task, pp.version, pp.scheduled, pp.ready, pp.held, pp.running, pp.waiting,
           pp.quarantined
    from ripresa.metric_pending as pp, pub
    where pp.round = pub.gen + 1 and pp.queue = p_queue and pp.version > 0
    order by pp.task, pp.version, pp.batch desc
  ), g as (
    select x.task, x.version, x.state, sum(x.n)::bigint as n from (
      select k.task, k.version, s.state, s.n from k
      cross join lateral (values ('scheduled', k.scheduled), ('ready', k.ready), ('held', k.held), ('running', k.running),
                                 ('waiting', k.waiting), ('quarantined', k.quarantined)) as s (state, n)
      union all
      select p.task, p.version, s.state, s.n from p
      cross join lateral (values ('scheduled', p.scheduled), ('ready', p.ready), ('held', p.held), ('running', p.running),
                                 ('waiting', p.waiting), ('quarantined', p.quarantined)) as s (state, n)
      union all
      select d.task, d.version, s.state, ripresa.metric_gauge(s.state, d.kind, d.from_state, d.to_state, d.n)
      from pub, ripresa.metric_deltas as d
      cross join (values ('scheduled'), ('ready'), ('held'), ('running'), ('waiting'), ('quarantined')) as s (state)
      where d.queue = p_queue and d.id >= pub.low
    ) as x
    group by x.task, x.version, x.state
  ), diff as (
    select coalesce(t.task, g.task) as task, coalesce(t.version, g.version) as version, coalesce(t.state, g.state) as state,
           coalesce(g.n, 0) as was, coalesce(t.n, 0) as now, coalesce(t.n, 0) - coalesce(g.n, 0) as n
    from t full join g on (t.task, t.version, t.state) = (g.task, g.version, g.state)
    where coalesce(t.n, 0) <> coalesce(g.n, 0)
  ), ins as (
    insert into ripresa.metric_deltas (queue, task, version, kind, from_state, to_state, op, n)
    select p_queue, diff.task, diff.version, 'r', '-', diff.state, 'R', diff.n from diff
    returning 1
  )
  select coalesce(jsonb_agg(jsonb_build_object('task', diff.task, 'version', diff.version, 'state', diff.state,
                                               'was', diff.was, 'now', diff.now)
                            order by diff.task, diff.version, diff.state), '[]')
  into v_fixed from diff;
  perform ripresa.audit('recount_metrics', null, v_opts.o_on_behalf_of,
    jsonb_build_object('queue', p_queue, 'corrections', jsonb_array_length(v_fixed), 'reason', v_opts.o_reason));
  return query
    select x ->> 'task', (x ->> 'version')::int, x ->> 'state', (x ->> 'was')::bigint, (x ->> 'now')::bigint
    from jsonb_array_elements(v_fixed) as x;
end $$;
