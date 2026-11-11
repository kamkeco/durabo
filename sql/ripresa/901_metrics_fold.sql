-- The fold in rounds (E18, contract "Observability (E18)", design 2.2): tick's metrics job folds
-- the deltas of 900_metrics_counts.sql into cut rows written once per round, and publishes each
-- round as one consistent cut, the counts of the round's sealing snapshot. The reads are in 905.
--
-- A round, over as many batches and runs as it takes:
-- 1. Seal: the last delta id allocated (last), whether every transaction recorded at the last
--    recorded seal has ended (the low-water mark's condition), then the snapshot S_r, the greatest
--    delta id it sees and this database's running transactions, its own included when it held an
--    xid as the job started.
-- 2. Fold: 99 deltas a batch in id order from low, those S_r sees (by their top-level xact) other
--    than the sealing transaction's own, locked SKIP LOCKED and deleted, their sums kept in the
--    run's memory; the run's flush writes each key's one live cumulative pending row of the round
--    (the row it supersedes deleted by the tid its probe returned, or on the key's first appearance
--    its directory row), 248 keys a batch, once per run.
-- 3. Apply: 165 keys a batch in key order, each a new cut row of the round's generation (its newest
--    cut row plus its pending row), its pending row deleted and the cut row its newest one
--    superseded deleted.
-- 4. Publish: the generation, the seal's time and the low-water mark in metric_published, with the
--    last apply batch; the row ten generations old deleted.
-- The job runs once per transaction (metric_fold.run_xid), seals and publishes at most once a run,
-- and at READ COMMITTED only.

-- The gauges a delta moves, per live state: in less out, over kinds m, o (from-state only), i
-- (to-state only) and r (a repair: '-' → state, n the difference).
create function ripresa.metric_gauge(p_state text, p_kind "char", p_from text, p_to text, p_n int)
returns bigint
language sql immutable parallel safe
as $$ select ((case when p_to = p_state and p_kind <> 'o' then p_n else 0 end)
            - (case when p_from = p_state and p_kind in ('m', 'o') then p_n else 0 end))::bigint $$;

-- The histograms' 16 boundaries (design 2.3, fixed for 1.x), in milliseconds: a bucket is the
-- number of boundaries below the value, so a value equal to a boundary is in that boundary's
-- bucket (Prometheus' le); 16 is +Inf.
create function ripresa.metric_bounds_ms() returns bigint[]
language sql immutable parallel safe
as $$ select '{5,10,25,50,100,250,500,1000,2500,5000,10000,30000,60000,300000,900000,3600000}'::bigint[] $$;

create function ripresa.metric_bucket(p_ms bigint) returns int
language sql immutable parallel safe
as $$ select width_bucket(p_ms - 1, ripresa.metric_bounds_ms()) $$;

-- An attempt duration's outcome label: succeeded; failed with lost, cancelled and quarantined (and
-- unknown); suspended for sleeps, waits and releases.
create function ripresa.metric_outcome(p_op "char") returns text
language sql immutable parallel safe
as $$ select case when p_op = 's' then 'succeeded' when p_op in ('r', 'u', 'w') then 'suspended' else 'failed' end $$;

-- The totals a delta adds to its queue's cut row, as keys of a jsonb object of counts:
-- e:<from>:<to>:<op>:<cause> the transition (kinds m and o: an in or a repair is never an edge or
-- an event); h:s:<bucket> and hs:s schedule-to-start's bucket and sum of ms (a claim);
-- h:<outcome>:<bucket> and hs:<outcome> the attempt duration's (every transition out of running).
create function ripresa.metric_items(
  p_kind "char", p_from text, p_to text, p_op "char", p_cause text, p_ms bigint, p_n int)
returns table (k text, v bigint)
language sql immutable parallel safe
as $$
  select x.k, x.v from (values
    (case when p_kind in ('m', 'o') then 'e:' || p_from || ':' || p_to || ':' || p_op::text || ':' || p_cause end, p_n::bigint),
    (case when p_kind = 'm' and p_op = 'C' and p_to = 'running' and p_ms is not null then 'h:s:' || ripresa.metric_bucket(p_ms) end, p_n::bigint),
    (case when p_kind = 'm' and p_op = 'C' and p_to = 'running' and p_ms is not null then 'hs:s' end, p_ms * p_n),
    (case when p_kind in ('m', 'o') and p_from = 'running' and p_to <> 'running' and p_ms is not null
          then 'h:' || ripresa.metric_outcome(p_op) || ':' || ripresa.metric_bucket(p_ms) end, p_n::bigint),
    (case when p_kind in ('m', 'o') and p_from = 'running' and p_to <> 'running' and p_ms is not null
          then 'hs:' || ripresa.metric_outcome(p_op) end, p_ms * p_n)
  ) as x(k, v)
  where x.k is not null
$$;

-- The sum of two totals objects, key by key (null is empty).
create function ripresa.metric_tadd(p_a jsonb, p_b jsonb) returns jsonb
language sql immutable parallel safe
as $$
  select case when p_a is null or p_a = '{}' then p_b when p_b is null or p_b = '{}' then p_a else
    (select jsonb_object_agg(s.k, s.v) from (
       select e.k, sum(e.v)::bigint as v from (
         select a.key as k, a.value::bigint as v from jsonb_each(p_a) as a
         union all
         select b.key, b.value::bigint from jsonb_each(p_b) as b) as e
       group by e.k) as s)
  end
$$;

-- A key's sums: a routing key's (version >= 1) gauges, or its queue's (task '', version 0) gauges
-- and totals. The run's memory is an array of them, one per key.
create type ripresa.metric_sum as (
  queue text, task text, version int,
  scheduled bigint, ready bigint, held bigint, running bigint, waiting bigint, quarantined bigint,
  t jsonb
);

-- The fold's one row: the open round and its seal, the fold's and the apply's cursors, the
-- recorded seal the low-water mark waits on, the flush's measured cost a key, and the transaction
-- whose run last wrote it (one run per transaction).
create table ripresa.metric_fold (
  id boolean primary key default true check (id),
  round bigint not null default 1,           -- the open round: the generation it publishes
  phase "char" not null default 's' check (phase in ('s', 'f', 'a')), -- seal, fold, apply
  snap pg_snapshot,                          -- S_r
  seal_max bigint,                           -- the greatest delta id S_r saw
  seal_xid xid8,                             -- the sealing transaction, whose deltas the round passes over
  seal_at timestamptz,                       -- the seal's fence time: the cut's as_of
  passed bigint,                             -- fold: the last delta id passed
  next_low bigint,                           -- the low this round publishes (null: unchanged)
  h_last bigint,                             -- the recorded seal's last id (null: none recorded)
  h_run xid[],                               -- the transactions of this database running at it
  batch int not null default 0,              -- the round's flushes so far: its pending rows' batch numbers
  a_queue text,                              -- apply: the last key applied
  a_task text,
  a_version int,
  flush_ms_key double precision not null default 0.05,
  run_xid xid8
);
insert into ripresa.metric_fold default values;

-- Published generations: the newest is the cut a default read reads. Ten are kept.
create table ripresa.metric_published (
  gen bigint primary key,
  as_of timestamptz not null,                -- the seal's time
  low bigint not null                        -- every delta with a lower id is folded or aborted
);
insert into ripresa.metric_published (gen, as_of, low) values (0, clock_timestamp(), 1);

-- The open round's pending rows: per key, one live cumulative row (the newest batch), written by a
-- run's flush. A key's live row is the first entry of its range.
create table ripresa.metric_pending (
  round bigint not null,
  queue text not null,
  task text not null,
  version int not null,
  batch int not null,
  scheduled bigint not null, ready bigint not null, held bigint not null,
  running bigint not null, waiting bigint not null, quarantined bigint not null,
  t jsonb
);
create unique index metric_pending_key on ripresa.metric_pending (round, queue, task, version, batch desc);

-- Cut rows, written once and never updated: per queue its six gauges, its transitions and its
-- histograms (t), per routing key its six gauges. At most two a key at rest: its newest published
-- one and the one it superseded, which the key's next apply deletes.
create table ripresa.metric_queue_cut (
  queue text not null,
  gen bigint not null,
  scheduled bigint not null, ready bigint not null, held bigint not null,
  running bigint not null, waiting bigint not null, quarantined bigint not null,
  t jsonb not null,
  primary key (queue, gen)
);
create table ripresa.metric_key_cut (
  queue text not null,
  task text not null,
  version int not null,
  gen bigint not null,
  scheduled bigint not null, ready bigint not null, held bigint not null,
  running bigint not null, waiting bigint not null, quarantined bigint not null,
  primary key (queue, task, version, gen)
);
-- The routing keys the counts know, insert-only: written by the flush that first gives a key a
-- pending row, so the per-key reads find a key before its first cut row.
create table ripresa.metric_key_dir (
  queue text not null,
  task text not null,
  version int not null,
  primary key (queue, task, version)
);
alter table ripresa.metric_pending set (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 500);

-- maintenance_errors counted per job as ripresa.maintenance_error writes them: only a tick job
-- writes one, under its own job lock, so a job's row is never contended.
create table ripresa.metric_job_errors (
  job text primary key,
  n bigint not null
);
create function ripresa.metric_job_error() returns trigger
language plpgsql
as $$
begin
  insert into ripresa.metric_job_errors as e (job, n) values (new.job, 1)
  on conflict (job) do update set n = e.n + 1;
  return null;
end $$;
create trigger maintenance_errors_metric after insert on ripresa.maintenance_errors
for each row execute function ripresa.metric_job_error();

-- The xids of this database's transactions running now, other than the caller's own, read as
-- E11's barrier reads them (contract "Changing workflow code (E11)", step 3): each backend's
-- backend_xid after pg_stat_clear_snapshot(), then the prepared transactions', by this database's
-- oid (ripresa.database_oid(), 855_drains.sql), never through the views' datname and database,
-- which join pg_database. Autovacuum workers are kept, conservatively.
create function ripresa.metric_running_xids() returns xid[]
language plpgsql volatile
as $$
declare
  v_db oid := ripresa.database_oid();
  v xid[];
begin
  perform pg_stat_clear_snapshot();
  v := array(select a.backend_xid from pg_stat_get_activity(null::integer) as a
             where a.datid = v_db and a.pid <> pg_backend_pid() and a.backend_xid is not null);
  return v || array(select p.transaction from pg_prepared_xact() as p where p.dbid = v_db);
end $$;

-- The job's next due time: now while a round is open, else null (unfolded deltas are never overdue).
create function ripresa.metrics_next_due(p_now timestamptz) returns timestamptz
language sql stable
as $$ select case when f.phase <> 's' then p_now end from ripresa.metric_fold as f where f.id = true $$;

-- A delta the fold's scan passed: its id, its tid, and whether the round folds it.
create type ripresa.metric_seen as (id bigint, tid tid, ok boolean);

-- Rows the fold's tables have had written in this transaction (test-only trace, ripresa.metrics_trace).
create function ripresa.metric_rows_written() returns bigint
language sql volatile
as $$
  select coalesce(sum(s.n_tup_ins + s.n_tup_upd + s.n_tup_del), 0)::bigint from pg_stat_xact_user_tables as s
  where s.schemaname = 'ripresa' and s.relname in ('metric_deltas', 'metric_pending', 'metric_key_dir',
    'metric_key_cut', 'metric_queue_cut', 'metric_published', 'metric_fold')
$$;

-- The metrics job (number 80, last in tick's order; contract section 8 and "Observability (E18)").
-- One run a transaction: it reads the fold's row, takes the open round on from where the last run
-- left it, and writes the row once as it returns, with run_xid, so a later call in the same
-- transaction skips (a savepoint rolled back takes the mark with the run's writes). No exception
-- scope (rule a): summing integers raises no row's own error, and 40001 and 40P01 abort the tick
-- (b). It never waits (c): deltas SKIP LOCKED, its own tables written only under tick_lock(80).
-- Rows a batch writes (f): a fold batch 99 deltas; a flush batch at most 248 keys, two rows each;
-- an apply batch at most 165 keys, three rows each, and the publishing one the published row and
-- the one ten generations old. Every statement reaches its rows through an index (g): the deltas'
-- key from low, the pending rows' (round, key, batch desc), the cut rows' (key, gen), each key of a
-- batch probed from unnest() through a lateral subquery.
create function ripresa.tick_metrics(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
set plan_cache_mode = force_generic_plan
as $$
declare
  -- Read as the job starts: an xid the run's own first write assigns covers no delta.
  v_own xid8 := pg_current_xact_id_if_assigned();
  v_run ripresa.tick_run := ripresa.tick_start(80, 'metrics', p_subxacts, false, p_now, '{"folded": 0}');
  f ripresa.metric_fold;
  v_trace boolean := coalesce(current_setting('ripresa.metrics_trace', true), '') = 'on';
  v_tr jsonb := '[]';
  v_w bigint;
  v_low bigint;
  v_as_of timestamptz;
  v_last bigint;
  v_clear boolean;
  v_new boolean;
  v_mem ripresa.metric_sum[] := '{}';
  v_b ripresa.metric_sum[];
  v_n int;
  v_seen ripresa.metric_seen[];
  v_s ripresa.metric_seen;
  v_tids tid[];
  v_full boolean;
  v_folded int := 0;
  v_flushed int := 0;
  v_applied int := 0;
  v_published bigint;
  v_done boolean := false;
  v_t timestamptz;
  v_i int;
  v_k int;
  v_d int;
  v_r int;
  v_aq text;
  v_at text;
  v_av int;
begin
  -- A transaction snapshot older than the seal would hide deltas the seal sees: skip, as for
  -- another caller's lock.
  if current_setting('transaction_isolation') in ('repeatable read', 'serializable') then
    return jsonb_build_object('skipped', true, 'reason', 'isolation',
      'next_due_at', ripresa.iso(ripresa.metrics_next_due(p_now)));
  end if;
  if not ripresa.tick_lock(80) then
    return ripresa.tick_skipped(ripresa.metrics_next_due(p_now));
  end if;
  select * into f from ripresa.metric_fold as m where m.id = true;
  if f.run_xid = v_own then
    return jsonb_build_object('skipped', true, 'reason', 'ran_in_transaction',
      'next_due_at', ripresa.iso(case when f.phase <> 's' then p_now end));
  end if;
  select pb.low, pb.as_of into v_low, v_as_of from ripresa.metric_published as pb order by pb.gen desc limit 1;

  if f.phase = 's' then
    -- Seal, first: the last id allocated (a fresh sequence reads null), and whether every
    -- transaction recorded at the last recorded seal has ended, this one's own counted as running.
    if v_trace then v_w := ripresa.metric_rows_written(); end if;
    v_last := coalesce(pg_sequence_last_value('ripresa.metric_deltas_id_seq'::regclass), 0);
    v_clear := f.h_run is null or not exists (
      select 1 from unnest(f.h_run) as h(x), (select ripresa.metric_running_xids() as r) as n
      where h.x = any (n.r) or h.x = xid(pg_current_xact_id_if_assigned()));
    -- Nothing new and nothing for the mark to move: an idle install writes once in 10 s.
    v_new := exists (select 1 from ripresa.metric_deltas as d where d.id >= v_low);
    if not v_new and not (v_clear and f.h_last is not null and f.h_last >= v_low)
       and v_as_of between p_now - interval '10 seconds' and p_now then
      return ripresa.tick_report(v_run, null,
        jsonb_build_object('flushed', 0, 'applied', 0, 'published', null, 'round', f.round));
    end if;
    -- Then the snapshot S_r and the greatest delta id it sees, in one statement, and the running
    -- transactions, read after last.
    select pg_current_snapshot(), coalesce((select d.id from ripresa.metric_deltas as d order by d.id desc limit 1), v_low - 1)
    into f.snap, f.seal_max;
    f.seal_xid := pg_current_xact_id();
    f.seal_at := ripresa.fence_now();
    f.passed := v_low - 1;
    f.next_low := case when v_clear and f.h_last is not null then f.h_last + 1 end;
    if v_clear then
      f.h_last := v_last;
      f.h_run := ripresa.metric_running_xids() || case when v_own is not null then array[xid(v_own)] else '{}'::xid[] end;
    end if;
    f.phase := 'f';
    f.batch := 0;
    v_run.batches := v_run.batches + 1;
    if v_trace then v_tr := v_tr || jsonb_build_object('step', 'seal', 'rows', ripresa.metric_rows_written() - v_w); end if;
  end if;

  if f.phase = 'f' then
    loop
      -- The first batch always runs; then the run stops folding once its time and its flush's
      -- estimate reach the budget, or before a batch could take its keys past 2,480.
      exit when v_run.batches > 0 and (cardinality(v_mem) + 198 > 2480
        or clock_timestamp() + cardinality(v_mem) * f.flush_ms_key * interval '1 millisecond' >= p_budget_end);
      if v_trace then v_w := ripresa.metric_rows_written(); end if;
      -- The next 495 entries of the round's range in id order, at most, each marked with whether S_r
      -- sees it and it isn't the sealing transaction's own: the batch takes the first 99 of those,
      -- and passes the others (deltas in flight at the seal, its own), so a range full of entries
      -- the round passes over costs a bounded scan a batch, never one that grows with them.
      v_seen := array(
        select row(d.id, d.ctid, d.xact <> f.seal_xid and pg_visible_in_snapshot(d.xact, f.snap))::ripresa.metric_seen
        from ripresa.metric_deltas as d where d.id > f.passed and d.id <= f.seal_max
        order by d.id limit 495);
      v_tids := '{}';
      v_full := false;
      foreach v_s in array v_seen loop
        if v_s.ok then
          if cardinality(v_tids) = 99 then
            v_full := true;
            exit;
          end if;
          v_tids := v_tids || v_s.tid;
        end if;
        f.passed := v_s.id;
      end loop;
      -- Locked SKIP LOCKED (only the fold deletes a delta, under its lock), deleted, summed.
      with x as (
        delete from ripresa.metric_deltas as d
        where d.ctid = any (array(select c.ctid from ripresa.metric_deltas as c where c.ctid = any (v_tids)
                                  for update skip locked))
        returning d.id, d.queue, d.task, d.version, d.kind, d.from_state, d.to_state, d.op, d.cause, d.ms, d.n
      ), xk as (
        -- Each delta counted on its routing key and on its queue (task '', version 0).
        select x.queue, x.task, x.version, x.kind, x.from_state, x.to_state, x.n from x
        union all
        select x.queue, '', 0, x.kind, x.from_state, x.to_state, x.n from x
      ), g as (
        select xk.queue, xk.task, xk.version,
          sum(ripresa.metric_gauge('scheduled', xk.kind, xk.from_state, xk.to_state, xk.n))::bigint as sc,
          sum(ripresa.metric_gauge('ready', xk.kind, xk.from_state, xk.to_state, xk.n))::bigint as re,
          sum(ripresa.metric_gauge('held', xk.kind, xk.from_state, xk.to_state, xk.n))::bigint as he,
          sum(ripresa.metric_gauge('running', xk.kind, xk.from_state, xk.to_state, xk.n))::bigint as ru,
          sum(ripresa.metric_gauge('waiting', xk.kind, xk.from_state, xk.to_state, xk.n))::bigint as wa,
          sum(ripresa.metric_gauge('quarantined', xk.kind, xk.from_state, xk.to_state, xk.n))::bigint as qu
        from xk group by xk.queue, xk.task, xk.version
      ), i as (
        select x.queue, it.k, sum(it.v)::bigint as v
        from x cross join lateral ripresa.metric_items(x.kind, x.from_state, x.to_state, x.op, x.cause, x.ms, x.n) as it
        group by x.queue, it.k
      )
      select (select count(*) from x)::int,
        array(select row(g.queue, g.task, g.version, g.sc, g.re, g.he, g.ru, g.wa, g.qu,
                         case when g.version = 0 then coalesce((select jsonb_object_agg(i.k, i.v) from i where i.queue = g.queue), '{}') end
                     )::ripresa.metric_sum from g)
      into v_n, v_b;
      v_run.batches := v_run.batches + 1;
      if v_trace then
        v_tr := v_tr || jsonb_build_object('step', 'fold', 'rows', ripresa.metric_rows_written() - v_w, 'deltas', v_n,
          'passed', cardinality(v_seen) - cardinality(v_tids));
      end if;
      if v_n > 0 then
        v_folded := v_folded + v_n;
        -- The run's memory, compacted by key.
        v_mem := array(
          with m as (
            select * from unnest(v_mem) union all select * from unnest(v_b)
          ), t as (
            select e.queue, jsonb_object_agg(e.k, e.v) as t
            from (select m.queue, j.key as k, sum(j.value::bigint)::bigint as v
                  from m cross join lateral jsonb_each(m.t) as j where m.version = 0
                  group by m.queue, j.key) as e
            group by e.queue
          )
          select row(g.queue, g.task, g.version, g.sc, g.re, g.he, g.ru, g.wa, g.qu,
                     case when g.version = 0 then coalesce(t.t, '{}') end)::ripresa.metric_sum
          from (select m.queue, m.task, m.version, sum(m.scheduled)::bigint as sc, sum(m.ready)::bigint as re,
                       sum(m.held)::bigint as he, sum(m.running)::bigint as ru, sum(m.waiting)::bigint as wa,
                       sum(m.quarantined)::bigint as qu
                from m group by m.queue, m.task, m.version) as g
          left join t on t.queue = g.queue and g.version = 0);
      end if;
      if not v_full and cardinality(v_seen) < 495 then
        v_done := true;
        exit;
      end if;
    end loop;

    -- The flush, once a run: each key's new cumulative pending row under the round's next batch
    -- number, the row it supersedes deleted by the tid its probe returned, or on the key's first
    -- appearance its directory row; 248 keys a batch, whatever the budget (the run owes it).
    if cardinality(v_mem) > 0 then
      f.batch := f.batch + 1;
      v_t := clock_timestamp();
      v_i := 1;
      while v_i <= cardinality(v_mem) loop
        if v_trace then v_w := ripresa.metric_rows_written(); end if;
        with k as (
          select * from unnest(v_mem[v_i:v_i + 247]) as m
        ), o as (
          select k.queue, k.task, k.version, p.tid,
            k.scheduled + coalesce(p.scheduled, 0) as sc, k.ready + coalesce(p.ready, 0) as re,
            k.held + coalesce(p.held, 0) as he, k.running + coalesce(p.running, 0) as ru,
            k.waiting + coalesce(p.waiting, 0) as wa, k.quarantined + coalesce(p.quarantined, 0) as qu,
            case when k.version = 0 then coalesce(ripresa.metric_tadd(p.t, k.t), '{}') end as t
          from k left join lateral (
            select pp.ctid as tid, pp.scheduled, pp.ready, pp.held, pp.running, pp.waiting, pp.quarantined, pp.t
            from ripresa.metric_pending as pp
            where pp.round = f.round and pp.queue = k.queue and pp.task = k.task and pp.version = k.version
            order by pp.batch desc
            limit 1 offset 0) as p on true
        ), ins as (
          insert into ripresa.metric_pending (round, queue, task, version, batch, scheduled, ready, held, running,
                                              waiting, quarantined, t)
          select f.round, o.queue, o.task, o.version, f.batch, o.sc, o.re, o.he, o.ru, o.wa, o.qu, o.t from o
          returning 1
        ), del as (
          delete from ripresa.metric_pending as pp where pp.ctid = any (array(select o.tid from o where o.tid is not null))
          returning 1
        ), dir as (
          insert into ripresa.metric_key_dir (queue, task, version)
          select o.queue, o.task, o.version from o where o.tid is null and o.version > 0
          on conflict do nothing
          returning 1
        )
        select (select count(*) from ins)::int, (select count(*) from del)::int, (select count(*) from dir)::int
        into v_k, v_d, v_r;
        v_run.batches := v_run.batches + 1;
        if v_trace then
          v_tr := v_tr || jsonb_build_object('step', 'flush', 'rows', ripresa.metric_rows_written() - v_w, 'keys', v_k);
        end if;
        v_i := v_i + 248;
      end loop;
      v_flushed := cardinality(v_mem);
      -- The flush's cost a key, a running average the next runs' estimates use.
      f.flush_ms_key := 0.8 * f.flush_ms_key
        + 0.2 * (extract(epoch from clock_timestamp() - v_t) * 1000 / v_flushed);
    end if;
    if v_done then
      f.phase := 'a';
      f.a_queue := '';
      f.a_task := '';
      f.a_version := -1;
    end if;
  end if;

  if f.phase = 'a' then
    loop
      exit when v_run.batches > 0 and clock_timestamp() >= p_budget_end;
      if v_trace then v_w := ripresa.metric_rows_written(); end if;
      with p as (
        select pp.ctid as tid, pp.queue, pp.task, pp.version, pp.scheduled, pp.ready, pp.held, pp.running,
               pp.waiting, pp.quarantined, pp.t
        from ripresa.metric_pending as pp
        where pp.round = f.round and (pp.queue, pp.task, pp.version) > (f.a_queue, f.a_task, f.a_version)
        order by pp.round, pp.queue, pp.task, pp.version, pp.batch desc
        limit 165
      ), q as (
        select p.*, c1.scheduled as c_sc, c1.ready as c_re, c1.held as c_he, c1.running as c_ru,
               c1.waiting as c_wa, c1.quarantined as c_qu, c1.t as c_t, c0.tid as c0
        from p
        left join lateral (
          select c.gen, c.scheduled, c.ready, c.held, c.running, c.waiting, c.quarantined, c.t
          from ripresa.metric_queue_cut as c where c.queue = p.queue
          order by c.gen desc limit 1 offset 0) as c1 on true
        left join lateral (
          select c.ctid as tid from ripresa.metric_queue_cut as c where c.queue = p.queue and c.gen < c1.gen
          order by c.gen desc limit 1 offset 0) as c0 on true
        where p.version = 0
      ), k as (
        select p.*, c1.scheduled as c_sc, c1.ready as c_re, c1.held as c_he, c1.running as c_ru,
               c1.waiting as c_wa, c1.quarantined as c_qu, c0.tid as c0
        from p
        left join lateral (
          select c.gen, c.scheduled, c.ready, c.held, c.running, c.waiting, c.quarantined
          from ripresa.metric_key_cut as c where c.queue = p.queue and c.task = p.task and c.version = p.version
          order by c.gen desc limit 1 offset 0) as c1 on true
        left join lateral (
          select c.ctid as tid from ripresa.metric_key_cut as c
          where c.queue = p.queue and c.task = p.task and c.version = p.version and c.gen < c1.gen
          order by c.gen desc limit 1 offset 0) as c0 on true
        where p.version > 0
      ), iq as (
        insert into ripresa.metric_queue_cut (queue, gen, scheduled, ready, held, running, waiting, quarantined, t)
        select q.queue, f.round, q.scheduled + coalesce(q.c_sc, 0), q.ready + coalesce(q.c_re, 0),
               q.held + coalesce(q.c_he, 0), q.running + coalesce(q.c_ru, 0), q.waiting + coalesce(q.c_wa, 0),
               q.quarantined + coalesce(q.c_qu, 0), coalesce(ripresa.metric_tadd(q.c_t, q.t), '{}')
        from q
        returning 1
      ), ik as (
        insert into ripresa.metric_key_cut (queue, task, version, gen, scheduled, ready, held, running, waiting, quarantined)
        select k.queue, k.task, k.version, f.round, k.scheduled + coalesce(k.c_sc, 0), k.ready + coalesce(k.c_re, 0),
               k.held + coalesce(k.c_he, 0), k.running + coalesce(k.c_ru, 0), k.waiting + coalesce(k.c_wa, 0),
               k.quarantined + coalesce(k.c_qu, 0)
        from k
        returning 1
      ), dp as (
        delete from ripresa.metric_pending as pp where pp.ctid = any (array(select p.tid from p)) returning 1
      ), dq as (
        delete from ripresa.metric_queue_cut as c where c.ctid = any (array(select q.c0 from q where q.c0 is not null))
        returning 1
      ), dk as (
        delete from ripresa.metric_key_cut as c where c.ctid = any (array(select k.c0 from k where k.c0 is not null))
        returning 1
      ), l as (
        select p.queue, p.task, p.version from p order by p.queue desc, p.task desc, p.version desc limit 1
      )
      select (select count(*) from p)::int, l.queue, l.task, l.version
      into v_n, v_aq, v_at, v_av
      from (select (select count(*) from iq) + (select count(*) from ik) + (select count(*) from dp)
                   + (select count(*) from dq) + (select count(*) from dk) as w) as one
      left join l on true;
      v_run.batches := v_run.batches + 1;
      v_applied := v_applied + v_n;
      if v_n > 0 then
        f.a_queue := v_aq;
        f.a_task := v_at;
        f.a_version := v_av;
      end if;
      if v_n < 165 then
        -- Publish, with the last apply batch: the generation, the seal's time and the mark.
        insert into ripresa.metric_published (gen, as_of, low)
        values (f.round, f.seal_at, greatest(v_low, coalesce(f.next_low, v_low)));
        delete from ripresa.metric_published as pb where pb.gen = f.round - 10;
        v_published := f.round;
        f.round := f.round + 1;
        f.phase := 's';
        f.snap := null;
        f.seal_max := null;
        f.seal_xid := null;
        f.seal_at := null;
        f.passed := null;
        f.next_low := null;
        f.batch := 0;
        f.a_queue := null;
        f.a_task := null;
        f.a_version := null;
      end if;
      if v_trace then
        v_tr := v_tr || jsonb_build_object('step', case when v_published is null then 'apply' else 'publish' end,
          'rows', ripresa.metric_rows_written() - v_w, 'keys', v_n);
      end if;
      -- One publication a run.
      exit when v_published is not null;
    end loop;
  end if;

  -- The run's state, written once, with the mark.
  update ripresa.metric_fold as m set
    round = f.round, phase = f.phase, snap = f.snap, seal_max = f.seal_max, seal_xid = f.seal_xid,
    seal_at = f.seal_at, passed = f.passed, next_low = f.next_low, h_last = f.h_last, h_run = f.h_run,
    batch = f.batch, a_queue = f.a_queue, a_task = f.a_task, a_version = f.a_version,
    flush_ms_key = f.flush_ms_key, run_xid = pg_current_xact_id()
  where m.id = true;
  v_run.counts := jsonb_build_object('folded', v_folded);
  v_run.more := f.phase <> 's';
  return ripresa.tick_report(v_run, case when f.phase <> 's' then p_now end,
    jsonb_build_object('flushed', v_flushed, 'applied', v_applied, 'published', v_published, 'round', f.round)
    || case when v_trace then jsonb_build_object('trace', v_tr) else '{}' end);
end $$;
