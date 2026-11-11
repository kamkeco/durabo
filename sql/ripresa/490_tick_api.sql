-- tick, the public function: runs every job once (contract section 8).

-- Puts a job's report under its name; a skipped job also joins the report's skipped list.
create function ripresa.tick_add(p_report jsonb, p_job text, p_result jsonb) returns jsonb
language sql immutable
as $$
  select p_report || jsonb_build_object(p_job, p_result)
    || case when p_result -> 'skipped' = 'true'::jsonb
         then jsonb_build_object('skipped', coalesce(p_report -> 'skipped', '[]') || to_jsonb(p_job))
         else '{}'::jsonb end
$$;

-- The jobs tick runs that open exception scopes, in order: a new job adds its name here and its
-- line below, so the jobs before it leave it its share. A job that opens no scope (metrics, E18)
-- has its line only: its name would take a minimum share from every job before it.
create function ripresa.tick_jobs() returns text[]
language sql immutable
as $$ select array['running', 'promote', 'schedules', 'deadlines', 'waits', 'cascade', 'flow', 'history', 'retention', 'buckets'] $$;

-- Exception scopes every job is sure of in each tick, whatever the jobs before it used.
create function ripresa.tick_min_share() returns int
language sql immutable
as $$ select 4 $$;

-- The exception scopes the next job may open: what the jobs so far left of the tick's one budget
-- (tick_max_subxacts, rule a), less the minimum share of each job of tick_jobs() still to come
-- after it, so running and promote can't exhaust the jobs after them (no job starves).
create function ripresa.tick_subxacts_left(p_report jsonb) returns int
language plpgsql immutable
as $$
begin
  return greatest(0, ripresa.tick_max_subxacts()
    - coalesce((select sum((j.value ->> 'subxacts')::int) from jsonb_each(p_report) as j
                where jsonb_typeof(j.value) = 'object'), 0)::int
    - ripresa.tick_min_share() * greatest(0, (select count(*) from unnest(ripresa.tick_jobs()) as n(name)
                                              where not p_report ? n.name)::int - 1));
end $$;

-- Runs every maintenance job once, for about p_max_ms (1 to 60,000) of work in all, and returns
-- when the next item falls due (never before now; NULL when nothing is pending) and a report of
-- what each job did. Concurrent callers skip the jobs another caller is running.
create function ripresa_v1.tick(p_worker_id uuid default null, p_max_ms int default 100)
returns table (next_due_at timestamptz, report jsonb)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
-- Due work is found with index probes whatever the statistics say (contract section 8).
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
as $$
#variable_conflict use_column
declare
  v_now timestamptz := ripresa.now();
  v_end timestamptz;
  v_report jsonb := '{"skipped": []}';
  v_next timestamptz;
begin
  perform ripresa.check_int('max_ms', p_max_ms, 1, 60000);
  -- The move's settings (history_move_out, 070_history.sql) are the engine's inside tick: a
  -- caller's own reach none of the jobs' moves, whose slices tick_next hands their reservation.
  perform set_config('ripresa.move_allowance', '', true), set_config('ripresa.move_hold', '', true),
    set_config('ripresa.move_nowait', '', true);
  -- The budget is real elapsed time: it bounds tick's own work, and no task logic depends on it.
  v_end := clock_timestamp() + p_max_ms * interval '1 millisecond';
  -- E17's seal (P2, step 2; 440_tick_buckets.sql) first, before any job writes: xact_barrier
  -- takes its horizon in a READ COMMITTED transaction holding no xid. In any other tick it seals
  -- nothing and its report says why; the next autocommit tick does it.
  v_report := v_report || jsonb_build_object('seal', ripresa.tick_seal(v_now));

  -- The jobs, one line each; a new job adds its line here (contract section 8). A job runs after
  -- every job that can give it work, so its report's next_due_at is final: running schedules
  -- retries for promote, every job can finish tasks for retention, and E06's waits and cascade
  -- (530_wait_jobs.sql) run after the jobs that finish tasks, before retention: the cascade
  -- cancels what a final parent leaves open, the waits job hands it abandoned children.
  v_report := ripresa.tick_add(v_report, 'running',
    ripresa.tick_running(v_now, v_end, ripresa.tick_subxacts_left(v_report)));
  v_report := ripresa.tick_add(v_report, 'promote',
    ripresa.tick_promote(v_now, v_end, ripresa.tick_subxacts_left(v_report)));
  v_report := ripresa.tick_add(v_report, 'schedules',
    ripresa.tick_schedules(v_now, v_end, ripresa.tick_subxacts_left(v_report)));
  v_report := ripresa.tick_add(v_report, 'deadlines',
    ripresa.tick_deadlines(v_now, v_end, ripresa.tick_subxacts_left(v_report)));
  v_report := ripresa.tick_add(v_report, 'waits',
    ripresa.tick_waits(v_now, v_end, ripresa.tick_subxacts_left(v_report)));
  v_report := ripresa.tick_add(v_report, 'cascade',
    ripresa.tick_cascade(v_now, v_end, ripresa.tick_subxacts_left(v_report)));
  v_report := ripresa.tick_add(v_report, 'flow',
    ripresa.tick_flow(v_now, v_end, ripresa.tick_subxacts_left(v_report)));
  -- E17's history job (72, 445_tick_history.sql): the history final transitions left pending,
  -- into their buckets, after every job that finishes tasks.
  v_report := ripresa.tick_add(v_report, 'history',
    ripresa.tick_history(v_now, v_end, ripresa.tick_subxacts_left(v_report)));
  v_report := ripresa.tick_add(v_report, 'retention',
    ripresa.tick_retention(v_now, v_end, ripresa.tick_subxacts_left(v_report)));
  -- E17's bucket job (73, 440_tick_buckets.sql): closes the buckets whose end has passed and creates
  -- buckets ahead within the cap, each attach in a scope of its own (in tick_jobs(), rule a).
  v_report := ripresa.tick_add(v_report, 'buckets',
    ripresa.tick_buckets(v_now, v_end, ripresa.tick_subxacts_left(v_report)));
  -- E18's metrics job (901_metrics_fold.sql) opens no scope, so it isn't in tick_jobs().
  v_report := ripresa.tick_add(v_report, 'metrics',
    ripresa.tick_metrics(v_now, v_end, ripresa.tick_subxacts_left(v_report)));
  -- E22's stream_watches job (job 100, 450_tick_agents.sql) opens none either.
  v_report := ripresa.tick_add(v_report, 'stream_watches',
    ripresa.tick_stream_watches(v_now, v_end, ripresa.tick_subxacts_left(v_report)));
  -- E11's drain signal (855_drains.sql), after the jobs: two reads, and no scope or wait.
  perform ripresa.catch_up_drain_signal();

  -- The earliest next item of the jobs that ran; now when one stopped with work left.
  select case when bool_or(coalesce((j.value ->> 'more')::boolean, false)) then v_now
              else min((j.value ->> 'next_due_at')::timestamptz) end
  into v_next
  from jsonb_each(v_report) as j
  where jsonb_typeof(j.value) = 'object';
  if v_next is not null then
    v_next := greatest(v_next, v_now);
  end if;
  next_due_at := v_next;
  report := v_report || jsonb_build_object('now', ripresa.iso(v_now),
    'due_in_ms', case when v_next is not null then ripresa.ms_between(v_now, v_next) end);
  return next;
end $$;
