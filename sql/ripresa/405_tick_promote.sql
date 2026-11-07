-- Job 1, promote: due scheduled tasks become ready (T02). The template for every job: copy it and
-- change the job number, the selectors, the related rows taken (tick_lock_related), the rows a
-- batch may select (tick_batch_size() over the rows each touches) and the statement. Like claim, a
-- job plans its statements once per session (force_generic_plan, which applies to the runner's
-- functions it calls too): with custom plans, which tick's planner settings make look cheaper, it
-- planned them all again on every call, and an idle tick paid for that planning.

-- promote's set-based statement for one slice of a batch. A row's outcome never depends on the
-- other rows of the slice, so halving finds a bad row. Each task read by its id, its filters in a
-- scalar subquery (rule g): beside t.id = any (p_ids), filters the planner can match against the
-- predicates of tasks_scheduled and tasks_listed make those indexes candidates, which statistics
-- taken before any task was scheduled cost as empty, and a scan of either reads every scheduled
-- task. A probe of each id before the write (retention_rows) would read every row twice.
create function ripresa.promote_rows(p_ids uuid[], p_now timestamptz) returns int
language plpgsql
as $$
declare
  v_n int;
begin
  update ripresa.tasks as t set state = 'ready', entered_by = ripresa.entered_code('promote'), entered_at = p_now
  where t.id = any (p_ids) and (select t.state = 'scheduled' and t.run_at <= p_now);
  get diagnostics v_n = row_count;
  return v_n;
end $$;

-- When promote's next item falls due: the head of tasks_scheduled past the rows it deferred, or
-- the earliest of those. Each row passed over is a probe of tick_deferrals by its key (rule g).
create function ripresa.promote_next_due(p_now timestamptz, p_clear boolean default false) returns timestamptz
language plpgsql stable
as $$
begin
  return least(
    (select t.run_at from ripresa.tasks as t
     where t.state = 'scheduled'
       and (p_clear or (select d.task_id from ripresa.tick_deferrals as d where d.job = 1 and d.task_id = t.id) is null)
     order by t.run_at, t.id limit 1),
    case when not p_clear then ripresa.tick_deferred_next(1) end);
end $$;

create function ripresa.tick_promote(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
set plan_cache_mode = force_generic_plan
as $$
declare
  v_run ripresa.tick_run := ripresa.tick_start(1, 'promote', p_subxacts, true, p_now, '{"promoted": 0}');
  v_items ripresa.tick_item[];
  v_ids uuid[];
  v_after_due timestamptz := '-infinity';
  v_after_id uuid := '00000000-0000-0000-0000-000000000000';
  -- Whether the job has deferred rows, which its selector must pass over.
  v_clear boolean := ripresa.tick_deferred_next(1) is null;
  v_pass int := 0;
begin
  if not ripresa.tick_lock(1) then
    return ripresa.tick_skipped(ripresa.promote_next_due(p_now));
  end if;
  loop
    if v_pass = 0 then
      -- First, the rows it deferred that are due again (rule d).
      v_ids := case when v_clear then '{}' else ripresa.tick_deferred_due(1, p_now, 500) end;
      v_items := array(select row(t.run_at, t.id, null)::ripresa.tick_item from ripresa.tasks as t
                       where t.id = any (v_ids) order by t.id for no key update skip locked);
    else
      -- The first batch always runs, so every job gets its share of a tick (490_tick_api.sql).
      if v_pass > 1 and clock_timestamp() >= p_budget_end then
        v_run.more := true;
        exit;
      end if;
      -- The next batch: an index probe on tasks_scheduled after the previous batch's key, past
      -- the deferred rows (a probe of each), without waiting for a row another transaction holds.
      v_items := array(
        select row(t.run_at, t.id, null)::ripresa.tick_item from ripresa.tasks as t
        where t.state = 'scheduled' and t.run_at <= p_now
          and (t.run_at, t.id) > (v_after_due, v_after_id)
          and (v_clear or (select d.task_id from ripresa.tick_deferrals as d
                           where d.job = 1 and d.task_id = t.id) is null)
        order by t.run_at, t.id
        limit 500
        for no key update skip locked);
      exit when cardinality(v_items) = 0;
      v_after_due := (v_items[cardinality(v_items)]).due;
      v_after_id := (v_items[cardinality(v_items)]).id;
    end if;
    v_pass := v_pass + 1;
    continue when cardinality(v_items) = 0;
    -- A promotion touches only the task row: nothing related to take (tick_lock_related).
    v_run := ripresa.tick_batch(v_run, array(select i.id from unnest(v_items) as i),
      (select min(i.due) from unnest(v_items) as i), v_pass = 1);
    loop
      v_run := ripresa.tick_next(v_run);
      exit when v_run.lo is null;
      begin
        v_run := ripresa.tick_ok(v_run, jsonb_build_object('promoted',
          ripresa.promote_rows(v_run.ids[v_run.lo:v_run.hi], v_run.at)));
      exception
        when serialization_failure or deadlock_detected then raise;
        when others then
          if ripresa.tick_error_kind(sqlstate) = 'fatal' then raise; end if;
          v_run := ripresa.tick_failed(v_run, sqlstate, sqlerrm);
      end;
    end loop;
    exit when v_run.more or (v_pass > 1 and cardinality(v_items) < 500);
  end loop;
  return ripresa.tick_report(v_run, ripresa.promote_next_due(p_now, v_clear and v_run.deferred + v_run.locked = 0), null);
end $$;
