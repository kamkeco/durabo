-- Job 3, deadlines: tasks that aren't running and passed their start or total deadline fail
-- (T18). Due work comes from tasks_pending_deadline (050_tables.sql), in deadline order.

-- deadlines' set-based statement for one batch.
create function ripresa.deadline_rows(p_ids uuid[], p_now timestamptz) returns int
language plpgsql
as $$
declare
  v_n int;
begin
  update ripresa.tasks as t set
    state = 'failed', finished_at = p_now, entered_by = ripresa.entered_code('deadline'), entered_at = p_now,
    rate_admitted = false,
    expire_at = ripresa.add_ms(p_now, (select q.retention_ms from ripresa.queues as q where q.name = t.queue)),
    error = jsonb_build_object('type', 'deadline_exceeded',
      'deadline', case when t.total_deadline_at <= p_now then 'total' else 'start' end,
      'message', format('the task passed its %s deadline',
        case when t.total_deadline_at <= p_now then 'total' else 'start' end))
  where t.id = any (p_ids)
    and t.state in ('scheduled', 'ready', 'held', 'waiting')
    and least(t.start_deadline_at, t.total_deadline_at) <= p_now;
  get diagnostics v_n = row_count;
  return v_n;
end $$;

-- When deadlines' next item falls due: the head of tasks_pending_deadline past the rows it
-- deferred (a probe of each, rule g), or the earliest of those.
create function ripresa.deadlines_next_due(p_now timestamptz, p_clear boolean default false) returns timestamptz
language plpgsql stable
as $$
begin
  return least(
    (select least(t.start_deadline_at, t.total_deadline_at)
     from ripresa.tasks as t
     where t.state in ('scheduled', 'ready', 'held', 'waiting')
       and (t.start_deadline_at is not null or t.total_deadline_at is not null)
       and (p_clear or (select d.task_id from ripresa.tick_deferrals as d where d.job = 3 and d.task_id = t.id) is null)
     order by least(t.start_deadline_at, t.total_deadline_at), t.id
     limit 1),
    case when not p_clear then ripresa.tick_deferred_next(3) end);
end $$;

-- Job 3, deadlines (405_tick_promote.sql is the template). A batch selects at most 250 tasks, and
-- admits them by the rows their failures will write (tick_prefix, 400_tick.sql, rule f): two for
-- most (the task and its parent), more for a waiting task's wait, a parent's wait the failure
-- resolves with its records, or slots it frees, and its move (E17: the finished row, the live
-- row's delete, side rows and the history it moves); the rest, which this transaction holds, start
-- the next batch. One that alone writes more than a batch runs alone.
create function ripresa.tick_deadlines(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
set plan_cache_mode = force_generic_plan
as $$
declare
  v_run ripresa.tick_run := ripresa.tick_start(3, 'deadlines', p_subxacts, true, p_now, '{"failed": 0}');
  v_items ripresa.tick_item[];
  v_ids uuid[];
  v_after_due timestamptz := '-infinity';
  v_after_id uuid := '00000000-0000-0000-0000-000000000000';
  v_clear boolean := ripresa.tick_deferred_next(3) is null;
  v_pass int := 0;
  v_held uuid[];
  v_sel int;
  v_prefix record;
begin
  if not ripresa.tick_lock(3) then
    return ripresa.tick_skipped(ripresa.deadlines_next_due(p_now));
  end if;
  loop
    if v_pass = 0 then
      v_ids := case when v_clear then '{}' else ripresa.tick_deferred_due(3, p_now, 250) end;
      v_items := array(select row(least(t.start_deadline_at, t.total_deadline_at), t.id, null)::ripresa.tick_item
                       from ripresa.tasks as t
                       where t.id = any (v_ids) order by t.id for no key update skip locked);
    else
      if v_pass > 1 and clock_timestamp() >= p_budget_end then
        v_run.more := true;
        exit;
      end if;
      v_items := array(
        select row(least(t.start_deadline_at, t.total_deadline_at), t.id, null)::ripresa.tick_item
        from ripresa.tasks as t
        where t.state in ('scheduled', 'ready', 'held', 'waiting')
          and (t.start_deadline_at is not null or t.total_deadline_at is not null)
          and least(t.start_deadline_at, t.total_deadline_at) <= p_now
          and (least(t.start_deadline_at, t.total_deadline_at), t.id) > (v_after_due, v_after_id)
          and (v_clear or (select d.task_id from ripresa.tick_deferrals as d
                           where d.job = 3 and d.task_id = t.id) is null)
        order by least(t.start_deadline_at, t.total_deadline_at), t.id
        limit 250
        for no key update skip locked);
      exit when cardinality(v_items) = 0;
    end if;
    v_pass := v_pass + 1;
    continue when cardinality(v_items) = 0;
    -- A failed task's parent and the waits E06's trigger deletes too, without waiting (rule c),
    -- then the prefix within the batch's rows (rule f), a deferral's delete each in a batch of
    -- deferred rows; the rows after it are selected again, held already, by the next batch.
    v_held := ripresa.tick_lock_related(array(select i.id from unnest(v_items) as i), false, true);
    v_sel := cardinality(v_items);
    v_prefix := ripresa.tick_prefix(v_held, 'final', ripresa.tick_batch_size(),
      case when v_pass = 1 then 1 else 0 end, true);
    if cardinality(v_prefix.o_ids) < cardinality(v_held) then
      v_items := v_items[1:array_position(array(select i.id from unnest(v_items) as i),
                                          v_prefix.o_ids[cardinality(v_prefix.o_ids)])];
    end if;
    if v_pass > 1 then
      v_after_due := (v_items[cardinality(v_items)]).due;
      v_after_id := (v_items[cardinality(v_items)]).id;
    end if;
    v_run := ripresa.tick_batch(v_run, v_prefix.o_ids, (select min(i.due) from unnest(v_items) as i), v_pass = 1);
    -- What each failure's move may write of its history (rule f; history_move_out, 070_history.sql).
    v_run.moves := v_prefix.o_moves;
    v_run.locked := v_run.locked + cardinality(v_items) - cardinality(v_run.ids);
    loop
      v_run := ripresa.tick_next(v_run);
      exit when v_run.lo is null;
      begin
        v_run := ripresa.tick_ok(v_run, jsonb_build_object('failed',
          ripresa.deadline_rows(v_run.ids[v_run.lo:v_run.hi], v_run.at)));
      exception
        when serialization_failure or deadlock_detected then raise;
        when others then
          if ripresa.tick_error_kind(sqlstate) = 'fatal' then raise; end if;
          v_run := ripresa.tick_failed(v_run, sqlstate, sqlerrm);
      end;
    end loop;
    exit when v_run.more or (v_pass > 1 and v_sel < 250 and cardinality(v_items) = v_sel);
  end loop;
  return ripresa.tick_report(v_run, ripresa.deadlines_next_due(p_now, v_clear and v_run.deferred + v_run.locked = 0), null);
end $$;
