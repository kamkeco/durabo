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
    state = 'failed', finished_at = p_now,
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

-- When deadlines' next item falls due: the head of tasks_pending_deadline.
create function ripresa.deadlines_next_due() returns timestamptz
language sql stable
as $$
  select least(t.start_deadline_at, t.total_deadline_at)
  from ripresa.tasks as t
  where t.state in ('scheduled', 'ready', 'held', 'waiting')
    and (t.start_deadline_at is not null or t.total_deadline_at is not null)
  order by least(t.start_deadline_at, t.total_deadline_at), t.id
  limit 1
$$;

create function ripresa.tick_deadlines(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
as $$
declare
  v_started timestamptz := clock_timestamp();
  v_items ripresa.tick_item[];
  v_at timestamptz;
  v_ids uuid[];
  v_n int;
  v_after_due timestamptz := '-infinity';
  v_after_id uuid := '00000000-0000-0000-0000-000000000000';
  v_oldest timestamptz;
  v_next timestamptz;
  v_todo int[];
  v_lo int;
  v_hi int;
  v_processed int := 0;
  v_quarantined int := 0;
  v_errors int := 0;
  v_batches int := 0;
  v_split int := 0;
  v_subxacts int := 0;
  v_more boolean := false;
begin
  if not ripresa.tick_lock(3) then
    return ripresa.tick_skipped(ripresa.deadlines_next_due());
  end if;
  loop
    v_items := array(
      select row(least(t.start_deadline_at, t.total_deadline_at), t.id, null)::ripresa.tick_item
      from ripresa.tasks as t
      where t.state in ('scheduled', 'ready', 'held', 'waiting')
        and (t.start_deadline_at is not null or t.total_deadline_at is not null)
        and least(t.start_deadline_at, t.total_deadline_at) <= p_now
        and (least(t.start_deadline_at, t.total_deadline_at), t.id) > (v_after_due, v_after_id)
      order by least(t.start_deadline_at, t.total_deadline_at), t.id
      limit 500
      for no key update skip locked);
    v_n := cardinality(v_items);
    exit when v_n = 0;
    v_ids := array(select i.id from unnest(v_items) as i);
    v_oldest := coalesce(v_oldest, (v_items[1]).due);
    v_after_due := (v_items[v_n]).due;
    v_after_id := (v_items[v_n]).id;
    v_at := ripresa.fence_now();

    v_todo := array[1, v_n];
    while cardinality(v_todo) > 0 loop
      if v_subxacts >= p_subxacts then
        v_more := true;
        exit;
      end if;
      v_lo := v_todo[cardinality(v_todo) - 1];
      v_hi := v_todo[cardinality(v_todo)];
      v_todo := v_todo[1:cardinality(v_todo) - 2];
      v_subxacts := v_subxacts + 1;
      v_batches := v_batches + 1;
      begin
        v_processed := v_processed + ripresa.deadline_rows(v_ids[v_lo:v_hi], v_at);
      exception when others then
        if v_lo = v_hi then
          v_subxacts := v_subxacts + 1;
          if ripresa.quarantine_row(v_ids[v_lo], 'deadlines', sqlstate, sqlerrm, p_now) then
            v_quarantined := v_quarantined + 1;
          else
            v_errors := v_errors + 1;
          end if;
        else
          if v_lo = 1 and v_hi = v_n then
            v_split := v_split + 1;
          end if;
          v_todo := v_todo || array[(v_lo + v_hi) / 2 + 1, v_hi, v_lo, (v_lo + v_hi) / 2];
        end if;
      end;
    end loop;
    exit when v_more or v_n < 500;
    if clock_timestamp() >= p_budget_end then
      v_more := true;
      exit;
    end if;
  end loop;

  v_next := ripresa.deadlines_next_due();
  return ripresa.tick_job_report(v_started, p_now, v_processed, v_quarantined, v_errors, v_oldest,
    v_next, v_more, v_batches, v_split, v_subxacts, jsonb_build_object('failed', v_processed));
end $$;
