-- Job 72, history (E17, P3; docs/design/upgrades-and-history.md, "P3. History that moves after the
-- final transition"): a finished task whose history went over its final transition's bound (1 MiB
-- or 500 rows, history_move_out) left the rest in the live tables, pending, with its row in
-- ripresa.history_moves naming its bucket. This job moves that rest into the bucket's twins, oldest
-- first in each member's order, a task a batch, at most 500 rows (history_move_rows_max, the bound
-- inclusive) and 8 MiB (eight of history_members_out's 1 MiB steps) a batch, each batch under the
-- finished row's lock (FOR UPDATE SKIP LOCKED: Resume and the row-delete cursor take the same lock,
-- so nothing is split), and clears history_pending and the task's history_moves row with the last.
-- It never moves a task whose deletion has begun (deleting: the cursor deletes its rows wherever
-- they are), which stays pending, its bucket pinned, until the cursor has deleted them. At READ
-- COMMITTED only (P3): skipped, and the report says why, at the other levels. Its statements probe
-- rows by key (rule g); 405_tick_promote.sql is the template. Nothing is quarantined: a task that
-- raises is reported and deferred (rule d).

-- The most a batch moves: 8 MiB, as eight of the move's 1 MiB steps (history_move_bytes).
create function ripresa.history_job_steps() returns int
language sql immutable
as $$ select 8 $$;

-- One batch of task p_id: its pending rows into its bucket, within the batch's bounds, under the
-- finished row's lock its caller took. Returns {"moved": rows, "done": 1 when nothing is left}.
-- A task no longer pending (Resume or the cursor got there first) or being deleted moves nothing.
create function ripresa.history_job_rows(p_id uuid) returns jsonb
language plpgsql
as $$
declare
  v_f record;
  v_rows int := ripresa.history_move_rows_max();
  v_moved int := 0;
  v_pending boolean := true;
  v_step int := 0;
  v_out record;
begin
  select f.id, f.bucket_at, f.history_pending, f.deleting into v_f from ripresa.finished as f where f.id = p_id;
  if v_f.id is null or not v_f.history_pending or v_f.deleting then
    return '{"moved": 0, "done": 0}';
  end if;
  -- The live history's deletes pass the retention guard by the move's marker, as the final
  -- transition's do; never waiting on a row another transaction holds (rule c).
  perform ripresa.history_moving(p_id, v_f.bucket_at), set_config('ripresa.move_nowait', 'on', true);
  while v_pending and v_rows > 0 and v_step < ripresa.history_job_steps() loop
    select o.o_moved, o.o_pending into v_out from ripresa.history_members_out(p_id, v_f.bucket_at, v_rows) as o;
    v_step := v_step + 1;
    v_moved := v_moved + v_out.o_moved;
    v_rows := v_rows - v_out.o_moved;
    v_pending := v_out.o_pending;
    -- A row held elsewhere: nothing moved, the rest waits for a later batch.
    exit when v_out.o_moved = 0;
  end loop;
  perform ripresa.history_moving(null, null), set_config('ripresa.move_nowait', '', true);
  if not v_pending then
    update ripresa.finished as f set history_pending = false where f.id = p_id;
    -- A keep-move under way keeps the row (from_bucket, 440_tick_buckets.sql): only its pending
    -- part is done.
    delete from ripresa.history_moves as m where m.task_id = p_id and m.from_bucket is null;
    update ripresa.history_moves as m set bucket = null where m.task_id = p_id and m.from_bucket is not null;
  end if;
  return jsonb_build_object('moved', v_moved, 'done', case when v_pending then 0 else 1 end);
end $$;

-- The next pending task job 72 may move, after p_after in history_moves' key, read by the primary
-- key, each row's finished row probed by its id (rule g); a task being deleted or no longer pending
-- is passed over. Deferred rows are passed over unless p_clear.
create function ripresa.history_job_next(p_after uuid, p_clear boolean) returns uuid
language plpgsql stable
as $$
begin
  return (select m.task_id from ripresa.history_moves as m
          where m.task_id > p_after and m.bucket is not null
            and (select f.history_pending and not f.deleting from ripresa.finished as f where f.id = m.task_id)
            and (p_clear or (select d.task_id from ripresa.tick_deferrals as d where d.job = 72 and d.task_id = m.task_id) is null)
          order by m.task_id limit 1);
end $$;

-- When job 72's next item falls due: now while a pending task it may move is among the first 20
-- rows of history_moves, else its earliest deferred row; a task being deleted is the cursor's
-- (430_tick_retention.sql), whose own report says when it is due.
create function ripresa.history_job_next_due(p_now timestamptz, p_clear boolean default false) returns timestamptz
language plpgsql stable
as $$
begin
  return least(
    (select p_now from (select m.task_id from ripresa.history_moves as m where m.bucket is not null
                        order by m.task_id limit 20) as m
     where (select f.history_pending and not f.deleting from ripresa.finished as f where f.id = m.task_id)
       and (p_clear or (select d.task_id from ripresa.tick_deferrals as d where d.job = 72 and d.task_id = m.task_id) is null)
     limit 1),
    case when not p_clear then ripresa.tick_deferred_next(72) end);
end $$;

create function ripresa.tick_history(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
set plan_cache_mode = force_generic_plan
as $$
declare
  v_run ripresa.tick_run := ripresa.tick_start(72, 'history', p_subxacts, false, p_now, '{"moved": 0}');
  v_done int := 0;
  v_prev uuid;
  v_clear boolean := ripresa.tick_deferred_next(72) is null;
  v_ids uuid[];
  v_id uuid;
  v_after uuid := '00000000-0000-0000-0000-000000000000';
  v_pass int := 0;
  v_r jsonb;
begin
  if current_setting('transaction_isolation') <> 'read committed' then
    return ripresa.tick_skipped(ripresa.history_job_next_due(p_now))
      || jsonb_build_object('reason', 'job 72 runs at READ COMMITTED only');
  end if;
  if not ripresa.tick_lock(72) then
    return ripresa.tick_skipped(ripresa.history_job_next_due(p_now));
  end if;
  loop
    if v_pass = 0 then
      -- First, the tasks it deferred that are due again (rule d), one batch each.
      v_ids := case when v_clear then '{}' else ripresa.tick_deferred_due(72, p_now, 20) end;
    else
      v_id := ripresa.history_job_next(v_after, v_clear);
      exit when v_id is null;
      v_prev := v_after;
      v_after := v_id;
      v_ids := array[v_id];
    end if;
    v_pass := v_pass + 1;
    foreach v_id in array v_ids loop
      -- The first batch always runs, so the job gets its share of a tick (490_tick_api.sql).
      if v_run.batches > 0 and clock_timestamp() >= p_budget_end then
        v_run.more := true;
        exit;
      end if;
      -- The finished row's lock, without waiting (rule c); a task held elsewhere is passed over.
      if (select f.id from ripresa.finished as f where f.id = v_id for update skip locked) is null then
        if (select f.id from ripresa.finished as f where f.id = v_id) is not null then
          v_run.locked := v_run.locked + 1;
          perform ripresa.tick_defer(72, array[v_id], p_now, 1000, false, 'locked', null, null);
        elsif v_pass = 1 then
          perform ripresa.tick_undefer(72, array[v_id]);
        end if;
        continue;
      end if;
      v_run := ripresa.tick_batch(v_run, array[v_id], p_now, v_pass = 1);
      loop
        v_run := ripresa.tick_next(v_run);
        exit when v_run.lo is null;
        begin
          v_r := ripresa.history_job_rows(v_run.ids[v_run.lo]);
          v_run := ripresa.tick_ok(v_run, jsonb_build_object('moved', (v_r ->> 'moved')::int));
          v_done := v_done + (v_r ->> 'done')::int;
          -- A task with rows left after a batch that moved some: its next batch comes next.
          if v_pass > 1 and (v_r ->> 'done')::int = 0 and (v_r ->> 'moved')::int > 0 then
            v_after := v_prev;
          end if;
        exception
          when serialization_failure or deadlock_detected then raise;
          when others then
            if ripresa.tick_error_kind(sqlstate) = 'fatal' then raise; end if;
            v_run := ripresa.tick_failed(v_run, sqlstate, sqlerrm);
        end;
      end loop;
      exit when v_run.more;
    end loop;
    exit when v_run.more;
  end loop;
  return ripresa.tick_report(v_run, ripresa.history_job_next_due(p_now, v_clear and v_run.deferred + v_run.locked = 0),
    jsonb_build_object('tasks_done', v_done));
end $$;
