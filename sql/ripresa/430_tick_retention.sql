-- Job 4, retention (T22): finished tasks are deleted, with their attempts and checkpoints, once
-- their queue's retention_ms has passed since finished_at; their idempotency key stays reserved
-- for one more retention period. Then reservations that have run out are dropped. Costs one index
-- probe per queue when there is nothing to do.

-- Records a row a job could neither process nor quarantine (design rule 6), and warns.
create function ripresa.maintenance_error(
  p_job text, p_task_id uuid, p_sqlstate text, p_message text, p_now timestamptz)
returns void
language plpgsql
as $$
begin
  begin
    insert into ripresa.maintenance_errors (id, at, job, task_id, sqlstate, message)
    values (ripresa.uuidv7(), p_now, p_job, p_task_id, p_sqlstate, p_message);
  exception when others then
    null;
  end;
  raise warning 'ripresa: tick job % could not process task %: % (%)', p_job, p_task_id, p_message, p_sqlstate;
end $$;

-- retention's set-based statement for one batch of locked finished tasks.
create function ripresa.retention_rows(p_ids uuid[], p_now timestamptz) returns int
language plpgsql
as $$
declare
  v_n int;
begin
  update ripresa.idempotency_keys as k set expires_at = ripresa.add_ms(p_now, q.retention_ms)
  from ripresa.tasks as t
  join ripresa.queues as q on q.name = t.queue
  where t.id = any (p_ids) and t.idempotency_key is not null
    and k.queue = t.queue and k.key = t.idempotency_key and k.task_id = t.id;
  delete from ripresa.tasks as t
  where t.id = any (p_ids) and t.state in ('succeeded', 'failed', 'cancelled');
  get diagnostics v_n = row_count;
  return v_n;
end $$;

create function ripresa.tick_retention(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
as $$
declare
  v_started timestamptz := clock_timestamp();
  v_queue record;
  v_cutoff timestamptz;
  v_ids uuid[];
  v_finished timestamptz[];
  v_n int;
  v_after_at timestamptz;
  v_after_id uuid;
  v_oldest timestamptz;
  v_next timestamptz;
  v_head timestamptz;
  v_todo int[];
  v_lo int;
  v_hi int;
  v_processed int := 0;
  v_keys int := 0;
  v_errors int := 0;
  v_batches int := 0;
  v_split int := 0;
  v_subxacts int := 0;
  v_more boolean := false;
begin
  if not ripresa.tick_lock(4) then
    return ripresa.tick_skipped();
  end if;
  <<queues>>
  for v_queue in select q.name, q.retention_ms from ripresa.queues as q order by q.name loop
    -- A scalar cutoff, so it bounds the index scan.
    v_cutoff := ripresa.add_ms(p_now, -v_queue.retention_ms);
    v_after_at := '-infinity';
    v_after_id := '00000000-0000-0000-0000-000000000000';
    loop
      select coalesce(array_agg(s.id order by s.finished_at, s.id), '{}'),
             coalesce(array_agg(s.finished_at order by s.finished_at, s.id), '{}')
      into v_ids, v_finished
      from (select t.id, t.finished_at from ripresa.tasks as t
            where t.queue = v_queue.name and t.state in ('succeeded', 'failed', 'cancelled')
              and t.finished_at <= v_cutoff
              and (t.finished_at, t.id) > (v_after_at, v_after_id)
            order by t.finished_at, t.id
            limit 500
            for update skip locked) as s;
      v_n := cardinality(v_ids);
      exit when v_n = 0;
      v_oldest := least(v_oldest, ripresa.add_ms(v_finished[1], v_queue.retention_ms));
      v_after_at := v_finished[v_n];
      v_after_id := v_ids[v_n];

      v_todo := array[1, v_n];
      while cardinality(v_todo) > 0 loop
        if v_subxacts >= p_subxacts then
          v_more := true;
          exit queues;
        end if;
        v_lo := v_todo[cardinality(v_todo) - 1];
        v_hi := v_todo[cardinality(v_todo)];
        v_todo := v_todo[1:cardinality(v_todo) - 2];
        v_subxacts := v_subxacts + 1;
        v_batches := v_batches + 1;
        begin
          v_processed := v_processed + ripresa.retention_rows(v_ids[v_lo:v_hi], p_now);
        exception when others then
          if v_lo = v_hi then
            -- A finished row that can't be deleted stays and is reported; quarantining it would
            -- let resume run a finished task again.
            v_subxacts := v_subxacts + 1;
            perform ripresa.maintenance_error('retention', v_ids[v_lo], sqlstate, sqlerrm, p_now);
            v_errors := v_errors + 1;
          else
            if v_lo = 1 and v_hi = v_n then
              v_split := v_split + 1;
            end if;
            v_todo := v_todo || array[(v_lo + v_hi) / 2 + 1, v_hi, v_lo, (v_lo + v_hi) / 2];
          end if;
        end;
      end loop;
      exit when v_n < 500;
      if clock_timestamp() >= p_budget_end then
        v_more := true;
        exit queues;
      end if;
    end loop;
  end loop;

  -- Reservations whose task is gone and whose time ran out, at most 1,000 a call.
  delete from ripresa.idempotency_keys as k
  where k.ctid = any (array(
    select k2.ctid from ripresa.idempotency_keys as k2
    where k2.expires_at <= p_now
      and not exists (select 1 from ripresa.tasks as t where t.id = k2.task_id)
    order by k2.expires_at
    limit 1000));
  get diagnostics v_keys = row_count;
  if v_keys = 1000 then
    v_more := true;
  end if;

  -- The next due item: per queue, its oldest finished task, and the oldest reservation.
  for v_queue in select q.name, q.retention_ms from ripresa.queues as q loop
    select t.finished_at into v_head from ripresa.tasks as t
    where t.queue = v_queue.name and t.state in ('succeeded', 'failed', 'cancelled')
    order by t.finished_at, t.id limit 1;
    v_next := least(v_next, ripresa.add_ms(v_head, v_queue.retention_ms));
  end loop;
  select least(v_next, k.expires_at) into v_next from ripresa.idempotency_keys as k
  where k.expires_at is not null order by k.expires_at limit 1;
  return ripresa.tick_job_report(v_started, p_now, v_processed, 0, v_errors, v_oldest,
    v_next, v_more, v_batches, v_split, v_subxacts,
    jsonb_build_object('deleted', v_processed, 'keys_expired', v_keys));
end $$;
