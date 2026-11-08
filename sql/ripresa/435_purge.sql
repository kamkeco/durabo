-- purge (E17): an administrator deletes finished tasks before their time, through retention's own
-- statement (retention_rows, 430_tick_retention.sql), so that each task's idempotency key stays
-- reserved as long as if retention had deleted it at that moment: until greatest(deletion,
-- expire_at) plus the task's retention. Contract: "Upgrades and history (E17)", "Purging finished
-- tasks".

-- The rows of history (checkpoints, attempts, messages, recorded child results, and E22's log
-- entries, log directory rows, log counts, stream chunks and stream heads) that one purge
-- call reads and deletes at most, each row counting once. A task whose history doesn't fit what is
-- left of it, or whose fit only a read past it would tell, isn't deleted by the call: its expire_at
-- becomes now, and the retention job deletes it in batches.
create function ripresa.purge_row_budget() returns int
language sql immutable
as $$ select 10000 $$;

-- A task's rows of history, counted up to p_limit: probes by its id, each bounded (rule g).
create function ripresa.purge_history(p_task_id uuid, p_limit int) returns int
language plpgsql stable
as $$
declare
  v_n int;
begin
  v_n := (select count(*) from (select 1 from ripresa.checkpoints as c where c.task_id = p_task_id limit p_limit) as x);
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.attempts as a where a.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.messages as m where m.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.wait_results as r where r.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.log_entries as e where e.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.logs as g where g.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.log_counts as n where n.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.stream_chunks as s where s.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  if v_n < p_limit then
    v_n := v_n + (select count(*) from (select 1 from ripresa.stream_heads as h where h.task_id = p_task_id
                                        limit p_limit - v_n) as x);
  end if;
  return v_n;
end $$;

-- Deletes finished tasks now, with their history: at most 1,000 ids a call, with a reason of 1 to
-- 1,000 bytes. Each task and its reservation are taken without waiting, in id order. One row per
-- distinct id, in id order, with its status:
-- - purged: deleted, with its history, through retention's statement;
-- - scheduled: its history didn't fit what was left of the call's row budget (purge_row_budget),
--   every row the call reads counting, so it isn't deleted by the call: its expire_at becomes now
--   (at max_ts(), its finished_at), and the retention job deletes it in batches (its key's
--   reservation stays what it was: purge_expiry, 430_tick_retention.sql);
-- - kept: E06's keep rule keeps it (retention_keeps, asked holding its row);
-- - locked: another transaction holds the task or its reservation;
-- - not_finished or not_found.
-- Each task purged or scheduled gets one audit row, like cancel's: the caller, on_behalf_of (the
-- session's ripresa.on_behalf_of), and the reason, status, queue, task name and final state.
create function ripresa_v1.purge(p_task_ids uuid[], p_reason text)
returns table (task_id uuid, status text)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_ids uuid[];
  v_locked uuid[];
  v_found uuid[];
  v_final uuid[];
  v_kept uuid[];
  v_free uuid[];
  v_held uuid[];
  v_now timestamptz;
  v_left int := ripresa.purge_row_budget();
  v_room int := 0;
  v_n int;
  v_id uuid;
  v_fits uuid[] := '{}';
  v_late uuid[] := '{}';
  v_info jsonb;
begin
  if p_task_ids is null then
    perform ripresa.invalid('task_ids', 'must not be null');
  elsif cardinality(p_task_ids) > 1000 then
    perform ripresa.invalid('task_ids', 'at most 1000 ids a call');
  elsif exists (select 1 from unnest(p_task_ids) as i where i is null) then
    perform ripresa.invalid('task_ids', 'must not hold null');
  end if;
  perform ripresa.check_text('reason', p_reason, 1000);
  v_ids := array(select distinct i from unnest(p_task_ids) as i order by i);
  -- The tasks, taken without waiting; one that exists and wasn't taken another transaction holds.
  v_locked := array(select t.id from ripresa.tasks as t where t.id = any (v_ids) order by t.id for update skip locked);
  v_found := v_locked || array(select t.id from ripresa.tasks as t where t.id = any (v_ids) and t.id <> all (v_locked));
  -- The time of the deletion: the fence clock, read once the rows are locked (section 1).
  v_now := ripresa.fence_now();
  v_final := array(select t.id from ripresa.tasks as t
                   where t.id = any (v_locked) and t.state in ('succeeded', 'failed', 'cancelled') order by t.id);
  v_kept := array(select i from unnest(v_final) as i where ripresa.retention_keeps(i));
  v_free := array(select i from unnest(v_final) as i where i <> all (v_kept) order by i);
  -- Each task's own reservation, taken without waiting as retention takes it (retention_batch): a
  -- task whose reservation another transaction holds stays.
  v_held := array(select k.task_id from ripresa.idempotency_keys as k
                  where k.task_id = any (v_free)
                    and (k.queue, k.key) = (select t.queue, t.idempotency_key from ripresa.tasks as t where t.id = k.task_id)
                  order by k.task_id for update skip locked);
  v_held := array(select t.id from ripresa.tasks as t left join unnest(v_held) as h (id) on h.id = t.id
                  where t.id = any (v_free)
                    and (t.idempotency_key is null or h.id is not null
                         or (select k.task_id from ripresa.idempotency_keys as k
                             where k.queue = t.queue and k.key = t.idempotency_key and k.task_id = t.id) is null)
                  order by t.id);
  -- The budget, task by task in id order, every row read to find out counting: a task's history is
  -- counted up to what is left, so the counts never read past the budget. One whose count stops
  -- short of that fits and goes now; one whose count reaches it may have more, which only another
  -- read would tell, so it is scheduled, as is every task after the budget is spent, unread.
  foreach v_id in array v_held loop
    if v_left = 0 then
      v_late := v_late || v_id;
      continue;
    end if;
    v_n := ripresa.purge_history(v_id, v_left);
    if v_n < v_left then
      v_fits := v_fits || v_id;
      v_room := v_room + v_n;
    else
      v_late := v_late || v_id;
    end if;
    v_left := v_left - v_n;
  end loop;
  v_info := (select jsonb_object_agg(t.id, jsonb_build_object('queue', t.queue, 'task', t.task, 'state', t.state))
             from ripresa.tasks as t where t.id = any (v_held));
  if cardinality(v_fits) > 0 then
    -- Within the rows counted, which are all there are: the call holds each task, and every writer
    -- of a task's history (its lease's holder, a send, a child's final transition) holds it too.
    perform ripresa.retention_rows(v_fits, v_now, v_room);
    -- A task still here kept history another transaction holds: scheduled with the others.
    v_late := v_late || array(select t.id from ripresa.tasks as t where t.id = any (v_fits));
    v_fits := array(select i from unnest(v_fits) as i where i <> all (v_late));
  end if;
  if cardinality(v_late) > 0 then
    -- Each expire_at brought forward to now, or, when now is max_ts(), which as an expire_at never
    -- passes (contract section 4), to its finished_at: the retention job deletes the task then,
    -- unless it finished at the bound itself. A retention of 0 from its finish, so I9 holds.
    insert into ripresa.purge_expiry as p (task_id, finished_at, expire_at)
    select t.id, t.finished_at, t.expire_at from ripresa.tasks as t
    where t.id = any (v_late) and t.idempotency_key is not null
      and t.expire_at > case when v_now < ripresa.max_ts() then v_now else t.finished_at end
    on conflict (task_id) do update set finished_at = excluded.finished_at, expire_at = excluded.expire_at
    where p.finished_at is distinct from excluded.finished_at;
    update ripresa.tasks as t
    set expire_at = case when v_now < ripresa.max_ts() then greatest(v_now, t.finished_at) else t.finished_at end
    where t.id = any (v_late)
      and t.expire_at > case when v_now < ripresa.max_ts() then v_now else t.finished_at end;
  end if;
  perform ripresa.audit('purge', a.id, null,
            coalesce(v_info -> a.id::text, '{}') || jsonb_build_object('status', a.status, 'reason', p_reason))
  from (select f.id, 'purged' as status from unnest(v_fits) as f (id)
        union all
        select l.id, 'scheduled' from unnest(v_late) as l (id)
        order by 1) as a;
  return query
    select i, case when i = any (v_fits) then 'purged'
                   when i = any (v_late) then 'scheduled'
                   when i = any (v_kept) then 'kept'
                   when i <> all (v_found) then 'not_found'
                   when i <> all (v_locked) then 'locked'
                   when i <> all (v_final) then 'not_finished'
                   else 'locked' end
    from unnest(v_ids) as i
    order by i;
end $$;
