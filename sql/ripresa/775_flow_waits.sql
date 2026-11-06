-- A wait for children that would deadlock a concurrency limit (contract: "Flow control (E09)",
-- "Keeping slots while waiting for children"), refused by wait_tasks (520_children.sql) with RP005
-- before it stores anything, so the seq stays free.
--
-- The rule: a wait without a timeout, by a parent without a total deadline, is refused when the
-- parent holds, in its running attempt, a slot of a limit L that keeps slots (so the suspension
-- keeps it: flow_task_updated) and has max_running 1, and a child it waits for is blocked by L:
-- under L (L's queue, and L's key unless L is the queue's own), not final, not running, holding no
-- slot of L, and without a start or total deadline. Mode all is refused when any child is blocked,
-- mode first when every child is (wait_tasks calls this only when no child is final yet).
--
-- Why a refused wait can't complete: L has one slot, and the parent holds it until it runs again
-- or ends. It runs again only when the wait resolves (a child final, for first; every child, for
-- all), since it has no timeout, and it ends without running only at a total deadline, which it
-- hasn't. A blocked child becomes final only by running, which needs a slot of every limit it is
-- under (flow_claim; it keeps none of L's), or at a start or total deadline, which it hasn't. So
-- without an operator's change (a cancellation, a raised limit) the blocked child never ends, and
-- neither does the wait. Every other wait is allowed, deadlocked or not: a limit of 2 or more
-- deadlocks only when several parents fill it at once, which depends on other tasks, so refusing it
-- would refuse waits that complete (the contract's warning stands for those).
create function ripresa.flow_check_wait(p_task ripresa.tasks, p_children uuid[], p_mode text)
returns void
language plpgsql
as $$
declare
  v_ids uuid[];
  v_keys text[];
  v_n int;
begin
  if p_task.total_deadline_at is not null or not p_task.flow_held then
    return;
  end if;
  -- The blocked children, each with a limit that blocks it (one row a child and limit).
  select array_agg(b.id), array_agg(b.lkey), count(distinct b.id) into v_ids, v_keys, v_n
  from (
    select t.id, coalesce('key ' || k.key, 'own limit') as lkey
    from ripresa.tasks as t
    join ripresa.flow_keys as k on k.queue = t.queue and (k.key is null or k.key = t.flow_key)
    where t.id = any (p_children)
      and t.state not in ('running', 'succeeded', 'failed', 'cancelled')
      and t.start_deadline_at is null and t.total_deadline_at is null
      and k.max_running = 1 and k.keep_slots
      and exists (select 1 from ripresa.flow_slots as s
                  where s.key_id = k.id and s.task_id = p_task.id and s.epoch = p_task.epoch)
      and not exists (select 1 from ripresa.flow_slots as s where s.key_id = k.id and s.task_id = t.id)
    order by t.id, k.key nulls first) as b;
  if v_n = 0 or (p_mode = 'first' and v_n < cardinality(p_children)) then
    return;
  end if;
  raise exception using errcode = 'RP005',
    message = format('wait would deadlock a concurrency limit: the task keeps the only slot of queue %s''s %s, which child %s needs',
                     p_task.queue, v_keys[1], v_ids[1]),
    hint = 'give the children another concurrency key or queue, wait with a timeout, or keep slots off for that limit';
end $$;
