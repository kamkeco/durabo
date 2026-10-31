-- Visibility (contract: "Flow control (E09)"): what each limit of a queue is doing.

-- One row per limit of queue p_queue (only key p_key's with p_key), in key order, the queue's own
-- first (key NULL): kind 'queue' or 'key' for a concurrency limit, with max_running, keep_slots,
-- in_use (slots held, by running tasks and suspended ones that keep theirs), owed (slots a lowered
-- limit still waits to get back from running tasks) and held (tasks waiting for a slot of this
-- limit); kind 'admission' for the admission limit, with max_running = max_outstanding and in_use =
-- the outstanding tasks counted. Counting reads every held task of a limit, so it costs in
-- proportion to them: an operator's call, never the hot path's.
create function ripresa_v1.flow_status(p_queue text, p_key text default null)
returns table (
  queue text, key text, kind text, max_running bigint, keep_slots boolean, in_use bigint,
  owed bigint, held bigint)
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
begin
  perform ripresa.check_name('queue', p_queue);
  if p_key is not null then
    perform ripresa.check_text('key', p_key, 255);
  end if;
  return query
    select k.queue, k.key, case when k.key is null then 'queue' else 'key' end, k.max_running::bigint,
      k.keep_slots,
      (select count(*) from ripresa.flow_slots as s where s.key_id = k.id),
      (select count(*) from ripresa.flow_owed as o where o.key_id = k.id),
      (select count(*) from ripresa.tasks as t where t.state = 'held' and t.held_by = k.id)
    from ripresa.flow_keys as k
    where k.queue = p_queue and (p_key is null or k.key = p_key)
    order by k.key nulls first;
  if p_key is null then
    return query
      select q.name, null::text, 'admission', q.max_outstanding, null::boolean,
        (select coalesce(sum(c.n), 0)::bigint from ripresa.flow_counts as c where c.queue = q.name),
        null::bigint, null::bigint
      from ripresa.queues as q
      where q.name = p_queue and q.max_outstanding is not null;
  end if;
end $$;
