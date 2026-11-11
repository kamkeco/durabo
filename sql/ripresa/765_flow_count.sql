-- The admission count's establishing pass (contract: "Flow control (E09)", Admission), run by tick's
-- flow job (760_flow_tick.sql).
--
-- put_queue setting max_outstanding on a queue that had none only records it (flow_configure): it
-- marks no task, so no worker call waits for it. The flow job then makes one pass over the queue's
-- outstanding tasks that no index lists by queue alone, counting the ones not counted yet (each
-- marked tasks.counted, FOR NO KEY UPDATE SKIP LOCKED, and added to flow_counts). Five regions, in
-- this order, each walked once, from the end its consumers don't take from, so the pass's locks
-- never sit where claims, promotion or admission look first:
--   ready        the queue's ready tasks, tasks_ready backwards (claims take its head);
--   held         the queue's held tasks, tasks_held backwards per limit, the queue's own limit
--                first, then its keys' in key order (flow_admit takes the head);
--   scheduled    every queue's scheduled tasks, tasks_scheduled from the latest run_at down
--                (promotion takes the earliest);
--   waiting      every queue's waiting tasks (E06), ripresa.waits by task_id downwards (nothing
--                takes waits in that order);
--   quarantined  the queue's quarantined tasks, tasks_quarantined (queue, id) downwards.
-- Every statement reads at most 500 index entries, a constant LIMIT on an inner range read, with
-- the queue filter outside it where the index isn't the queue's; the cursor between statements and
-- ticks is the last entry read. A running task isn't walked (renew and complete never wait for the
-- pass): it, a task that moved while the pass walked, and an enqueue in flight while put_queue ran
-- count from their next claim (200_claim.sql), or never if they finish first. A queue's walk is its
-- own: two queues getting limits at once each read the scheduled and waiting regions once.

create table ripresa.flow_establish (
  queue text primary key,
  region text not null check (region in ('ready', 'held', 'scheduled', 'waiting', 'quarantined')),
  -- The last index entry read in the region; NULL before the first statement. ready: (c_task,
  -- c_version, c_rank, c_run_at, c_id); held: the limit c_limit, whose key is c_task, NULL for the
  -- queue's own, then (c_rank, c_run_at, c_id); scheduled: (c_run_at, c_id); waiting and
  -- quarantined: c_id.
  c_task text,
  c_version int,
  c_rank timestamptz,
  c_run_at timestamptz,
  c_id uuid,
  c_limit bigint,
  -- held: whether the queue's own limit is done, so the walk is on its keys'.
  c_own_done boolean not null default false,
  started_at timestamptz not null
);
-- The order the flow job steps the passes in: the oldest first.
create index flow_establish_started on ripresa.flow_establish (started_at, queue);

-- Marks the tasks p_ids of p_queue counted that are outstanding, not running and not counted yet,
-- skipping rows another transaction holds, and adds them to the count. Returns how many.
create function ripresa.flow_count_mark(p_queue text, p_ids uuid[]) returns int
language plpgsql
as $$
declare
  v_n int;
begin
  with m as (
    update ripresa.tasks as t set counted = true
    where t.id = any (array(
      select t2.id from ripresa.tasks as t2
      where t2.id = any (p_ids) and t2.queue = p_queue and not t2.counted
        and t2.state not in ('running', 'succeeded', 'failed', 'cancelled')
      for no key update skip locked))
    returning 1)
  select count(*) into v_n from m;
  if v_n > 0 then
    perform ripresa.flow_count_add(p_queue, v_n);
  end if;
  return v_n;
end $$;

-- One step of p_queue's pass, its row locked by the caller: statements of at most 500 index entries
-- each until about 500 entries are read or 20 statements ran. Returns the tasks it counted, and
-- whether the pass is over (its row then deleted).
create function ripresa.flow_establish_step(p_queue text, out o_counted int, out o_done boolean)
language plpgsql
as $$
declare
  e ripresa.flow_establish;
  v_ids uuid[];
  v_task text[];
  v_version int[];
  v_rank timestamptz[];
  v_run_at timestamptz[];
  v_read int := 0;
  v_k int;
  v_statements int := 0;
begin
  o_counted := 0;
  o_done := false;
  select * into e from ripresa.flow_establish as f where f.queue = p_queue;
  while v_read < 500 and v_statements < 20 loop
    v_statements := v_statements + 1;
    v_ids := '{}';
    if e.region = 'ready' then
      if e.c_id is null then
        select array_agg(r.id), array_agg(r.task), array_agg(r.handler_version), array_agg(r.claim_rank), array_agg(r.run_at)
        into v_ids, v_task, v_version, v_rank, v_run_at
        from (select t.id, t.task, t.handler_version, t.claim_rank, t.run_at from ripresa.tasks as t
              where t.state = 'ready' and t.queue = p_queue
              order by t.task desc, t.handler_version desc, t.claim_rank desc, t.run_at desc, t.id desc
              limit 500) as r;
      else
        select array_agg(r.id), array_agg(r.task), array_agg(r.handler_version), array_agg(r.claim_rank), array_agg(r.run_at)
        into v_ids, v_task, v_version, v_rank, v_run_at
        from (select t.id, t.task, t.handler_version, t.claim_rank, t.run_at from ripresa.tasks as t
              where t.state = 'ready' and t.queue = p_queue
                and (t.task, t.handler_version, t.claim_rank, t.run_at, t.id) < (e.c_task, e.c_version, e.c_rank, e.c_run_at, e.c_id)
              order by t.task desc, t.handler_version desc, t.claim_rank desc, t.run_at desc, t.id desc
              limit 500) as r;
      end if;
      v_k := coalesce(cardinality(v_ids), 0);
      if v_k > 0 then
        e.c_task := v_task[v_k]; e.c_version := v_version[v_k]; e.c_rank := v_rank[v_k];
        e.c_run_at := v_run_at[v_k]; e.c_id := v_ids[v_k];
      end if;
      if v_k < 500 then
        e.region := 'held'; e.c_task := null; e.c_version := null; e.c_rank := null; e.c_run_at := null; e.c_id := null;
      end if;
    elsif e.region = 'held' then
      if e.c_limit is null then
        -- The next limit of the queue: its own, then its keys' in key order.
        if not e.c_own_done then
          e.c_own_done := true;
          select k.id into e.c_limit from ripresa.flow_keys as k where k.queue = p_queue and k.key is null;
          e.c_task := null;
        else
          select k.id, k.key into e.c_limit, e.c_task from ripresa.flow_keys as k
          where k.queue = p_queue and k.key > coalesce(e.c_task, '')
          order by k.key limit 1;
          if not found then
            e.region := 'scheduled'; e.c_limit := null; e.c_task := null;
          end if;
        end if;
        continue;
      end if;
      if e.c_id is null then
        select array_agg(r.id), array_agg(r.claim_rank), array_agg(r.run_at) into v_ids, v_rank, v_run_at
        from (select t.id, t.claim_rank, t.run_at from ripresa.tasks as t
              where t.state = 'held' and t.held_by = e.c_limit
              order by t.claim_rank desc, t.run_at desc, t.id desc limit 500) as r;
      else
        select array_agg(r.id), array_agg(r.claim_rank), array_agg(r.run_at) into v_ids, v_rank, v_run_at
        from (select t.id, t.claim_rank, t.run_at from ripresa.tasks as t
              where t.state = 'held' and t.held_by = e.c_limit
                and (t.claim_rank, t.run_at, t.id) < (e.c_rank, e.c_run_at, e.c_id)
              order by t.claim_rank desc, t.run_at desc, t.id desc limit 500) as r;
      end if;
      v_k := coalesce(cardinality(v_ids), 0);
      if v_k > 0 then
        e.c_rank := v_rank[v_k]; e.c_run_at := v_run_at[v_k]; e.c_id := v_ids[v_k];
      end if;
      if v_k < 500 then
        e.c_limit := null; e.c_rank := null; e.c_run_at := null; e.c_id := null;
      end if;
    elsif e.region = 'scheduled' then
      if e.c_id is null then
        select array_agg(r.id), array_agg(r.run_at) into v_ids, v_run_at
        from (select t.id, t.run_at from ripresa.tasks as t where t.state = 'scheduled'
              order by t.run_at desc, t.id desc limit 500) as r;
      else
        select array_agg(r.id), array_agg(r.run_at) into v_ids, v_run_at
        from (select t.id, t.run_at from ripresa.tasks as t where t.state = 'scheduled'
                and (t.run_at, t.id) < (e.c_run_at, e.c_id)
              order by t.run_at desc, t.id desc limit 500) as r;
      end if;
      v_k := coalesce(cardinality(v_ids), 0);
      if v_k > 0 then
        e.c_run_at := v_run_at[v_k]; e.c_id := v_ids[v_k];
      end if;
      if v_k < 500 then
        e.region := 'waiting'; e.c_run_at := null; e.c_id := null;
      end if;
    elsif e.region = 'waiting' then
      if e.c_id is null then
        v_ids := array(select w.task_id from ripresa.waits as w order by w.task_id desc limit 500);
      else
        v_ids := array(select w.task_id from ripresa.waits as w where w.task_id < e.c_id
                       order by w.task_id desc limit 500);
      end if;
      v_k := cardinality(v_ids);
      if v_k > 0 then
        e.c_id := v_ids[v_k];
      end if;
      if v_k < 500 then
        e.region := 'quarantined'; e.c_id := null;
      end if;
    else
      if e.c_id is null then
        v_ids := array(select t.id from ripresa.tasks as t where t.state = 'quarantined' and t.queue = p_queue
                       order by t.id desc limit 500);
      else
        v_ids := array(select t.id from ripresa.tasks as t where t.state = 'quarantined' and t.queue = p_queue
                         and t.id < e.c_id order by t.id desc limit 500);
      end if;
      v_k := cardinality(v_ids);
      if v_k > 0 then
        e.c_id := v_ids[v_k];
      end if;
      if v_k < 500 then
        o_done := true;
      end if;
    end if;
    v_read := v_read + v_k;
    if v_k > 0 then
      -- Ids of other queues' tasks are dropped by the mark's queue filter.
      o_counted := o_counted + ripresa.flow_count_mark(p_queue, v_ids);
    end if;
    exit when o_done;
  end loop;
  if o_done then
    delete from ripresa.flow_establish as f where f.queue = p_queue;
  else
    update ripresa.flow_establish as f set
      region = e.region, c_task = e.c_task, c_version = e.c_version, c_rank = e.c_rank,
      c_run_at = e.c_run_at, c_id = e.c_id, c_limit = e.c_limit, c_own_done = e.c_own_done
    where f.queue = p_queue;
  end if;
end $$;

-- The flow job's part (760_flow_tick.sql): a step of the pass of each queue being established, up
-- to 10 queues a tick, oldest first (by started_at, which put_queue setting the limit again moves
-- to the back), each row taken without waiting (put_queue may hold it). Round 10 of the rate build:
-- before, `limit 1 for update skip locked` read past every row another transaction held. Now round
-- robin from the last row the previous call examined (flow_sweep.establish_after_*), each row read
-- by its index entry without a lock, then locked by its key FOR UPDATE SKIP LOCKED, at most 100
-- examined a call, locked or not; a call that reaches the last row starts the next from the first.
-- Returns the tasks counted, the passes finished, and whether any pass is left.
create function ripresa.flow_establish_run(out o_counted int, out o_established int, out o_more boolean)
language plpgsql
as $$
declare
  v_queue text := '';
  v_at timestamptz := '-infinity';
  v_max bigint;
  v_at0 timestamptz;
  v_queue0 text;
  v_steps int := 0;
  r record;
begin
  o_counted := 0;
  o_established := 0;
  o_more := false;
  select s.establish_after_at, s.establish_after_queue into v_at, v_queue from ripresa.flow_sweep as s where s.one;
  v_at0 := v_at;
  v_queue0 := v_queue;
  for i in 1 .. 100 loop
    exit when v_steps >= 10;
    select f.started_at, f.queue into v_at, v_queue from ripresa.flow_establish as f
    where (f.started_at, f.queue) > (v_at, v_queue) order by f.started_at, f.queue limit 1;
    if not found then
      v_at := '-infinity';
      v_queue := '';
      exit;
    end if;
    perform 1 from ripresa.flow_establish as f where f.queue = v_queue for update skip locked;
    continue when not found;
    v_steps := v_steps + 1;
    select q.max_outstanding into v_max from ripresa.queues as q where q.name = v_queue;
    if v_max is null then
      -- The limit was removed since: nothing to establish.
      delete from ripresa.flow_establish as f where f.queue = v_queue;
      continue;
    end if;
    select * into r from ripresa.flow_establish_step(v_queue);
    o_counted := o_counted + r.o_counted;
    if r.o_done then
      o_established := o_established + 1;
    else
      o_more := true;
    end if;
  end loop;
  if v_at is distinct from v_at0 or v_queue is distinct from v_queue0 then
    update ripresa.flow_sweep as s set establish_after_at = v_at, establish_after_queue = v_queue where s.one;
  end if;
  -- Passes left: past the tenth queue, or a row put_queue holds.
  o_more := (select f.queue from ripresa.flow_establish as f order by f.queue limit 1) is not null;
end $$;
