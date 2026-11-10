-- Reads for the CLI and the web UI (E19), part 3: one task in detail.

-- A count read to 1,001 entries, as task_detail shows it: {"count" (at most 1,000), "capped"}.
create function ripresa.cli_bounded(p_read bigint) returns jsonb
language sql immutable
as $$ select jsonb_build_object('count', least(p_read, 1000), 'capped', p_read > 1000) $$;

-- Everything about a task an operator needs to see why it is where it is, as one JSON object, or
-- NULL when the task is unknown (or retention deleted it): its row without payload or headers
-- (the payload's size instead), result and error as ripresa_v1.task returns them, its lease, its
-- wait, its last 20 attempts newest first, how many checkpoints it has ({"count", "capped"}, at
-- most 1,000 counted), and up to 50 audit entries (in no particular order). A held task's flow
-- names the concurrency limit it waits for (E09, held_by): the queue's own or its key's, the limit,
-- whether suspended tasks keep their slots, and the slots in use, owed by a lowered limit, and the
-- tasks held for it, each counted to 1,000 ({"count", "capped"}), from that limit's own rows by
-- their keys, never flow_status over every key. For a stuck task's other causes (E19's walkthrough):
-- whether its lease expired on the database clock, its child wait's first 10 children, the sleep a
-- scheduled task is in (its last checkpoint), and whether its queue is paused. Every part is read
-- by its index: at most 4,085 entries in all, well within ripresa.cli_scan_rows(). deleting says
-- retention has begun deleting the task (430_tick_retention.sql, B4-R3): resume and rerun treat it
-- as gone, and its attempts and checkpoints may be partial.
--
-- Who sees what (contract, "Operator reads (E19)"): the result goes only to a caller that may
-- already read it through ripresa_v1.task, which the role map gives to producers and observers
-- (and the owner holds); a caller with only the administrator role gets its size, result_bytes, as
-- payload_bytes, since operators act on tasks without reading the data in them. The error goes to
-- both roles that may call this function, because SDK errors carry no values; so do the audit
-- entries. The caller is the session's user, as the audit's actor is.
--
-- Over both places (E17, P1, Read; L2-B2r, item 2): the live row first, else the finished one
-- (ripresa.history_read: the finished table, then the overflow table), all under the STABLE
-- function's one snapshot, so a moving task is seen in exactly one. A finished task's attempts and
-- checkpoints are read from the live tables (what its move left pending, or all of an overflow
-- task's) and from the partitions of their twins its bucket and history_from name, in a statement
-- composed from the bucket ids (B, "Partitions and reads", round 4), never the twins' parents: the
-- path's lock footprint is 52 + 3P relations at most.
create function ripresa_v1.task_detail(p_task_id uuid)
returns jsonb
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
declare
  t ripresa.tasks;
  v_h record;
  v_bucket bigint;
  v_from bigint;
  v_attempts jsonb;
  v_checkpoints bigint;
  v_attempts_part text;
  v_attempts_from text;
  v_checkpoints_part text;
  v_checkpoints_from text;
begin
  select x.* into t from ripresa.tasks as x where x.id = p_task_id;
  if not found then
    select h.o_task, h.o_bucket, h.o_from into v_h from ripresa.history_read(p_task_id) as h;
    if v_h.o_task is null then
      return null;
    end if;
    t := v_h.o_task;
    v_bucket := v_h.o_bucket;
    v_from := v_h.o_from;
  end if;
  if coalesce(v_bucket, 0) = 0 then
    -- A live task, or one in the overflow table, whose history stays live (B, round 4).
    v_attempts := to_jsonb(array(
      select jsonb_build_object('epoch', a.epoch, 'worker_id', a.worker_id, 'started_at', ripresa.iso(a.started_at),
                                'ended_at', ripresa.iso(a.ended_at), 'outcome', a.outcome,
                                'error_type', a.error ->> 'type', 'error_message', left(a.error ->> 'message', 500))
      from ripresa.attempts as a where a.task_id = t.id order by a.epoch desc limit 20));
    v_checkpoints := (select count(*) from (select 1 from ripresa.checkpoints as c where c.task_id = t.id limit 1001) as x);
  else
    -- The partitions' names, as history_create_partition writes them; history_from's only while
    -- a keep-move's batches are under way, else the bucket's own again under a false filter.
    v_attempts_part := 'finished_attempts_' || v_bucket;
    v_attempts_from := 'finished_attempts_' || coalesce(v_from, v_bucket);
    v_checkpoints_part := 'finished_checkpoints_' || v_bucket;
    v_checkpoints_from := 'finished_checkpoints_' || coalesce(v_from, v_bucket);
    execute format('select to_jsonb(array(select jsonb_build_object(''epoch'', a.epoch, ''worker_id'', a.worker_id, ''started_at'', ripresa.iso(a.started_at), ''ended_at'', ripresa.iso(a.ended_at), ''outcome'', a.outcome, ''error_type'', a.error ->> ''type'', ''error_message'', left(a.error ->> ''message'', 500)) from (select a.task_id, a.epoch, a.worker_id, a.started_at, a.ended_at, a.outcome, a.error from ripresa.attempts as a union all select a.task_id, a.epoch, a.worker_id, a.started_at, a.ended_at, a.outcome, a.error from ripresa.%I as a union all select a.task_id, a.epoch, a.worker_id, a.started_at, a.ended_at, a.outcome, a.error from ripresa.%I as a where $2) as a where a.task_id = $1 order by a.task_id desc, a.epoch desc limit 20)), (select count(*) from (select 1 from (select c.task_id from ripresa.checkpoints as c union all select c.task_id from ripresa.%I as c union all select c.task_id from ripresa.%I as c where $2) as c where c.task_id = $1 limit 1001) as x)',
      v_attempts_part, v_attempts_from, v_checkpoints_part, v_checkpoints_from)
    into v_attempts, v_checkpoints
    using p_task_id, v_from is not null;
  end if;
  return jsonb_build_object(
    'task_id', t.id, 'queue', t.queue, 'task', t.task, 'state', t.state, 'deleting', t.deleting, 'version', t.handler_version,
    'priority', t.priority, 'idempotency_key', t.idempotency_key,
    'run_at', ripresa.iso(t.run_at), 'enqueued_at', ripresa.iso(t.enqueued_at),
    'started_at', ripresa.iso(t.started_at), 'finished_at', ripresa.iso(t.finished_at),
    'epoch', t.epoch, 'failures', t.failures, 'max_attempts', t.max_attempts, 'retry', t.retry,
    'losses', t.losses, 'max_losses', t.max_losses,
    'worker_id', t.worker_id, 'cancel_requested', t.cancel_requested,
    'cancel_requested_at', ripresa.iso(t.cancel_requested_at),
    'start_deadline_at', ripresa.iso(t.start_deadline_at), 'total_deadline_at', ripresa.iso(t.total_deadline_at),
    'attempt_deadline_at', ripresa.iso(t.attempt_deadline_at), 'progress_at', ripresa.iso(t.progress_at),
    'run_ms', t.run_ms, 'progress_ms', t.progress_ms, 'parent_id', t.parent_id, 'root_id', t.root_id,
    'error', t.error, 'payload_bytes', octet_length(t.payload::text), 'result_bytes', octet_length(t.result::text),
    'concurrency_key', t.flow_key,
    'flow', (select jsonb_build_object('limit', case when k.key is null then 'queue' else 'key' end, 'queue', k.queue, 'key', k.key,
                                       'max_running', k.max_running, 'keep_slots', k.keep_slots,
                                       'in_use', ripresa.cli_bounded((select count(*) from (select 1 from ripresa.flow_slots as s where s.key_id = k.id limit 1001) as x)),
                                       'owed', ripresa.cli_bounded((select count(*) from (select 1 from ripresa.flow_owed as o where o.key_id = k.id limit 1001) as x)),
                                       'held', ripresa.cli_bounded((select count(*) from (select 1 from ripresa.tasks as h where h.state = 'held' and h.held_by = k.id limit 1001) as x)))
             from ripresa.flow_keys as k where t.state = 'held' and k.id = t.held_by),
    'lease_expires_at', (select ripresa.iso(l.expires_at) from ripresa.leases as l where l.task_id = t.id),
    'lease_expired', (select l.expires_at <= ripresa.now() from ripresa.leases as l where l.task_id = t.id),
    'queue_paused', (select q.paused from ripresa.queues as q where q.name = t.queue),
    'sleep', (select jsonb_build_object('name', c.name, 'seq', c.seq, 'wake_at', c.value ->> 'wake_at')
              from (select c.seq, c.kind, c.name, c.value from ripresa.checkpoints as c where c.task_id = t.id order by c.seq desc limit 1) as c
              where t.state = 'scheduled' and c.kind = 'sleep'),
    'wait', (select jsonb_build_object('kind', w.kind, 'name', w.name, 'seq', w.seq, 'topic', w.topic,
                                       'children', cardinality(w.children), 'child_ids', to_jsonb(w.children[1:10]), 'mode', w.mode,
                                       'deadline_at', ripresa.iso(w.deadline_at), 'since', ripresa.iso(w.created_at))
             from ripresa.waits as w where w.task_id = t.id),
    'attempts', v_attempts,
    'checkpoints', jsonb_build_object('count', least(v_checkpoints, 1000), 'capped', v_checkpoints > 1000),
    'audit', to_jsonb(array(
      select jsonb_build_object('at', ripresa.iso(a.at), 'actor', a.actor, 'on_behalf_of', a.on_behalf_of,
                                'action', a.action, 'details', a.details)
      from ripresa.audit as a where a.task_id = t.id limit 50)))
    || case when has_function_privilege(session_user, 'ripresa_v1.task(uuid)', 'execute')
            then jsonb_build_object('result', t.result) else '{}'::jsonb end;
end $$;

-- The tasks an idempotency key names (CLI slice 5, item 10): the key's reservations
-- (ripresa.idempotency_keys, one per queue that has it, by its primary key), each with its task as
-- a page shows it (no values), or task null once retention deleted the task while the reservation
-- lives on until reserved_until. With p_queue, one lookup; without, one per queue in name order
-- after p_after (the previous call's next). Each lookup is charged to the budget as it happens (CLI
-- Astra review 3, S10): the queue's entry and its reservation's, and the task's when the queue has
-- the key, so a call probes 5,000 queues that don't have it, 3,333 that all do, and stops before a
-- queue it might not finish, saying where to go on (the entry that tells it more remain on top).
-- The key is never returned, and errors name only the field (the value profile's rule). Returns {"tasks": [{"queue", "task_id",
-- "reserved_until", "task"}], "probed": queues looked in, "next": the last queue probed when more
-- remain, else null}. A producer's read alone (960_roles.sql; CLI Astra review 3, B5): it confirms a
-- guessed key, which the producer's enqueue already does.
create function ripresa_v1.find_tasks_by_key(p_key text, p_queue text default null, p_after text default null)
returns jsonb
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
declare
  v_budget int := ripresa.cli_scan_rows();
  v_spent int := 0;
  v_probed int := 0;
  v_last text := p_after;
  v_more boolean := false;
  v_q text;
  v_task_id uuid;
  v_until timestamptz;
  v_items jsonb[] := '{}';
begin
  perform ripresa.check_text('key', p_key, 512);
  if p_queue is not null then
    perform ripresa.check_name('queue', p_queue);
  elsif p_after is not null then
    perform ripresa.check_name('after', p_after);
  end if;
  loop
    if p_queue is not null then
      exit when v_probed = 1;
      v_q := p_queue;
    else
      -- Room for the next queue's entry and its reservation's, or stop: the entry that tells more
      -- remain is on top of the budget.
      if v_spent + 2 > v_budget then
        v_more := exists (select from ripresa.queues as q where q.name > v_last);
        exit;
      end if;
      if v_last is null then
        select q.name into v_q from ripresa.queues as q order by q.name limit 1;
      else
        select q.name into v_q from ripresa.queues as q where q.name > v_last order by q.name limit 1;
      end if;
      exit when not found;
      v_spent := v_spent + 1;
    end if;
    v_spent := v_spent + 1;
    select k.task_id, k.expires_at into v_task_id, v_until
      from ripresa.idempotency_keys as k where k.queue = v_q and k.key = p_key;
    if found then
      -- Its task's lookup needs room too; without it the queue goes to the next call, whole.
      if p_queue is null and v_spent + 1 > v_budget then
        v_more := true;
        exit;
      end if;
      v_spent := v_spent + 1;
      v_items := v_items || jsonb_build_object('queue', v_q, 'task_id', v_task_id, 'reserved_until', ripresa.iso(v_until),
        'task', (select jsonb_build_object(
           'task_id', r.id, 'queue', r.queue, 'task', r.task, 'state', r.state, 'version', r.handler_version,
           'priority', r.priority, 'run_at', ripresa.iso(r.run_at), 'enqueued_at', ripresa.iso(r.enqueued_at),
           'started_at', ripresa.iso(r.started_at), 'finished_at', ripresa.iso(r.finished_at), 'epoch', r.epoch,
           'failures', r.failures, 'max_attempts', r.max_attempts, 'losses', r.losses, 'cancel_requested', r.cancel_requested,
           'parent_id', r.parent_id, 'error_type', r.error_type)
         -- Over both places (E17): live, then the finished tables, the first hit.
         from ripresa.cli_all_rows as r where r.id = v_task_id limit 1));
    end if;
    v_probed := v_probed + 1;
    v_last := v_q;
  end loop;
  return jsonb_build_object('tasks', to_jsonb(v_items), 'probed', v_probed, 'next', case when v_more then v_last end);
end $$;
