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
-- by its index: at most 4,085 entries in all, well within ripresa.cli_scan_rows().
--
-- Who sees what (contract, "Operator reads (E19)"): the result goes only to a caller that may
-- already read it through ripresa_v1.task, which the role map gives to producers and observers
-- (and the owner holds); a caller with only the administrator role gets its size, result_bytes, as
-- payload_bytes, since operators act on tasks without reading the data in them. The error goes to
-- both roles that may call this function, because SDK errors carry no values; so do the audit
-- entries. The caller is the session's user, as the audit's actor is.
create function ripresa_v1.task_detail(p_task_id uuid)
returns jsonb
language sql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
as $$
  select jsonb_build_object(
    'task_id', t.id, 'queue', t.queue, 'task', t.task, 'state', t.state, 'version', t.handler_version,
    'priority', t.priority, 'idempotency_key', t.idempotency_key,
    'run_at', ripresa.iso(t.run_at), 'enqueued_at', ripresa.iso(t.enqueued_at),
    'started_at', ripresa.iso(t.started_at), 'finished_at', ripresa.iso(t.finished_at),
    'epoch', t.epoch, 'failures', t.failures, 'max_attempts', t.max_attempts, 'retry', t.retry,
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
    'attempts', to_jsonb(array(
      select jsonb_build_object('epoch', a.epoch, 'worker_id', a.worker_id, 'started_at', ripresa.iso(a.started_at),
                                'ended_at', ripresa.iso(a.ended_at), 'outcome', a.outcome,
                                'error_type', a.error ->> 'type', 'error_message', left(a.error ->> 'message', 500))
      from ripresa.attempts as a where a.task_id = t.id order by a.epoch desc limit 20)),
    'checkpoints', (select jsonb_build_object('count', least(count(*), 1000), 'capped', count(*) > 1000)
                    from (select 1 from ripresa.checkpoints as c where c.task_id = t.id limit 1001) as x),
    'audit', to_jsonb(array(
      select jsonb_build_object('at', ripresa.iso(a.at), 'actor', a.actor, 'on_behalf_of', a.on_behalf_of,
                                'action', a.action, 'details', a.details)
      from ripresa.audit as a where a.task_id = t.id limit 50)))
    || case when has_function_privilege(session_user, 'ripresa_v1.task(uuid)', 'execute')
            then jsonb_build_object('result', t.result) else '{}'::jsonb end
  from ripresa.tasks as t
  where t.id = p_task_id
$$;
