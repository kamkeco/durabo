-- Reads for the CLI and the web UI (E19), part 3: one task in detail.

-- Everything about a task an operator needs to see why it is where it is, as one JSON object, or
-- NULL when the task is unknown (or retention deleted it): its row without payload or headers
-- (the payload's size instead), result and error as ripresa_v1.task returns them, its lease, its
-- wait, its last 20 attempts newest first, how many checkpoints it has ({"count", "capped"}, at
-- most 1,000 counted), and up to 50 audit entries (in no particular order). Every part is read by
-- its index: at most 1,075 entries in all, well within ripresa.cli_scan_rows().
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
    'result', t.result, 'error', t.error, 'payload_bytes', octet_length(t.payload::text),
    'lease_expires_at', (select ripresa.iso(l.expires_at) from ripresa.leases as l where l.task_id = t.id),
    'wait', (select jsonb_build_object('kind', w.kind, 'name', w.name, 'seq', w.seq, 'topic', w.topic,
                                       'children', cardinality(w.children), 'mode', w.mode,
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
  from ripresa.tasks as t
  where t.id = p_task_id
$$;
