-- Reads for the CLI and the web UI (E19), part 3: one task in detail.

-- A count read to 1,001 entries, as task_detail shows it: {"count" (at most 1,000), "capped"}.
create function ripresa.cli_bounded(p_read bigint) returns jsonb
language sql immutable
as $$ select jsonb_build_object('count', least(p_read, 1000), 'capped', p_read > 1000) $$;

-- task_detail's reads, one helper each, which explain (910_explain.sql, E18 round 2) calls too, so
-- the record and the verdict read a task the same way; but for the audit and the sleep, where the
-- verdict needs the current administrative event (tasks.audit_id) and the current attempt's sleep,
-- which explain reads by its own
-- helpers (explain_audit, explain_sleep). Each repeats the operator reads' planner
-- settings, since a cached plan doesn't see who calls (930_reads_tasks.sql, cli_counts), and a
-- condition on a parameter alone (the task's state) gates its read: no entry for another state.

-- A held task's concurrency limit (E09, held_by), or null: the limit, whether suspended tasks keep
-- their slots, and its slots in use, owed and held tasks, each counted to 1,000. At most 3,004
-- entries.
create function ripresa.cli_detail_flow(p_state text, p_held_by bigint) returns jsonb
language sql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
  select jsonb_build_object('limit', case when k.key is null then 'queue' else 'key' end, 'queue', k.queue, 'key', k.key,
                            'max_running', k.max_running, 'keep_slots', k.keep_slots,
                            'in_use', ripresa.cli_bounded((select count(*) from (select 1 from ripresa.flow_slots as s where s.key_id = k.id limit 1001) as x)),
                            'owed', ripresa.cli_bounded((select count(*) from (select 1 from ripresa.flow_owed as o where o.key_id = k.id limit 1001) as x)),
                            'held', ripresa.cli_bounded((select count(*) from (select 1 from ripresa.tasks as h where h.state = 'held' and h.held_by = k.id limit 1001) as x)))
  from ripresa.flow_keys as k where p_state = 'held' and k.id = p_held_by
$$;

-- When the task's lease expires, or null without one: one entry.
create function ripresa.cli_detail_lease(p_task_id uuid) returns timestamptz
language sql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$ select l.expires_at from ripresa.leases as l where l.task_id = p_task_id $$;

-- Whether the queue is paused: one entry.
create function ripresa.cli_detail_paused(p_queue text) returns boolean
language sql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$ select q.paused from ripresa.queues as q where q.name = p_queue $$;

-- The sleep a scheduled task is in, its last checkpoint when that is a sleep: {"name", "seq",
-- "wake_at"}, or null. One entry, none for another state.
create function ripresa.cli_detail_sleep(p_task_id uuid, p_state text) returns jsonb
language sql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
  select jsonb_build_object('name', c.name, 'seq', c.seq, 'wake_at', c.value ->> 'wake_at')
  from (select c.seq, c.kind, c.name, c.value from ripresa.checkpoints as c where c.task_id = p_task_id order by c.seq desc limit 1) as c
  where p_state = 'scheduled' and c.kind = 'sleep'
$$;

-- The task's wait, with a child wait's first 10 children, or null: one entry.
create function ripresa.cli_detail_wait(p_task_id uuid) returns jsonb
language sql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
  select jsonb_build_object('kind', w.kind, 'name', w.name, 'seq', w.seq, 'topic', w.topic,
                            'children', cardinality(w.children), 'child_ids', to_jsonb(w.children[1:10]), 'mode', w.mode,
                            'deadline_at', ripresa.iso(w.deadline_at), 'since', ripresa.iso(w.created_at))
  from ripresa.waits as w where w.task_id = p_task_id
$$;

-- A task's newest p_limit attempts, newest first, with their operation, wherever they are (E17, P1,
-- Read; L2-B2r, item 2): for a live task, or one in the overflow table (p_bucket 0), the live table;
-- for a moved one, the live table (what its move left pending), its bucket's partition of the twin
-- and, while a keep-move's batches are under way, history_from's (else the bucket's own again under a
-- false filter), in one statement composed from the bucket ids (B, "Partitions and reads", round 4),
-- never the twin's parent. p_limit entries of each at most.
create function ripresa.cli_detail_attempt_rows(p_task_id uuid, p_bucket bigint, p_from bigint, p_limit int)
returns table (epoch bigint, worker_id uuid, started_at timestamptz, ended_at timestamptz, outcome text,
  error jsonb, operation text)
language plpgsql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
declare
  v_part text := 'finished_attempts_' || p_bucket;
  v_from_part text := 'finished_attempts_' || coalesce(p_from, p_bucket);
begin
  if coalesce(p_bucket, 0) = 0 then
    return query
      select a.epoch, a.worker_id, a.started_at, a.ended_at, a.outcome, a.error, a.operation
      from ripresa.attempts as a where a.task_id = p_task_id order by a.epoch desc limit p_limit;
  else
    return query execute format('select a.epoch, a.worker_id, a.started_at, a.ended_at, a.outcome, a.error, a.operation from (select a.task_id, a.epoch, a.worker_id, a.started_at, a.ended_at, a.outcome, a.error, a.operation from ripresa.attempts as a union all select a.task_id, a.epoch, a.worker_id, a.started_at, a.ended_at, a.outcome, a.error, a.operation from ripresa.%I as a union all select a.task_id, a.epoch, a.worker_id, a.started_at, a.ended_at, a.outcome, a.error, a.operation from ripresa.%I as a where $2) as a where a.task_id = $1 order by a.task_id desc, a.epoch desc limit $3',
      v_part, v_from_part)
      using p_task_id, p_from is not null, p_limit;
  end if;
end $$;

-- The task's last 20 attempts, newest first, each error as its type and its message cut at 500
-- characters: 20 entries at most (of each place, for a moved task: p_bucket and p_from as
-- ripresa.history_read returns them).
create function ripresa.cli_detail_attempts(p_task_id uuid, p_bucket bigint default 0, p_from bigint default null)
returns jsonb
language sql stable
as $$
  select to_jsonb(array(
    select jsonb_build_object('epoch', a.epoch, 'worker_id', a.worker_id, 'started_at', ripresa.iso(a.started_at),
                              'ended_at', ripresa.iso(a.ended_at), 'outcome', a.outcome,
                              'error_type', a.error ->> 'type', 'error_message', left(a.error ->> 'message', 500))
    from ripresa.cli_detail_attempt_rows(p_task_id, p_bucket, p_from, 20) as a order by a.epoch desc))
$$;

-- How many checkpoints the task has, {"count", "capped"}: 1,001 entries at most, over the places
-- cli_detail_attempt_rows reads for a moved task.
create function ripresa.cli_detail_checkpoints(p_task_id uuid, p_bucket bigint default 0, p_from bigint default null)
returns jsonb
language plpgsql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
declare
  v_n bigint;
  v_part text := 'finished_checkpoints_' || p_bucket;
  v_from_part text := 'finished_checkpoints_' || coalesce(p_from, p_bucket);
begin
  if coalesce(p_bucket, 0) = 0 then
    select count(*) into v_n from (select 1 from ripresa.checkpoints as c where c.task_id = p_task_id limit 1001) as x;
  else
    execute format('select count(*) from (select 1 from (select c.task_id from ripresa.checkpoints as c union all select c.task_id from ripresa.%I as c union all select c.task_id from ripresa.%I as c where $2) as c where c.task_id = $1 limit 1001) as x',
      v_part, v_from_part)
      into v_n using p_task_id, p_from is not null;
  end if;
  return ripresa.cli_bounded(v_n);
end $$;

-- The patches the task's run took (E11, docs/design/versioning.md section 2.3), {"names", "count"}:
-- the first 20 names in the order taken, and how many there are. Patch rows sit at seqs -1 to -1,000
-- (850_patches.sql's CHECK), so at most 1,020 entries: 20 names and the count. The one place
-- task_detail reads patches. Over both places (E17, P1, Read), as cli_detail_checkpoints reads: for
-- a live task, or one in the overflow table (p_bucket 0), the live table; for a moved one, the live
-- table (what its move left pending), its bucket's partition of finished_checkpoints and, while a
-- keep-move's batches are under way, history_from's (else the bucket's own again under a false
-- filter), composed from the bucket ids, never the twin's parent. Each place holds a task's patch
-- rows at distinct seqs and the STABLE snapshot sees each row in one place, so the count is the
-- run's and still at most 1,000.
create function ripresa.cli_detail_patches(p_task_id uuid, p_bucket bigint default 0, p_from bigint default null)
returns jsonb
language plpgsql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
declare
  v_names text[];
  v_n bigint;
  v_part text := 'finished_checkpoints_' || p_bucket;
  v_from_part text := 'finished_checkpoints_' || coalesce(p_from, p_bucket);
begin
  if coalesce(p_bucket, 0) = 0 then
    v_names := array(select c.name from ripresa.checkpoints as c
                     where c.task_id = p_task_id and c.seq < 0 order by c.seq desc limit 20);
    select count(*) into v_n from ripresa.checkpoints as c where c.task_id = p_task_id and c.seq < 0;
  else
    execute format('select array(select c.name from (select c.task_id, c.seq, c.name from ripresa.checkpoints as c union all select c.task_id, c.seq, c.name from ripresa.%I as c union all select c.task_id, c.seq, c.name from ripresa.%I as c where $2) as c where c.task_id = $1 and c.seq < 0 order by c.task_id desc, c.seq desc limit 20)',
      v_part, v_from_part)
      into v_names using p_task_id, p_from is not null;
    execute format('select count(*) from (select c.task_id, c.seq from ripresa.checkpoints as c union all select c.task_id, c.seq from ripresa.%I as c union all select c.task_id, c.seq from ripresa.%I as c where $2) as c where c.task_id = $1 and c.seq < 0',
      v_part, v_from_part)
      into v_n using p_task_id, p_from is not null;
  end if;
  return jsonb_build_object('names', to_jsonb(v_names), 'count', v_n);
end $$;

-- The task's first 50 audit entries, in the order they were written (seq, read along audit_task:
-- no sort): 50 entries at most.
create function ripresa.cli_detail_audit(p_task_id uuid) returns jsonb
language sql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
  select to_jsonb(array(
    select jsonb_build_object('at', ripresa.iso(a.at), 'actor', a.actor, 'on_behalf_of', a.on_behalf_of,
                              'action', a.action, 'details', a.details)
    from ripresa.audit as a where a.task_id = p_task_id order by a.seq limit 50))
$$;

-- Everything about a task an operator needs to see why it is where it is, as one JSON object, or
-- NULL when the task is unknown (or retention deleted it): its row without payload or headers
-- (the payload's size instead), result and error as ripresa_v1.task returns them, its lease, its
-- wait, its last 20 attempts newest first, how many checkpoints it has ({"count", "capped"}, at
-- most 1,000 counted), its run's patches (the first 20 names and their count, E11), and up to 50
-- audit entries (in no particular order). A held task's flow
-- names the concurrency limit it waits for (E09, held_by): the queue's own or its key's, the limit,
-- whether suspended tasks keep their slots, and the slots in use, owed by a lowered limit, and the
-- tasks held for it, each counted to 1,000 ({"count", "capped"}), from that limit's own rows by
-- their keys, never flow_status over every key. For a stuck task's other causes (E19's walkthrough):
-- whether its lease expired on the database clock, its child wait's first 10 children, the sleep a
-- scheduled task is in (its last checkpoint), and whether its queue is paused. Every part is read
-- by its index: at most 5,105 entries in all, well within ripresa.cli_scan_rows(). deleting says
-- retention has begun deleting the task (430_tick_retention.sql, B4-R3): resume and rerun treat it
-- as gone, and its attempts and checkpoints may be partial.
--
-- Who sees what (contract, "Operator reads (E19)"): the result goes only to a caller that may
-- already read it through ripresa_v1.task, which the role map gives to producers and observers
-- (and the owner holds); a caller with only the administrator role gets its size, result_bytes, as
-- payload_bytes, since operators act on tasks without reading the data in them. The error goes to
-- both roles that may call this function, because SDK errors carry no values; so do the audit
-- entries and the patches (ids from the code, not values). The caller is the session's user, as
-- the audit's actor is.
--
-- Over both places (E17, P1, Read; L2-B2r, item 2): the live row first, else the finished one
-- (ripresa.history_read: the finished table, then the overflow table), all under the STABLE
-- function's one snapshot, so a moving task is seen in exactly one. A finished task's attempts and
-- checkpoints are read from the live tables (what its move left pending, or all of an overflow
-- task's) and from the partitions of their twins its bucket and history_from name, in statements
-- composed from the bucket ids (cli_detail_attempt_rows, cli_detail_checkpoints; B, "Partitions and
-- reads", round 4), never the twins' parents: the path's lock footprint is 52 + 3P relations at
-- most. The run's patches are read the same way (cli_detail_patches). explain (910_explain.sql)
-- reads a task the same way.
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
  v_bucket bigint := 0;
  v_from bigint;
  v_lease timestamptz;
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
  v_lease := ripresa.cli_detail_lease(t.id);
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
    'flow', ripresa.cli_detail_flow(t.state, t.held_by),
    'lease_expires_at', ripresa.iso(v_lease),
    'lease_expired', v_lease <= ripresa.now(),
    'queue_paused', ripresa.cli_detail_paused(t.queue),
    'sleep', ripresa.cli_detail_sleep(t.id, t.state),
    'wait', ripresa.cli_detail_wait(t.id),
    'attempts', ripresa.cli_detail_attempts(t.id, v_bucket, v_from),
    'checkpoints', ripresa.cli_detail_checkpoints(t.id, v_bucket, v_from),
    'patches', ripresa.cli_detail_patches(t.id, v_bucket, v_from),
    'audit', ripresa.cli_detail_audit(t.id),
    -- E22's budgets (340_budgets.sql): the task's own and its root's tree budgets, numbers only;
    -- ripresa.budgets is read only for an owner or a descendant (4 more locks: the table and its
    -- three indexes), so a root without budgets keeps the footprint below.
    'budgets', ripresa.task_budgets(t.id, t.root_id, t.budget_owner))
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
