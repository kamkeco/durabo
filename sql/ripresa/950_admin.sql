-- Administration: protocol, task status, cancellation, resume, and the worker registry.

create function ripresa_v1.protocol_range()
returns table (min int, max int)
language sql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$ select 1, 1 $$;

-- The first call an SDK makes on every connection: raises RP002 unless p_protocol is within
-- protocol_range(), then describes the installation. p_client describes the caller and is only
-- validated: a JSON object of at most 4 KiB whose known keys, sdk and version, are strings of
-- 1–255 bytes; other keys are ignored, so a newer SDK can say more to an older engine.
create function ripresa_v1.hello(p_protocol int, p_client jsonb default '{}')
returns table (min int, max int, source_hash text, test_install boolean)
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_range record;
  v_client jsonb := coalesce(p_client, '{}'::jsonb);
  v jsonb;
begin
  if p_protocol is null then
    perform ripresa.invalid('protocol', 'must not be null');
  end if;
  if jsonb_typeof(v_client) <> 'object' then
    perform ripresa.invalid('client', 'must be a JSON object');
  end if;
  v_client := ripresa.check_json('client', v_client, 4096);
  v := ripresa.opt(v_client, 'sdk');
  if v is not null then
    perform ripresa.json_text('client.sdk', v, 255);
  end if;
  v := ripresa.opt(v_client, 'version');
  if v is not null then
    perform ripresa.json_text('client.version', v, 255);
  end if;
  select r.min, r.max into v_range from ripresa_v1.protocol_range() as r;
  if p_protocol < v_range.min or p_protocol > v_range.max then
    raise exception using errcode = 'RP002',
      message = format('protocol: this installation speaks protocols %s to %s, not %s',
        v_range.min, v_range.max, p_protocol);
  end if;
  return query
    select v_range.min, v_range.max, i.source_hash, i.test_install
    from ripresa.installation as i;
end $$;

-- Records an administrative action (contract, "Roles, privileges and audit"): the authenticated
-- caller (session_user, whatever role SECURITY DEFINER runs as) and who it says it acts for: the
-- function's
-- on_behalf_of option, else the session's ripresa.on_behalf_of setting (1–255 bytes), which also
-- attributes actions without such an option, like put_queue. Details never hold payloads,
-- results, errors or checkpoint values (E20). Returns the row's id, which cancel and resume keep
-- as the task's current administrative event (tasks.audit_id).
create function ripresa.audit(p_action text, p_task_id uuid, p_on_behalf_of text, p_details jsonb)
returns uuid
language plpgsql
as $$
declare
  v_on_behalf_of text := p_on_behalf_of;
  v_id uuid := ripresa.uuidv7();
begin
  if v_on_behalf_of is null then
    v_on_behalf_of := nullif(current_setting('ripresa.on_behalf_of', true), '');
    if v_on_behalf_of is not null then
      perform ripresa.check_text('ripresa.on_behalf_of', v_on_behalf_of, 255);
    end if;
  end if;
  insert into ripresa.audit (id, at, actor, on_behalf_of, action, task_id, details)
  values (v_id, ripresa.now(), session_user, v_on_behalf_of, p_action, p_task_id,
          coalesce(p_details, '{}'));
  return v_id;
end $$;

-- put_queue (100_queues.sql) changes queue settings; this trigger audits every change, so the
-- function needn't know about auditing. Only settings count: creating a queue with defaults (as
-- enqueue does) or a call that changes nothing isn't recorded, and neither will be columns added
-- later that aren't settings. Every setting put_queue accepts is one, the flow-control limits
-- and rate limits (contract: "Flow control (E09)", "Rate limits") included: the record names each one
-- that changed, with its old and new value (JSON null for a limit removed or not set).
create function ripresa.audit_queue_settings() returns trigger
language plpgsql
as $$
declare
  v_old jsonb := to_jsonb(old);
  v_new jsonb := to_jsonb(new);
  v_changes jsonb := '{}';
  v_setting text;
begin
  foreach v_setting in array array['paused', 'retention_ms', 'default_max_attempts', 'default_retry',
    'default_lease_ms', 'max_running', 'max_running_per_key', 'keep_slots', 'keep_slots_per_key',
    'max_outstanding', 'default_max_losses', 'rate_limit', 'rate_interval_ms', 'rate_burst',
    'rate_limit_per_key', 'rate_interval_ms_per_key', 'rate_burst_per_key', 'max_task_messages',
    'max_task_children', 'max_log_entries'] loop
    if v_old -> v_setting is distinct from v_new -> v_setting then
      v_changes := v_changes || jsonb_build_object(v_setting,
        jsonb_build_object('from', v_old -> v_setting, 'to', v_new -> v_setting));
    end if;
  end loop;
  if v_changes <> '{}' then
    perform ripresa.audit('put_queue', null, null, jsonb_build_object('queue', new.name, 'changes', v_changes));
  end if;
  return null;
end $$;

-- The same settings as above.
create trigger queues_audit_settings
  after update on ripresa.queues
  for each row when ((old.paused, old.retention_ms, old.default_max_attempts, old.default_retry,
                      old.default_lease_ms, old.max_running, old.max_running_per_key, old.keep_slots,
                      old.keep_slots_per_key, old.max_outstanding, old.default_max_losses, old.rate_limit,
                      old.rate_interval_ms, old.rate_burst, old.rate_limit_per_key, old.rate_interval_ms_per_key,
                      old.rate_burst_per_key, old.max_task_messages, old.max_task_children, old.max_log_entries)
                     is distinct from
                     (new.paused, new.retention_ms, new.default_max_attempts, new.default_retry,
                      new.default_lease_ms, new.max_running, new.max_running_per_key, new.keep_slots,
                      new.keep_slots_per_key, new.max_outstanding, new.default_max_losses, new.rate_limit,
                      new.rate_interval_ms, new.rate_burst, new.rate_limit_per_key, new.rate_interval_ms_per_key,
                      new.rate_burst_per_key, new.max_task_messages, new.max_task_children, new.max_log_entries))
  execute function ripresa.audit_queue_settings();

-- A task's status; no row when the task is unknown. losses and max_losses are the recovery budget
-- (revised OI-14): lost leases, which failures never counts. Over both places (E17, P1, Read): the
-- live table first, then the finished table, then the overflow table, stopping at the first hit,
-- each a statement of this STABLE function, so all three under the calling query's one snapshot,
-- which sees a moving task in exactly one of them.
-- PL/pgSQL with a generic plan, not language sql: before PostgreSQL 18 a SQL function is planned
-- afresh on every call, and the SDKs' read then took its cold 59 relation locks at P = 12 each time;
-- a session's cached generic plan takes the lookup's 5 + 2P (B6, docs/performance/history-reads.md).
-- One statement a place, not one over all three: a cached plan locks every relation of its
-- statement, so a finished task's read locks the live table and its key, then ripresa.finished, each
-- partition and its key, 3 + 2P, and the overflow table only on a miss: 15 at the default cap of 6,
-- within 15 to 17's 16 fast-path slots, where one statement took 17 and contended on the lock
-- manager (B6).
-- The plan outlives the statistics it was made with: one made while a bucket's partition was empty
-- read it sequentially once it filled, so every place is probed by its key whatever they say.
create function ripresa_v1.task(p_task_id uuid)
returns table (
  task_id uuid, queue text, task text, state text, result jsonb, error jsonb, epoch bigint,
  failures int, max_attempts int, run_at timestamptz, enqueued_at timestamptz,
  finished_at timestamptz, cancel_requested boolean, losses int, max_losses int)
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set plan_cache_mode = force_generic_plan
as $$
#variable_conflict use_column
begin
  return query
  select t.id, t.queue, t.task, t.state, t.result, t.error, t.epoch, t.failures, t.max_attempts,
         t.run_at, t.enqueued_at, t.finished_at, t.cancel_requested, t.losses, t.max_losses
  from ripresa.tasks as t
  where t.id = p_task_id;
  if found then
    return;
  end if;
  return query
  select t.id, t.queue, t.task, t.state, t.result, t.error, t.epoch, t.failures, t.max_attempts,
         t.run_at, t.enqueued_at, t.finished_at, t.cancel_requested, t.losses, t.max_losses
  from ripresa.finished as t
  where t.id = p_task_id
  limit 1;
  if found then
    return;
  end if;
  return query
  select t.id, t.queue, t.task, t.state, t.result, t.error, t.epoch, t.failures, t.max_attempts,
         t.run_at, t.enqueued_at, t.finished_at, t.cancel_requested, t.losses, t.max_losses
  from ripresa.finished_overflow as t
  where t.id = p_task_id;
end $$;

-- Cancels a task: at once unless it's running, when its lease holder sees cancel_requested at its
-- next renewal. Quarantined tasks cancel at once too. Audited, the row the task's current
-- administrative event (tasks.audit_id), set under the row lock.
-- Options: on_behalf_of (who asked, 1–255 bytes), reason (1–1,000 bytes).
-- Status: cancelled, cancel_requested, already_finished or not_found.
create function ripresa_v1.cancel(p_task_id uuid, p_options jsonb default '{}')
returns text
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_now timestamptz;
  v_opts jsonb;
  v jsonb;
  v_on_behalf_of text;
  v_reason text;
  v_task ripresa.tasks;
  v_status text;
  v_audit_id uuid;
begin
  if p_task_id is null then
    perform ripresa.invalid('task_id', 'must not be null');
  end if;
  v_opts := ripresa.check_options('options', p_options, array['on_behalf_of', 'reason']);
  v := ripresa.opt(v_opts, 'on_behalf_of');
  if v is not null then
    v_on_behalf_of := ripresa.json_text('options.on_behalf_of', v, 255);
  end if;
  v := ripresa.opt(v_opts, 'reason');
  if v is not null then
    v_reason := ripresa.json_text('options.reason', v, 1000);
  end if;
  -- A finished task has left ripresa.tasks (E17, P1: LeaseCall answers from the finished row, found
  -- by one statement over both places; one that moved back meanwhile is locked again, review F13).
  loop
    select * into v_task from ripresa.tasks as t where t.id = p_task_id for no key update;
    exit when found;
    case ripresa.history_place(p_task_id)
      when 'finished' then return 'already_finished';
      when 'live' then null;
      else return 'not_found';
    end case;
  end loop;
  -- The time of the transition: the fence clock, read once the row is locked (section 1).
  v_now := ripresa.fence_now();
  if v_task.state in ('succeeded', 'failed', 'cancelled') then
    return 'already_finished';
  end if;
  v_status := case when v_task.state = 'running' then 'cancel_requested' else 'cancelled' end;
  v_audit_id := ripresa.audit('cancel', p_task_id, v_on_behalf_of,
    jsonb_build_object('from', v_task.state, 'status', v_status, 'reason', v_reason));
  -- The first request starts the clock of the enforced cancellation (E05, OI-7), from the fence
  -- time after the lock; a repeated cancel or a renewal never postpones it.
  perform ripresa.request_cancel(p_task_id, v_now);
  if v_task.state = 'running' then
    update ripresa.tasks as t set audit_id = v_audit_id where t.id = p_task_id;
  else
    update ripresa.tasks as t set state = 'cancelled', entered_by = ripresa.entered_code('cancel'),
      entered_at = v_now, finished_at = v_now, rate_admitted = false,
      expire_at = ripresa.add_ms(v_now, (select q.retention_ms from ripresa.queues as q where q.name = t.queue)),
      audit_id = v_audit_id
    where t.id = p_task_id;
  end if;
  return v_status;
end $$;

-- Resumes a quarantined, failed or cancelled task: ready now, keeping its checkpoints, with a
-- fresh attempt budget and recovery budget (failures = losses = 0, reset_epoch = epoch; the epoch
-- itself never goes back, revised OI-14) and no start or total deadline. Audited, with the counts
-- it cleared and the epoch it reset at, the row the task's current administrative event
-- (tasks.audit_id), set in the same update.
-- Options: on_behalf_of (who asked, 1–255 bytes), reason (1–1,000 bytes).
-- Status: resumed, not_resumable (another state) or not_found, as well for a task whose deletion
-- retention began (tasks.deleting, 430_tick_retention.sql): part of its history is gone, so it is
-- gone. The mark is read from the row this call locks: under REPEATABLE READ or SERIALIZABLE a
-- snapshot that predates it gets 40001.
create function ripresa_v1.resume(p_task_id uuid, p_options jsonb default '{}')
returns text
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_now timestamptz;
  v_opts jsonb;
  v jsonb;
  v_on_behalf_of text;
  v_reason text;
  v_task ripresa.tasks;
  v_audit_id uuid;
begin
  if p_task_id is null then
    perform ripresa.invalid('task_id', 'must not be null');
  end if;
  v_opts := ripresa.check_options('options', p_options, array['on_behalf_of', 'reason']);
  v := ripresa.opt(v_opts, 'on_behalf_of');
  if v is not null then
    v_on_behalf_of := ripresa.json_text('options.on_behalf_of', v, 255);
  end if;
  v := ripresa.opt(v_opts, 'reason');
  if v is not null then
    v_reason := ripresa.json_text('options.reason', v, 1000);
  end if;

  -- A finished task is in its bucket (E17, P1, Resume): its finished row's lock first, in a
  -- statement of its own, then, in later ones, the move back of the task and its history. When both
  -- lookups miss, it moved between them: looked for again until one statement over both places
  -- answers (review F13).
  loop
    select * into v_task from ripresa.tasks as t where t.id = p_task_id for no key update;
    exit when found;
    -- A final parent's final_parents row before its finished row (review A5): the cascade takes the
    -- side row first (cascade_done, 530_wait_jobs.sql) and then writes the finished row
    -- (cascade_clear_rows), and history_move_back deletes the side row after the finished row's lock,
    -- so a resume that took the finished row first and a cascade that took the side row first waited
    -- for each other. Taken first, a resume waits for a cascade holding the row before it holds
    -- anything the cascade needs, and a cascade's SKIP LOCKED passes over the row a resume holds.
    perform 1 from ripresa.final_parents as p where p.task_id = p_task_id for update;
    v_task := (ripresa.history_locate(p_task_id, false)).o_task;
    exit when v_task.id is not null;
    exit when ripresa.history_place(p_task_id) is null;
  end loop;
  if v_task.id is null then
    return 'not_found';
  end if;
  if v_task.state in ('succeeded', 'failed', 'cancelled') then
    -- Its finished row, locked.
    if v_task.deleting then
      return 'not_found';
    end if;
    if v_task.state not in ('quarantined', 'failed', 'cancelled') then
      return 'not_resumable';
    end if;
    if not ripresa.history_move_back(p_task_id) then
      return 'not_found';
    end if;
    select * into v_task from ripresa.tasks as t where t.id = p_task_id for no key update;
  end if;
  if v_task.deleting then
    return 'not_found';
  end if;
  if v_task.state not in ('quarantined', 'failed', 'cancelled') then
    return 'not_resumable';
  end if;
  -- Ready from the fence clock, read once the row is locked (section 1).
  v_now := ripresa.fence_now();
  -- Not the task's error: workers write it, and it may quote the payload.
  v_audit_id := ripresa.audit('resume', p_task_id, v_on_behalf_of, jsonb_build_object(
    'from', v_task.state, 'reason', v_reason, 'failures', v_task.failures, 'losses', v_task.losses,
    'epoch', v_task.epoch));
  update ripresa.tasks as t set
    state = 'ready', entered_by = ripresa.entered_code('resume'), entered_at = v_now,
    run_at = v_now, failures = 0, losses = 0, reset_epoch = t.epoch, cancel_requested = false, result = null,
    finished_at = null, expire_at = null, start_deadline_at = null, total_deadline_at = null,
    audit_id = v_audit_id
  where t.id = p_task_id;
  -- A resumed task holds its idempotency key again.
  update ripresa.idempotency_keys as k set expires_at = null
  where k.task_id = p_task_id and k.expires_at is not null;
  return 'resumed';
end $$;

-- Runs a finished task again, as a new task (CLI slice 6, item 10): the original's queue, task,
-- handler version, payload, headers but the engine's reserved ones (ripresa-schedule and
-- ripresa-fire-at, a schedule occurrence's), priority, max_attempts and retry policy, run_ms and
-- progress_ms, and concurrency key; ready now, with no idempotency key (the original's reservation
-- is the original's), no parent and no start or total deadline, and admitted as any enqueue is
-- (enqueue_checked: max_outstanding counts it or refuses it with RP001, a concurrency limit holds
-- it). The original is read under a share lock, so a cancel, resume or purge of it waits, and is
-- left as it was. Only a finished task reruns (succeeded, failed or cancelled): an unfinished one
-- is its worker's, or resume's when quarantined; one that retention or purge deleted is gone with
-- its payload, and so is one whose deletion retention began (tasks.deleting, read from the row
-- this call locks: a snapshot that predates the mark gets 40001). Audited 'rerun' on the new task,
-- with the original's id (rerun_of).
-- Options: on_behalf_of (who asked, 1–255 bytes), reason (1–1,000 bytes).
-- Returns (status, task_id): rerun and the new task's id, or not_finished or not_found and null.
create function ripresa_v1.rerun(p_task_id uuid, p_options jsonb default '{}')
returns table (status text, task_id uuid)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_now timestamptz := ripresa.now();
  v_opts jsonb;
  v jsonb;
  v_on_behalf_of text;
  v_reason text;
  v_task ripresa.tasks;
  r ripresa.enqueue_request;
  v_new uuid;
begin
  if p_task_id is null then
    perform ripresa.invalid('task_id', 'must not be null');
  end if;
  v_opts := ripresa.check_options('options', p_options, array['on_behalf_of', 'reason']);
  v := ripresa.opt(v_opts, 'on_behalf_of');
  if v is not null then
    v_on_behalf_of := ripresa.json_text('options.on_behalf_of', v, 255);
  end if;
  v := ripresa.opt(v_opts, 'reason');
  if v is not null then
    v_reason := ripresa.json_text('options.reason', v, 1000);
  end if;
  -- A finished task is in its bucket (E17, P1). When both lookups miss, it moved between them (a
  -- resume moved it back while this waited for its finished row): looked for again until one
  -- statement over both places answers, as resume does (review A2).
  loop
    select * into v_task from ripresa.tasks as t where t.id = p_task_id for share;
    exit when found;
    v_task := (ripresa.history_locate(p_task_id, true)).o_task;
    exit when v_task.id is not null;
    exit when ripresa.history_place(p_task_id) is null;
  end loop;
  if v_task.id is null or v_task.deleting then
    status := 'not_found';
    return next;
    return;
  end if;
  if v_task.state not in ('succeeded', 'failed', 'cancelled') then
    status := 'not_finished';
    return next;
    return;
  end if;
  r.queue := v_task.queue;
  r.task := v_task.task;
  r.payload := v_task.payload;
  r.run_at := v_now;
  r.priority := v_task.priority;
  r.max_attempts := v_task.max_attempts;
  r.retry := v_task.retry;
  r.handler_version := v_task.handler_version;
  r.headers := coalesce((select jsonb_object_agg(h.key, h.value) from jsonb_each(v_task.headers) as h (key, value)
                         where not starts_with(h.key, 'ripresa-')), '{}'::jsonb);
  r.run_ms := v_task.run_ms;
  r.progress_ms := v_task.progress_ms;
  r.notify_result := false;
  r.concurrency_key := v_task.flow_key;
  v_new := (ripresa.enqueue_checked(r, v_now)).o_task_id;
  perform ripresa.audit('rerun', v_new, v_on_behalf_of, jsonb_build_object('rerun_of', p_task_id, 'reason', v_reason));
  status := 'rerun';
  task_id := v_new;
  return next;
end $$;

-- Registers or re-registers a worker. Info: queues (names), capabilities ([{"task", "version"}]),
-- sdk (1–255 bytes), host (1–255 bytes), pid (integer).
create function ripresa_v1.register_worker(p_worker_id uuid, p_info jsonb)
returns void
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_now timestamptz := ripresa.now();
  v_info jsonb;
  v jsonb;
  v_queues text[] := '{}';
  v_caps jsonb := '[]';
  v_sdk text;
  v_host text;
  v_pid bigint;
begin
  if p_worker_id is null then
    perform ripresa.invalid('worker_id', 'must not be null');
  end if;
  v_info := ripresa.check_options('info', p_info, array['queues', 'capabilities', 'sdk', 'host', 'pid']);
  v := ripresa.opt(v_info, 'queues');
  if v is not null then
    if jsonb_typeof(v) <> 'array' or jsonb_array_length(v) > 1000 then
      perform ripresa.invalid('info.queues', 'must be a JSON array of at most 1000 queue names');
    end if;
    for i in 0 .. jsonb_array_length(v) - 1 loop
      v_queues := v_queues || ripresa.json_name(format('info.queues[%s]', i), v -> i);
    end loop;
  end if;
  v := ripresa.opt(v_info, 'capabilities');
  if v is not null then
    perform ripresa.parse_capabilities('info.capabilities', v);
    v_caps := v;
  end if;
  v := ripresa.opt(v_info, 'sdk');
  if v is not null then
    v_sdk := ripresa.json_text('info.sdk', v, 255);
  end if;
  v := ripresa.opt(v_info, 'host');
  if v is not null then
    v_host := ripresa.json_text('info.host', v, 255);
  end if;
  v := ripresa.opt(v_info, 'pid');
  if v is not null then
    v_pid := ripresa.json_int('info.pid', v, 0, 9007199254740991);
  end if;
  insert into ripresa.workers as w (
    id, queues, capabilities, sdk, host, pid, draining, registered_at, last_seen_at)
  values (p_worker_id, v_queues, v_caps, v_sdk, v_host, v_pid, false, v_now, v_now)
  on conflict (id) do update set
    queues = excluded.queues, capabilities = excluded.capabilities, sdk = excluded.sdk,
    host = excluded.host, pid = excluded.pid, draining = false, registered_at = excluded.registered_at,
    last_seen_at = excluded.last_seen_at;
end $$;

-- Records that a worker is alive, and whether it's draining (finishing its tasks, claiming no
-- more). An unregistered worker is registered with empty info.
create function ripresa_v1.heartbeat_worker(p_worker_id uuid, p_draining boolean default false)
returns void
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_now timestamptz := ripresa.now();
begin
  if p_worker_id is null then
    perform ripresa.invalid('worker_id', 'must not be null');
  end if;
  if p_draining is null then
    perform ripresa.invalid('draining', 'must not be null');
  end if;
  insert into ripresa.workers as w (id, draining, registered_at, last_seen_at)
  values (p_worker_id, p_draining, v_now, v_now)
  on conflict (id) do update set draining = excluded.draining, last_seen_at = excluded.last_seen_at;
end $$;
