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

create function ripresa.audit(p_action text, p_task_id uuid, p_on_behalf_of text, p_details jsonb)
returns void
language sql
as $$
  insert into ripresa.audit (id, at, actor, on_behalf_of, action, task_id, details)
  values (ripresa.uuidv7(), ripresa.now(), session_user, p_on_behalf_of, p_action, p_task_id,
          coalesce(p_details, '{}'))
$$;

-- A task's status; no row when the task is unknown.
create function ripresa_v1.task(p_task_id uuid)
returns table (
  task_id uuid, queue text, task text, state text, result jsonb, error jsonb, epoch bigint,
  failures int, max_attempts int, run_at timestamptz, enqueued_at timestamptz,
  finished_at timestamptz, cancel_requested boolean)
language sql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
  select t.id, t.queue, t.task, t.state, t.result, t.error, t.epoch, t.failures, t.max_attempts,
         t.run_at, t.enqueued_at, t.finished_at, t.cancel_requested
  from ripresa.tasks as t
  where t.id = p_task_id
$$;

-- Cancels a task: at once unless it's running, when its lease holder sees cancel_requested at its
-- next renewal. Quarantined tasks cancel at once too. Audited.
-- Status: cancelled, cancel_requested, already_finished or not_found.
create function ripresa_v1.cancel(p_task_id uuid)
returns text
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_now timestamptz := ripresa.now();
  v_task ripresa.tasks;
  v_status text;
begin
  if p_task_id is null then
    perform ripresa.invalid('task_id', 'must not be null');
  end if;
  select * into v_task from ripresa.tasks as t where t.id = p_task_id for no key update;
  if not found then
    return 'not_found';
  end if;
  if v_task.state in ('succeeded', 'failed', 'cancelled') then
    return 'already_finished';
  end if;
  if v_task.state = 'running' then
    update ripresa.tasks as t set cancel_requested = true where t.id = p_task_id;
    v_status := 'cancel_requested';
  else
    update ripresa.tasks as t set state = 'cancelled', cancel_requested = true, finished_at = v_now
    where t.id = p_task_id;
    v_status := 'cancelled';
  end if;
  perform ripresa.audit('cancel', p_task_id, null,
    jsonb_build_object('from', v_task.state, 'status', v_status));
  return v_status;
end $$;

-- Resumes a quarantined, failed or cancelled task: ready now, keeping its checkpoints, with a
-- fresh attempt budget (failures = 0) and no start or total deadline. Audited.
-- Options: on_behalf_of (who asked, 1–255 bytes), reason (1–1,000 bytes).
-- Status: resumed, not_resumable (another state) or not_found.
create function ripresa_v1.resume(p_task_id uuid, p_options jsonb default '{}')
returns text
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_now timestamptz := ripresa.now();
  v_opts jsonb;
  v jsonb;
  v_on_behalf_of text;
  v_reason text;
  v_task ripresa.tasks;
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

  select * into v_task from ripresa.tasks as t where t.id = p_task_id for no key update;
  if not found then
    return 'not_found';
  end if;
  if v_task.state not in ('quarantined', 'failed', 'cancelled') then
    return 'not_resumable';
  end if;
  update ripresa.tasks as t set
    state = 'ready', run_at = v_now, failures = 0, cancel_requested = false, result = null,
    finished_at = null, start_deadline_at = null, total_deadline_at = null
  where t.id = p_task_id;
  -- A resumed task holds its idempotency key again.
  update ripresa.idempotency_keys as k set expires_at = null
  where k.task_id = p_task_id and k.expires_at is not null;
  perform ripresa.audit('resume', p_task_id, v_on_behalf_of, jsonb_build_object(
    'from', v_task.state, 'reason', v_reason, 'failures', v_task.failures, 'error', v_task.error));
  return 'resumed';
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
