-- Durable operations: checkpoints by sequence number, and durable sleep.

create function ripresa.check_seq(p_seq int) returns void
language plpgsql stable parallel safe
as $$
begin
  perform ripresa.check_int('seq', p_seq, 0, 2147483647);
end $$;

-- The run's checkpoints after p_after_seq, in seq order, in pages of p_limit (1 to 1,000).
-- Read without a lease, so a worker can prefetch while it replays.
create function ripresa_v1.checkpoints(
  p_task_id uuid, p_after_seq int default -1, p_limit int default 1000)
returns table (seq int, kind text, name text, value jsonb, created_at timestamptz)
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
begin
  if p_task_id is null then
    perform ripresa.invalid('task_id', 'must not be null');
  end if;
  perform ripresa.check_int('after_seq', p_after_seq, -1, 2147483647);
  perform ripresa.check_int('limit', p_limit, 1, 1000);
  -- A live task's are live (E17, P1, Read: a worker's replay never opens the finished tables); a
  -- finished one's are in its bucket's twin and, while its move left some pending (or it is in the
  -- overflow table), the live table, each row in one place. Both statements share the caller's
  -- snapshot (STABLE).
  if exists (select 1 from ripresa.tasks as t where t.id = p_task_id) then
    return query
      select c.seq, c.kind, c.name, c.value, c.created_at
      from ripresa.checkpoints as c
      where c.task_id = p_task_id and c.seq > p_after_seq
      order by c.seq
      limit p_limit;
    return;
  end if;
  return query
    select c.seq, c.kind, c.name, c.value, c.created_at from (
      select c.seq, c.kind, c.name, c.value, c.created_at
      from ripresa.checkpoints as c
      where c.task_id = p_task_id and c.seq > p_after_seq
      union all
      select c.seq, c.kind, c.name, c.value, c.created_at
      from ripresa.finished_checkpoints as c
      where c.task_id = p_task_id and c.seq > p_after_seq
    ) as c
    order by c.seq
    limit p_limit;
end $$;

-- Checkpoint kinds and their values. put_checkpoint writes only steps. Every other kind (sleep,
-- wait, spawn, send, receive, patch, transaction) belongs to the engine: only its own function
-- writes it, after validating the value's schema, so a replay can trust what it reads back.

-- A step's value: exactly one of {"ok": <value>}, what the step returned, and
-- {"error": <error object>}, what it raised when the handler survived the failure, so that a
-- replay raises it again. The whole value is in the value profile.
create function ripresa.check_step_value(p_field text, p_value jsonb) returns jsonb
language plpgsql stable parallel safe
as $$
begin
  if jsonb_typeof(p_value) is distinct from 'object' then
    perform ripresa.invalid(p_field, 'must be {"ok": <value>} or {"error": <error object>}');
  end if;
  if not ((p_value ? 'ok' and p_value - 'ok' = '{}'::jsonb)
          or (p_value ? 'error' and p_value - 'error' = '{}'::jsonb)) then
    perform ripresa.invalid(p_field, 'must be {"ok": <value>} or {"error": <error object>}');
  end if;
  if p_value ? 'error' then
    perform ripresa.check_error(p_field || '.error', p_value -> 'error');
  end if;
  return ripresa.check_json(p_field, p_value);
end $$;

-- A sleep's value, {"wake_at": "<ISO 8601 with a UTC offset or Z>"} and nothing else: returns the
-- wake time, or raises 22023.
create function ripresa.sleep_wake_at(p_field text, p_value jsonb) returns timestamptz
language plpgsql stable parallel safe
as $$
begin
  if jsonb_typeof(p_value) is distinct from 'object' then
    perform ripresa.invalid(p_field, 'must be {"wake_at": "<ISO 8601 timestamp with a UTC offset or Z>"}');
  end if;
  if not (p_value ? 'wake_at' and p_value - 'wake_at' = '{}'::jsonb) then
    perform ripresa.invalid(p_field, 'must be {"wake_at": "<ISO 8601 timestamp with a UTC offset or Z>"}');
  end if;
  return ripresa.json_timestamp(p_field || '.wake_at', p_value -> 'wake_at');
end $$;

-- Checks a checkpoint's value against its kind's schema, raising a data exception (22023) when it
-- doesn't fit: a step's envelope, a sleep's {"wake_at"}. The kinds whose functions later epics add
-- (E06, E08, E11) are held to the JSON profile here; each epic replaces this function to check its
-- kinds' schemas too.
create function ripresa.check_checkpoint_value(p_field text, p_kind text, p_value jsonb)
returns void
language plpgsql stable
as $$
begin
  case p_kind
    when 'step' then
      perform ripresa.check_step_value(p_field, p_value);
    when 'sleep' then
      perform ripresa.sleep_wake_at(p_field, p_value);
    else
      perform ripresa.check_json(p_field, p_value);
  end case;
end $$;

-- A stored checkpoint, checked against its kind's schema before a lease-owned call returns it or
-- acts on it. NULL when it's valid; else the error that quarantines the task, which names the
-- checkpoint but not its value: {"type": "corrupt_checkpoint", "message", "seq", "kind", "name"}.
create function ripresa.corrupt_checkpoint(p_stored ripresa.checkpoints) returns jsonb
language plpgsql stable
as $$
begin
  perform ripresa.check_checkpoint_value(
    format('checkpoints[%s].value', p_stored.seq), p_stored.kind, p_stored.value);
  return null;
exception when data_exception then
  return jsonb_build_object('type', 'corrupt_checkpoint', 'message', sqlerrm,
    'seq', p_stored.seq, 'kind', p_stored.kind, 'name', p_stored.name);
end $$;

-- Stores the result of step p_seq. The first write wins: when p_seq already holds the same kind
-- and name the status is exists, and when it holds another kind or name (the replay diverged) it
-- is conflict; both return the stored value, once it has passed its kind's schema. A stored value
-- that doesn't quarantines the task instead (quarantined, and the lease is released). p_kind must
-- be step.
create function ripresa_v1.put_checkpoint(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_seq int, p_kind text, p_name text,
  p_value jsonb)
returns table (status text, value jsonb)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_lock record;
  v_now timestamptz;
  v_value jsonb;
  v_task ripresa.tasks;
  v_stored ripresa.checkpoints;
  v_corrupt jsonb;
begin
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  perform ripresa.check_seq(p_seq);
  if p_kind is distinct from 'step' then
    perform ripresa.invalid('kind', 'must be step: the engine writes sleep, wait, spawn, send, '
      || 'receive, patch, transaction and log checkpoints itself');
  end if;
  perform ripresa.check_text('name', p_name, 255);
  v_value := ripresa.check_step_value('value', p_value);

  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  v_now := v_lock.o_now;
  if v_task.id is null then
    -- A repeat of the call that quarantined the task over a corrupt checkpoint gets that response
    -- again. Its arguments, the value included, are hashed only when such a call ended the attempt.
    if exists (select 1 from ripresa.attempts as a
               where a.task_id = p_task_id and a.epoch = p_epoch and a.lease_token = p_lease_token
                 and a.operation = 'put_checkpoint') then
      status := (ripresa.recorded_response(p_task_id, p_epoch, p_lease_token, 'put_checkpoint',
        ripresa.request_hash(jsonb_build_array(p_seq, p_kind, p_name, v_value)))).o_status;
    end if;
    status := coalesce(status, 'lease_lost');
    return next;
    return;
  end if;
  insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
  values (p_task_id, p_seq, p_kind, p_name, v_value, p_epoch, v_now)
  on conflict (task_id, seq) do nothing;
  if found then
    -- Durable progress, for the progress deadline. progress_at is in no index: a HOT update.
    if v_task.progress_ms is not null then
      update ripresa.tasks as t set progress_at = v_now where t.id = p_task_id;
    end if;
    status := 'stored';
    value := v_value;
    return next;
    return;
  end if;
  select * into v_stored from ripresa.checkpoints as c where c.task_id = p_task_id and c.seq = p_seq;
  -- What's stored is checked against its kind's schema before it's returned: a corrupt value
  -- quarantines the task, at the time read after the lock, rather than reaching a replay.
  v_corrupt := ripresa.corrupt_checkpoint(v_stored);
  if v_corrupt is not null then
    perform ripresa.end_running(p_task_id, p_epoch, 'quarantined', 'quarantined', null, v_now, v_corrupt,
      null, null, p_lease_token, 'put_checkpoint',
      ripresa.request_hash(jsonb_build_array(p_seq, p_kind, p_name, v_value)), 'quarantined', null);
    status := 'quarantined';
    return next;
    return;
  end if;
  status := case when v_stored.kind = p_kind and v_stored.name = p_name then 'exists' else 'conflict' end;
  value := v_stored.value;
  return next;
end $$;

-- Durable sleep: writes the checkpoint {"wake_at"} for p_seq, sets the task scheduled at wake_at
-- (ready when that's already past) and releases the lease, in one transaction. Exactly one of
-- p_wake_at and p_delay_ms; a delay counts from the fence clock read after the task's row lock.
-- When p_seq already holds this sleep (a replay), its stored wake_at wins: a replay before that
-- time suspends until it, and one at or after it answers elapsed, with that wake_at, and changes
-- nothing, so the handler goes on under its lease (T8). Status: suspended, elapsed, cancelled (a
-- cancellation was pending), conflict (p_seq holds another operation; nothing changes),
-- quarantined (p_seq holds this sleep, but its stored value is corrupt) or lease_lost.
-- Cancellation and corruption are checked before elapsed.
create function ripresa_v1.sleep(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_seq int, p_name text,
  p_wake_at timestamptz default null, p_delay_ms bigint default null)
returns table (status text, wake_at timestamptz)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_lock record;
  v_now timestamptz;
  v_wake timestamptz;
  v_task ripresa.tasks;
  v_stored ripresa.checkpoints;
  v_replay boolean := false;
  v_corrupt jsonb;
  v_hash bytea;
  v_recorded record;
begin
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  perform ripresa.check_seq(p_seq);
  perform ripresa.check_text('name', p_name, 255);
  if (p_wake_at is null) = (p_delay_ms is null) then
    perform ripresa.invalid('wake_at', 'set exactly one of wake_at and delay_ms');
  end if;
  if p_wake_at is not null then
    perform ripresa.check_timestamp('wake_at', p_wake_at);
  else
    perform ripresa.check_int('delay_ms', p_delay_ms, 0, ripresa.max_duration_ms());
  end if;
  v_hash := ripresa.request_hash(jsonb_build_array(p_seq, p_name, ripresa.iso(p_wake_at), p_delay_ms));

  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  v_now := v_lock.o_now;
  if v_task.id is null then
    -- A repeat of the sleep that ended this attempt gets its response again, wake_at included.
    v_recorded := ripresa.recorded_response(p_task_id, p_epoch, p_lease_token, 'sleep', v_hash);
    status := coalesce(v_recorded.o_status, 'lease_lost');
    wake_at := v_recorded.o_at;
    return next;
    return;
  end if;
  v_wake := coalesce(p_wake_at, ripresa.add_ms(v_now, p_delay_ms));
  insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
  values (p_task_id, p_seq, 'sleep', p_name, jsonb_build_object('wake_at', ripresa.iso(v_wake)),
          p_epoch, v_now)
  on conflict (task_id, seq) do nothing;
  if not found then
    v_replay := true;
    select * into v_stored from ripresa.checkpoints as c where c.task_id = p_task_id and c.seq = p_seq;
    if v_stored.kind <> 'sleep' or v_stored.name <> p_name then
      status := 'conflict';
      return next;
      return;
    end if;
    -- Only this function writes sleeps, but what's stored is checked again before it's trusted:
    -- corrupt data quarantines the task, rather than raising or waking it at a wrong time.
    begin
      v_wake := ripresa.sleep_wake_at(format('checkpoints[%s].value', p_seq), v_stored.value);
    exception when data_exception then
      v_corrupt := jsonb_build_object('type', 'corrupt_checkpoint', 'message', sqlerrm,
        'seq', p_seq, 'kind', 'sleep', 'name', p_name);
    end;
  end if;

  if v_corrupt is not null and not v_task.cancel_requested then
    perform ripresa.end_running(p_task_id, p_epoch, 'quarantined', 'quarantined', null, v_now, v_corrupt,
      null, null, p_lease_token, 'sleep', v_hash, 'quarantined', null);
    status := 'quarantined';
    return next;
    return;
  end if;
  if v_task.cancel_requested then
    perform ripresa.end_running(p_task_id, p_epoch, 'suspended', 'cancelled', null, v_now, null, null, null,
      p_lease_token, 'sleep', v_hash, 'cancelled', null);
    status := 'cancelled';
    return next;
    return;
  end if;
  -- A replay at or after the stored wake time, by the clock read after the lock: the sleep is
  -- over. Nothing is written and the attempt goes on, whatever time the SDK compared.
  if v_replay and v_wake <= v_now then
    status := 'elapsed';
    wake_at := v_wake;
    return next;
    return;
  end if;
  perform ripresa.end_running(p_task_id, p_epoch, 'suspended',
    case when v_wake <= v_now then 'ready' else 'scheduled' end, v_wake, v_now, null, null, null,
    p_lease_token, 'sleep', v_hash, 'suspended', v_wake);
  status := 'suspended';
  wake_at := v_wake;
  return next;
end $$;
