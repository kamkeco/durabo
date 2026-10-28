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
  return query
    select c.seq, c.kind, c.name, c.value, c.created_at
    from ripresa.checkpoints as c
    where c.task_id = p_task_id and c.seq > p_after_seq
    order by c.seq
    limit p_limit;
end $$;

-- Stores the result of durable operation p_seq. The first write wins: when p_seq already holds
-- the same kind and name the status is exists, and when it holds another kind or name (the
-- replay diverged) it is conflict; both return the stored value.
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
begin
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  perform ripresa.check_seq(p_seq);
  if p_kind is null or p_kind not in (
      'step', 'sleep', 'wait', 'spawn', 'send', 'receive', 'patch', 'transaction') then
    perform ripresa.invalid('kind',
      'must be one of step, sleep, wait, spawn, send, receive, patch, transaction');
  end if;
  perform ripresa.check_text('name', p_name, 255);
  v_value := ripresa.check_json('value', p_value);

  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  v_now := v_lock.o_now;
  if v_task.id is null then
    status := 'lease_lost';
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
  status := case when v_stored.kind = p_kind and v_stored.name = p_name then 'exists' else 'conflict' end;
  value := v_stored.value;
  return next;
end $$;

-- Durable sleep: writes the checkpoint {"wake_at"} for p_seq, sets the task scheduled at wake_at
-- (ready when that's already past) and releases the lease, in one transaction. Exactly one of
-- p_wake_at and p_delay_ms; a delay counts from the fence clock read after the task's row lock.
-- When p_seq already holds this sleep,
-- its stored wake_at wins. Status: suspended, cancelled (a cancellation was pending), conflict
-- (p_seq holds another operation; nothing changes) or lease_lost.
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

  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  v_now := v_lock.o_now;
  if v_task.id is null then
    status := 'lease_lost';
    return next;
    return;
  end if;
  v_wake := coalesce(p_wake_at, ripresa.add_ms(v_now, p_delay_ms));
  insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
  values (p_task_id, p_seq, 'sleep', p_name, jsonb_build_object('wake_at', ripresa.iso(v_wake)),
          p_epoch, v_now)
  on conflict (task_id, seq) do nothing;
  if not found then
    select * into v_stored from ripresa.checkpoints as c where c.task_id = p_task_id and c.seq = p_seq;
    if v_stored.kind <> 'sleep' or v_stored.name <> p_name then
      status := 'conflict';
      return next;
      return;
    end if;
    v_wake := ripresa.check_timestamp('stored wake_at', (v_stored.value ->> 'wake_at')::timestamptz);
  end if;

  perform ripresa.end_attempt(p_task_id, p_epoch, 'suspended', null, v_now);
  if v_task.cancel_requested then
    perform ripresa.leave_running(p_task_id, 'cancelled', null, v_now);
    status := 'cancelled';
    return next;
    return;
  end if;
  perform ripresa.leave_running(p_task_id,
    case when v_wake <= v_now then 'ready' else 'scheduled' end, v_wake, v_now);
  status := 'suspended';
  wake_at := v_wake;
  return next;
end $$;
