-- Lease-owned transitions (contract section 3). Each one validates its input, then locks the task
-- row FOR NO KEY UPDATE, reads the fence clock (ripresa.fence_now()) and does nothing but return
-- lease_lost unless the task is running under this epoch and token with a lease that expires after
-- that time. Everything it writes commits in the same transaction, after the check, under the lock,
-- and every time it computes or records comes from that one reading of the clock.

create function ripresa.check_lease_args(p_task_id uuid, p_epoch bigint, p_lease_token uuid)
returns void
language plpgsql stable parallel safe
as $$
begin
  if p_task_id is null then
    perform ripresa.invalid('task_id', 'must not be null');
  end if;
  perform ripresa.check_int('epoch', p_epoch, 1, 9007199254740991);
  if p_lease_token is null then
    perform ripresa.invalid('lease_token', 'must not be null');
  end if;
end $$;

-- Locks the task row, then reads the fence clock, then the lease row, which it locks too (below).
-- Returns that time (o_now), which the caller uses for everything it decides or records, and the
-- task (o_task) when it is running under this epoch and token with a lease that expires after
-- o_now; o_task is NULL when the lease is lost. With p_skip_locked (renew, E03) it never waits for
-- the task row: a row another transaction holds is skipped, and o_busy is true when it exists (a
-- task that doesn't is lost); o_task is then NULL and nothing is locked.
create function ripresa.lock_lease(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_skip_locked boolean default false,
  out o_task ripresa.tasks, out o_now timestamptz, out o_busy boolean)
language plpgsql
as $$
declare
  v_task ripresa.tasks;
  v_expires timestamptz;
begin
  o_busy := false;
  if p_skip_locked then
    select * into v_task from ripresa.tasks as t where t.id = p_task_id for no key update skip locked;
    if v_task.id is null then
      -- Skipped or gone: a bare read tells them apart (a second probe only on this rare path).
      o_busy := exists (select from ripresa.tasks as t where t.id = p_task_id);
      o_now := ripresa.fence_now();
      return;
    end if;
  else
    select * into v_task from ripresa.tasks as t where t.id = p_task_id for no key update;
  end if;
  -- Read after the lock: a call that waited for the row sees the time it got it, so a lease that
  -- expired meanwhile stays expired.
  o_now := ripresa.fence_now();
  if v_task.id is null
     or v_task.state is distinct from 'running'
     or v_task.epoch is distinct from p_epoch
     or v_task.lease_token is distinct from p_lease_token then
    return;
  end if;
  -- Whoever writes a lease row holds the task row lock first, as this function now does, so the
  -- lease row's lock never waits for engine code (renew's skip included). It is taken because a renewal changes only the lease row, and can
  -- shorten the lease: under REPEATABLE READ or SERIALIZABLE a bare read would see the expiry as of
  -- the transaction's snapshot, and a lease shortened and expired since would pass. FOR SHARE makes
  -- a row changed after the snapshot raise 40001 instead (contract section 3, "Snapshots"); FOR KEY
  -- SHARE wouldn't, since it follows a no-key update to the new version without an error. The lock
  -- writes no new row version, and renew's update of the row it locked stays HOT.
  select l.expires_at into v_expires from ripresa.leases as l where l.task_id = p_task_id for share;
  if v_expires is null or v_expires <= o_now then
    return;
  end if;
  o_task := v_task;
end $$;

-- Ends the attempt of a running task (locked by the caller) and moves the task to p_state, the one
-- way an attempt ends outside tick's running job (E18, "Provenance at the transition point"). The
-- task changes in one update that also writes its provenance (entered_by = the attempt's outcome,
-- entered_at = p_now) and every column the transition changes, so the metric trigger reads the
-- whole transition from OLD and NEW and the attempt row and the delta can't disagree:
-- - p_error, when given, is the attempt's error and the task's;
-- - p_failures, the task's failures when given; p_result, its result when given;
-- - p_payload, given by continue_as_new only, starts the next run: that payload, p_version when
--   given, no failures or losses (reset_epoch = p_epoch, revised OI-14), result, error, start or
--   progress, and run + 1.
-- The lease is dropped; p_run_at, when given, is the new run_at. A final state fixes when
-- retention may delete the task (expire_at, E17), from its queue's retention now. A lease-owned
-- call also records the token it presented, its operation, its request hash and its response
-- (055_attempt_responses.sql); tick records none of them.
create function ripresa.end_running(
  p_task_id uuid, p_epoch bigint, p_outcome text, p_state text, p_run_at timestamptz, p_now timestamptz,
  p_error jsonb default null, p_failures int default null, p_result jsonb default null,
  p_lease_token uuid default null, p_operation text default null, p_request_hash bytea default null,
  p_response_status text default null, p_response_at timestamptz default null,
  p_payload jsonb default null, p_version int default null,
  p_wait_seq int default null, p_wait_name text default null)
returns void
language sql
as $$
  -- The attempt first: flow control's trigger on the task's update reads its outcome (a suspended
  -- attempt keeps its slots, 750_flow.sql). A suspension also records the registration's seq and
  -- name (p_wait_seq, p_wait_name), in the same update.
  update ripresa.attempts as a
  set ended_at = p_now, outcome = p_outcome, error = p_error, lease_token = p_lease_token,
      operation = p_operation, request_hash = p_request_hash, response_status = p_response_status,
      response_at = p_response_at, wait_seq = p_wait_seq, wait_name = p_wait_name
  where a.task_id = p_task_id and a.epoch = p_epoch;
  delete from ripresa.leases as l where l.task_id = p_task_id;
  update ripresa.tasks as t set
    state = p_state,
    entered_by = ripresa.entered_code(p_outcome),
    entered_at = p_now,
    run_at = coalesce(p_run_at, t.run_at),
    finished_at = case when p_state in ('succeeded', 'failed', 'cancelled') then p_now end,
    expire_at = case when p_state in ('succeeded', 'failed', 'cancelled')
                     then ripresa.add_ms(p_now, (select q.retention_ms from ripresa.queues as q where q.name = t.queue)) end,
    worker_id = null,
    lease_token = null,
    attempt_deadline_at = null,
    failures = case when p_payload is not null then 0 else coalesce(p_failures, t.failures) end,
    losses = case when p_payload is not null then 0 else t.losses end,
    reset_epoch = case when p_payload is not null then p_epoch else t.reset_epoch end,
    error = case when p_payload is not null then null else coalesce(p_error, t.error) end,
    result = case when p_payload is not null then null else coalesce(p_result, t.result) end,
    run = case when p_payload is not null then t.run + 1 else t.run end,
    payload = coalesce(p_payload, t.payload),
    handler_version = coalesce(p_version, t.handler_version),
    started_at = case when p_payload is not null then null else t.started_at end,
    progress_at = case when p_payload is not null then null else t.progress_at end
  where t.id = p_task_id;
$$;

-- A failed or lost attempt of a running task, locked by the caller. The failure counts; the task
-- then retries if the error is retryable, attempts remain and the policy retries, or else fails.
-- A task whose cancellation was requested is cancelled instead. Used by fail, which passes its
-- request hash to record its response, and by tick.
create function ripresa.fail_attempt(
  p_task ripresa.tasks, p_outcome text, p_error jsonb, p_retryable boolean, p_now timestamptz,
  p_request_hash bytea default null, out o_status text, out o_retry_at timestamptz)
language plpgsql
as $$
declare
  v_failures int := p_task.failures + 1;
  v_delay bigint;
  v_state text;
begin
  if p_task.cancel_requested then
    v_state := 'cancelled';
    o_status := 'cancelled';
  else
    if p_retryable and v_failures < p_task.max_attempts then
      v_delay := ripresa.retry_delay_ms(p_task.retry, v_failures);
    end if;
    if v_delay is not null then
      o_retry_at := ripresa.add_ms(p_now, v_delay);
      -- A retry that would start after the total deadline fails now instead.
      if p_task.total_deadline_at is not null and o_retry_at >= p_task.total_deadline_at then
        v_delay := null;
        o_retry_at := null;
      end if;
    end if;
    if v_delay is null then
      v_state := 'failed';
      o_status := 'failed';
    else
      v_state := case when o_retry_at <= p_now then 'ready' else 'scheduled' end;
      o_status := 'retry_scheduled';
    end if;
  end if;
  -- The failure and its error change with the state, in one update (E18).
  if p_request_hash is null then
    perform ripresa.end_running(p_task.id, p_task.epoch, p_outcome, v_state, o_retry_at, p_now,
      p_error, v_failures);
  else
    perform ripresa.end_running(p_task.id, p_task.epoch, p_outcome, v_state, o_retry_at, p_now,
      p_error, v_failures, null, p_task.lease_token, 'fail', p_request_hash, o_status, o_retry_at);
  end if;
end $$;

-- Extends every lease in p_leases ([{"task_id", "epoch", "lease_token"}], at most 1,000) to
-- p_lease_ms from the fence clock read after each row's lock. Rows are locked, and returned, in
-- descending task_id order. Renew never waits for a task row (E03): one another transaction holds
-- is skipped and answered 'busy' (not renewed, nothing changed; the SDK keeps the lease and asks
-- again at its next renewal), so renew can't deadlock with a child's final transition (E06), which
-- locks the child and then its parent, whatever order their ids sort in. Status: ok, lost, busy, or
-- cancel_requested (renewed, but the handler should stop and call acknowledge_cancel).
create function ripresa_v1.renew(p_worker_id uuid, p_leases jsonb, p_lease_ms int)
returns table (task_id uuid, status text, lease_expires_at timestamptz)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_lock record;
  v_expires timestamptz;
  v_ids uuid[] := '{}';
  v_epochs bigint[] := '{}';
  v_tokens uuid[] := '{}';
  v_item jsonb;
  v_field text;
  v_task ripresa.tasks;
  r record;
begin
  if p_worker_id is null then
    perform ripresa.invalid('worker_id', 'must not be null');
  end if;
  perform ripresa.check_int('lease_ms', p_lease_ms, 1000, 3600000);
  if p_leases is null or jsonb_typeof(p_leases) <> 'array' then
    perform ripresa.invalid('leases', 'must be a JSON array of {"task_id", "epoch", "lease_token"}');
  end if;
  if jsonb_array_length(p_leases) > 1000 then
    perform ripresa.invalid('leases', 'must hold at most 1000 leases');
  end if;
  for i in 0 .. jsonb_array_length(p_leases) - 1 loop
    v_item := p_leases -> i;
    v_field := format('leases[%s]', i);
    if jsonb_typeof(v_item) <> 'object' then
      perform ripresa.invalid(v_field, 'must be a JSON object {"task_id", "epoch", "lease_token"}');
    end if;
    perform ripresa.check_options(v_field, v_item, array['task_id', 'epoch', 'lease_token']);
    v_ids := v_ids || ripresa.json_uuid(v_field || '.task_id', v_item -> 'task_id');
    v_epochs := v_epochs || ripresa.json_int(v_field || '.epoch', v_item -> 'epoch', 1, 9007199254740991);
    v_tokens := v_tokens || ripresa.json_uuid(v_field || '.lease_token', v_item -> 'lease_token');
  end loop;
  if cardinality(v_ids) <> (select count(distinct x) from unnest(v_ids) as x) then
    perform ripresa.invalid('leases', 'must not name a task twice');
  end if;

  for r in
    select l.id, l.epoch, l.token from unnest(v_ids, v_epochs, v_tokens) as l(id, epoch, token)
    order by l.id desc
  loop
    v_lock := ripresa.lock_lease(r.id, r.epoch, r.token, true);
    v_task := v_lock.o_task;
    task_id := r.id;
    if v_lock.o_busy then
      status := 'busy';
      lease_expires_at := null;
    elsif v_task.id is null then
      status := 'lost';
      lease_expires_at := null;
    else
      v_expires := ripresa.add_ms(v_lock.o_now, p_lease_ms);
      -- Only expires_at changes, and no index holds it: a HOT update.
      update ripresa.leases as l set expires_at = v_expires, lease_ms = p_lease_ms where l.task_id = r.id;
      status := case when v_task.cancel_requested then 'cancel_requested' else 'ok' end;
      lease_expires_at := v_expires;
    end if;
    return next;
  end loop;
end $$;

create function ripresa_v1.complete(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_result jsonb)
returns text
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_lock record;
  v_now timestamptz;
  v_result jsonb;
  -- The result, however large, isn't hashed: a repeat compares it with the task's result.
  v_hash bytea := ripresa.request_hash('[]');
  v_task ripresa.tasks;
begin
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  v_result := ripresa.check_json('result', p_result);
  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  v_now := v_lock.o_now;
  if v_task.id is null then
    -- A repeat of the call that completed this attempt, with a result equal as jsonb, gets its
    -- response again.
    return coalesce(
      (ripresa.recorded_response(p_task_id, p_epoch, p_lease_token, 'complete', v_hash,
        p_result => v_result)).o_status,
      'lease_lost');
  end if;
  perform ripresa.end_running(p_task_id, p_epoch, 'succeeded', 'succeeded', null, v_now, null, null, v_result,
    p_lease_token, 'complete', v_hash, 'ok', null);
  return 'ok';
end $$;

-- Status: retry_scheduled (with retry_at), failed, cancelled (a cancellation was requested), or
-- lease_lost.
create function ripresa_v1.fail(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_error jsonb, p_retryable boolean default true)
returns table (status text, retry_at timestamptz)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_lock record;
  v_now timestamptz;
  v_error jsonb;
  v_hash bytea;
  v_task ripresa.tasks;
  v_result record;
begin
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  v_error := ripresa.check_error('error', p_error);
  if p_retryable is null then
    perform ripresa.invalid('retryable', 'must not be null');
  end if;
  -- The error isn't hashed: a repeat compares it with the attempt's error.
  v_hash := ripresa.request_hash(jsonb_build_array(p_retryable));
  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  v_now := v_lock.o_now;
  if v_task.id is null then
    v_result := ripresa.recorded_response(p_task_id, p_epoch, p_lease_token, 'fail', v_hash,
      p_error => v_error);
    status := coalesce(v_result.o_status, 'lease_lost');
    retry_at := v_result.o_at;
    return next;
    return;
  end if;
  v_result := ripresa.fail_attempt(v_task, 'failed', v_error, p_retryable, v_now, v_hash);
  status := v_result.o_status;
  retry_at := v_result.o_retry_at;
  return next;
end $$;

-- Gives the task back without counting a failure, for shutdown. Status: ok, cancelled (a
-- cancellation was pending, so the task is cancelled now) or lease_lost.
create function ripresa_v1.release(p_task_id uuid, p_epoch bigint, p_lease_token uuid)
returns text
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_lock record;
  v_now timestamptz;
  v_hash bytea := ripresa.request_hash('[]');
  v_status text;
  v_task ripresa.tasks;
begin
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  v_now := v_lock.o_now;
  if v_task.id is null then
    return coalesce(
      (ripresa.recorded_response(p_task_id, p_epoch, p_lease_token, 'release', v_hash)).o_status,
      'lease_lost');
  end if;
  v_status := case when v_task.cancel_requested then 'cancelled' else 'ok' end;
  perform ripresa.end_running(p_task_id, p_epoch, 'released',
    case when v_task.cancel_requested then 'cancelled' else 'ready' end, null, v_now, null, null, null,
    p_lease_token, 'release', v_hash, v_status, null);
  return v_status;
end $$;

create function ripresa_v1.acknowledge_cancel(p_task_id uuid, p_epoch bigint, p_lease_token uuid)
returns text
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_lock record;
  v_now timestamptz;
  v_hash bytea := ripresa.request_hash('[]');
  v_task ripresa.tasks;
begin
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  v_now := v_lock.o_now;
  if v_task.id is null then
    return coalesce(
      (ripresa.recorded_response(p_task_id, p_epoch, p_lease_token, 'acknowledge_cancel', v_hash)).o_status,
      'lease_lost');
  end if;
  perform ripresa.end_running(p_task_id, p_epoch, 'cancelled', 'cancelled', null, v_now, null, null, null,
    p_lease_token, 'acknowledge_cancel', v_hash, 'cancelled', null);
  return 'cancelled';
end $$;

-- Parks a task that can't be processed safely (nondeterminism, a payload the codec rejects) for
-- an operator. p_reason is an error object: {"type", "message", ...}.
create function ripresa_v1.quarantine(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_reason jsonb)
returns text
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_lock record;
  v_now timestamptz;
  v_reason jsonb;
  -- The reason isn't hashed: a repeat compares it with the attempt's error.
  v_hash bytea := ripresa.request_hash('[]');
  v_task ripresa.tasks;
begin
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  v_reason := ripresa.check_error('reason', p_reason);
  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  v_now := v_lock.o_now;
  if v_task.id is null then
    return coalesce(
      (ripresa.recorded_response(p_task_id, p_epoch, p_lease_token, 'quarantine', v_hash,
        p_error => v_reason)).o_status,
      'lease_lost');
  end if;
  perform ripresa.end_running(p_task_id, p_epoch, 'quarantined', 'quarantined', null, v_now, v_reason, null, null,
    p_lease_token, 'quarantine', v_hash, 'quarantined', null);
  return 'quarantined';
end $$;
