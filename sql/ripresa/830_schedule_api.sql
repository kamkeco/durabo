-- Schedules (E10), part 5: the public API. Declaring schedules in code (put_schedule and
-- reconcile_schedules), and administration. Contract: docs/design/core-contract.md,
-- "Schedules (E10)".

-- The keys of a definition (contract, "Schedules (E10)").
create function ripresa.schedule_keys() returns text[]
language sql immutable
as $$
  select array['cron', 'every_ms', 'anchor', 'time_zone', 'queue', 'task', 'payload', 'options',
               'missed', 'catch_up_max', 'grace_ms', 'overlap', 'owner']
$$;

-- Creates or changes one schedule. Status: created, updated, unchanged, or conflict when it
-- belongs to another owner (nothing changes). A changed time spec (cron, every_ms, anchor,
-- time_zone) restarts the schedule from now; a quarantined schedule whose definition changes is
-- active again. Any change drops a waiting occurrence (counted in dropped), so the next one is
-- the new definition's, never the old one's fire time with the new task. Paused stays paused. The queue is created now if it doesn't exist, so tick never
-- has to create one (and wait for a producer creating the same).
-- Every time it computes or records is read from ripresa.fence_now() after its last wait (the
-- schedule's lock, the queue's creation, a concurrent creation of the same name), never from the
-- statement's start: a call that waited must not restart a schedule in the past.
create function ripresa.store_schedule(p_name text, p_def ripresa.schedules)
returns text
language plpgsql
as $$
declare
  v_old ripresa.schedules;
  v_now timestamptz;
  v_next timestamptz;
  v_timing text[] := array['cron', 'every_ms', 'anchor', 'time_zone'];
  v_exists boolean;
begin
  select * into v_old from ripresa.schedules as s where s.name = p_name for update;
  v_exists := found;
  if not v_exists or v_old.owner is not distinct from p_def.owner then
    perform ripresa.ensure_queue(p_def.queue);
  end if;
  if not v_exists then
    v_now := ripresa.fence_now();
    v_next := ripresa.schedule_next(p_def, v_now);
    insert into ripresa.schedules (
      name, owner, spec, cron, every_ms, anchor, time_zone, queue, task, payload, options, missed,
      catch_up_max, grace_ms, overlap, state, next_fire_at, due_at, created_at, updated_at)
    values (
      p_name, p_def.owner, p_def.spec, p_def.cron, p_def.every_ms, p_def.anchor, p_def.time_zone,
      p_def.queue, p_def.task, p_def.payload, p_def.options, p_def.missed, p_def.catch_up_max,
      p_def.grace_ms, p_def.overlap, 'active', v_next, v_next, v_now, v_now)
    on conflict (name) do nothing;
    if found then
      perform ripresa.audit('put_schedule', null, null,
        jsonb_build_object('schedule', p_name, 'status', 'created', 'owner', p_def.owner));
      return 'created';
    end if;
    -- Created concurrently: compare with that one.
    select * into v_old from ripresa.schedules as s where s.name = p_name for update;
  end if;
  if v_old.owner is distinct from p_def.owner then
    return 'conflict';
  end if;
  if v_old.spec = p_def.spec then
    return 'unchanged';
  end if;
  v_now := ripresa.fence_now();
  v_next := v_old.next_fire_at;
  if exists (select 1 from unnest(v_timing) as k where v_old.spec -> k is distinct from p_def.spec -> k) then
    -- From now, but never at or before what the schedule has handled (a clock set back).
    v_next := ripresa.schedule_next(p_def, greatest(v_now, v_old.handled_through));
  end if;
  update ripresa.schedules as s set
    spec = p_def.spec, cron = p_def.cron, every_ms = p_def.every_ms, anchor = p_def.anchor,
    time_zone = p_def.time_zone, queue = p_def.queue, task = p_def.task, payload = p_def.payload,
    options = p_def.options, missed = p_def.missed, catch_up_max = p_def.catch_up_max,
    grace_ms = p_def.grace_ms, overlap = p_def.overlap,
    state = case when s.state = 'quarantined' then 'active' else s.state end,
    error = case when s.state = 'quarantined' then null else s.error end,
    next_fire_at = v_next,
    pending_fire_at = null, pending_since = null,
    dropped = s.dropped + (s.pending_fire_at is not null)::int,
    due_at = v_next,
    updated_at = v_now
  where s.name = p_name;
  -- The audit names the fields that changed, never their values: a definition holds the payload
  -- and the headers.
  perform ripresa.audit('put_schedule', null, null, jsonb_build_object(
    'schedule', p_name, 'status', 'updated', 'owner', p_def.owner, 'state', v_old.state,
    'changed', (select coalesce(jsonb_agg(k.key order by k.key), '[]')
                from (select jsonb_object_keys(v_old.spec) union select jsonb_object_keys(p_def.spec)) as k (key)
                where v_old.spec -> k.key is distinct from p_def.spec -> k.key)));
  return 'updated';
end $$;

-- Creates or changes a schedule. Status: created, updated, unchanged or conflict.
create function ripresa_v1.put_schedule(p_name text, p_spec jsonb)
returns table (name text, status text, next_fire_at timestamptz)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
set timezone_abbreviations = 'Default'
as $$
#variable_conflict use_column
declare
  v_def ripresa.schedules;
  v_status text;
begin
  perform ripresa.check_name('name', p_name);
  v_def := ripresa.schedule_definition('spec', p_spec, ripresa.schedule_keys(), false);
  -- An owned definition changes its owner's set: the owner's row first, as reconcile takes it.
  if v_def.owner is not null then
    perform ripresa.lock_schedule_owner(v_def.owner);
  end if;
  v_status := ripresa.store_schedule(p_name, v_def);
  return query select s.name, v_status, s.next_fire_at from ripresa.schedules as s where s.name = p_name;
end $$;

-- Makes an owner's schedules exactly the ones listed: creates and changes the listed ones, and
-- deletes the owner's others. Items: [{"name", ...definition without owner}], at most 1,000, each
-- name once. All or nothing. Returns every listed and deleted schedule by name, with its status:
-- created, updated, unchanged, conflict (another owner's; nothing changes) or deleted.
create function ripresa_v1.reconcile_schedules(p_owner text, p_schedules jsonb)
returns table (name text, status text, next_fire_at timestamptz)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
set timezone_abbreviations = 'Default'
as $$
#variable_conflict use_column
declare
  v_keys text[] := array_remove(ripresa.schedule_keys(), 'owner');
  v_defs ripresa.schedules[] := '{}';
  v_def ripresa.schedules;
  v_names text[] := '{}';
  v_name text;
  v_item jsonb;
  v_status jsonb := '{}';
begin
  perform ripresa.check_name('owner', p_owner);
  if p_schedules is null or jsonb_typeof(p_schedules) <> 'array' then
    perform ripresa.invalid('schedules', 'must be a JSON array');
  end if;
  if jsonb_array_length(p_schedules) > 1000 then
    perform ripresa.invalid('schedules', 'must hold at most 1000 schedules');
  end if;
  for i in 0 .. jsonb_array_length(p_schedules) - 1 loop
    v_item := p_schedules -> i;
    if jsonb_typeof(v_item) <> 'object' then
      perform ripresa.invalid(format('schedules[%s]', i), 'must be a JSON object');
    end if;
    v_name := ripresa.json_name(format('schedules[%s].name', i), v_item -> 'name');
    if v_name = any (v_names) then
      perform ripresa.invalid(format('schedules[%s].name', i), format('%s is listed twice', v_name));
    end if;
    v_def := ripresa.schedule_definition(format('schedules[%s]', i), v_item - 'name', v_keys, false);
    v_def.name := v_name;
    v_def.owner := p_owner;
    v_defs := v_defs || v_def;
    v_names := v_names || v_name;
  end loop;

  -- The owner's row first, locked and written before the owner's set is read: concurrent changes
  -- of the set queue up here, and a stale REPEATABLE READ snapshot fails with 40001. Then the
  -- schedules, in name order.
  perform ripresa.lock_schedule_owner(p_owner);
  perform 1 from ripresa.schedules as s
  where s.owner = p_owner or s.name = any (v_names)
  order by s.name
  for update;
  for v_def in select * from unnest(v_defs) as d order by d.name loop
    v_status := v_status || jsonb_build_object(v_def.name, ripresa.store_schedule(v_def.name, v_def));
  end loop;
  for v_name in
    delete from ripresa.schedules as s where s.owner = p_owner and s.name <> all (v_names) returning s.name
  loop
    perform ripresa.audit('delete_schedule', null, null,
      jsonb_build_object('schedule', v_name, 'owner', p_owner, 'via', 'reconcile_schedules'));
    v_status := v_status || jsonb_build_object(v_name, 'deleted');
  end loop;
  return query
    select k.key, k.value #>> '{}', s.next_fire_at
    from jsonb_each(v_status) as k
    left join ripresa.schedules as s on s.name = k.key
    order by k.key;
end $$;

-- Options of the administrative calls: on_behalf_of (1–255 bytes) and reason (1–1,000 bytes).
create function ripresa.admin_options(p_options jsonb, out o_on_behalf_of text, out o_reason text)
language plpgsql stable
as $$
declare
  v_opts jsonb := ripresa.check_options('options', p_options, array['on_behalf_of', 'reason']);
begin
  if ripresa.opt(v_opts, 'on_behalf_of') is not null then
    o_on_behalf_of := ripresa.json_text('options.on_behalf_of', v_opts -> 'on_behalf_of', 255);
  end if;
  if ripresa.opt(v_opts, 'reason') is not null then
    o_reason := ripresa.json_text('options.reason', v_opts -> 'reason', 1000);
  end if;
end $$;

-- Pauses a schedule: nothing fires until it's resumed, and a waiting occurrence is dropped.
-- Status: paused, already_paused or not_found. Audited.
create function ripresa_v1.pause_schedule(p_name text, p_options jsonb default '{}')
returns text
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_opts record := ripresa.admin_options(p_options);
  v_s ripresa.schedules;
begin
  perform ripresa.check_name('name', p_name);
  select * into v_s from ripresa.schedules as s where s.name = p_name for update;
  if not found then
    return 'not_found';
  end if;
  if v_s.state = 'paused' then
    return 'already_paused';
  end if;
  update ripresa.schedules as s set
    state = 'paused', pending_fire_at = null, pending_since = null,
    dropped = s.dropped + (s.pending_fire_at is not null)::int, updated_at = ripresa.fence_now()
  where s.name = p_name;
  perform ripresa.audit('pause_schedule', null, v_opts.o_on_behalf_of,
    jsonb_build_object('schedule', p_name, 'from', v_s.state, 'reason', v_opts.o_reason));
  return 'paused';
end $$;

-- Resumes a paused or quarantined schedule. A paused one starts again from now: what fell due
-- while it was paused is not created. A quarantined one goes on from where it stopped, as after
-- downtime: its missed-run policy decides about the occurrences it missed. Status: resumed,
-- already_active or not_found. Audited.
create function ripresa_v1.resume_schedule(p_name text, p_options jsonb default '{}')
returns text
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
set timezone_abbreviations = 'Default'
as $$
declare
  v_opts record := ripresa.admin_options(p_options);
  v_now timestamptz;
  v_s ripresa.schedules;
  v_next timestamptz;
begin
  perform ripresa.check_name('name', p_name);
  select * into v_s from ripresa.schedules as s where s.name = p_name for update;
  if not found then
    return 'not_found';
  end if;
  if v_s.state = 'active' then
    return 'already_active';
  end if;
  -- Now is after the lock: a resume that waited for it starts from when it got it.
  v_now := ripresa.fence_now();
  if v_s.state = 'paused' then
    -- From now, but never at or before what the schedule has handled (a clock set back).
    v_next := ripresa.schedule_next(v_s, greatest(v_now, v_s.handled_through));
    update ripresa.schedules as s set
      state = 'active', error = null, next_fire_at = v_next, due_at = v_next, updated_at = v_now
    where s.name = p_name;
  else
    update ripresa.schedules as s set
      state = 'active', error = null, updated_at = v_now,
      due_at = least(s.next_fire_at, case when s.pending_fire_at is not null then v_now end)
    where s.name = p_name;
  end if;
  -- A quarantine's message can quote values: the audit keeps its SQLSTATE only.
  perform ripresa.audit('resume_schedule', null, v_opts.o_on_behalf_of, jsonb_build_object(
    'schedule', p_name, 'from', v_s.state, 'reason', v_opts.o_reason, 'sqlstate', v_s.error ->> 'sqlstate'));
  return 'resumed';
end $$;

-- Deletes a schedule. Occurrences already created are ordinary tasks and stay. Status: deleted or
-- not_found. Audited.
create function ripresa_v1.delete_schedule(p_name text, p_options jsonb default '{}')
returns text
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_opts record := ripresa.admin_options(p_options);
  v_owner text;
begin
  perform ripresa.check_name('name', p_name);
  -- Deleting an owned schedule changes its owner's set: the owner's row first, as reconcile takes
  -- it, then the schedule, if it still has that owner (deleted and declared again meanwhile, it is
  -- looked up again).
  loop
    select s.owner into v_owner from ripresa.schedules as s where s.name = p_name;
    if not found then
      return 'not_found';
    end if;
    if v_owner is not null then
      perform ripresa.lock_schedule_owner(v_owner);
    end if;
    delete from ripresa.schedules as s where s.name = p_name and s.owner is not distinct from v_owner;
    exit when found;
  end loop;
  perform ripresa.audit('delete_schedule', null, v_opts.o_on_behalf_of,
    jsonb_build_object('schedule', p_name, 'owner', v_owner, 'reason', v_opts.o_reason));
  return 'deleted';
end $$;
