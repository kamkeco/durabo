-- Schedules (E10), part 3: the schedules table and the validation of a definition.
-- Contract: docs/design/core-contract.md, "Schedules (E10)".

create table ripresa.schedules (
  name text primary key check (name ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'),
  -- Who declared it in code (an application or service); reconcile_schedules removes an owner's
  -- schedules missing from its list. NULL for schedules made by hand.
  owner text check (owner ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'),
  -- The definition, normalized, with every default filled in: what put_schedule compares to tell
  -- an update from no change, and what the API shows.
  spec jsonb not null,
  -- When: a parsed cron expression, or every every_ms from anchor. Both in time_zone.
  cron ripresa.cron_spec,
  every_ms bigint check (every_ms between 1000 and 3153600000000),
  anchor timestamptz,
  time_zone text not null,
  -- What each occurrence enqueues: options are enqueue's, less run_at, delay_ms and idempotency_key.
  queue text not null,
  task text not null,
  payload jsonb not null,
  options jsonb not null,
  -- Policies for occurrences more than grace_ms late, and for an unfinished previous occurrence.
  missed text not null check (missed in ('skip', 'latest', 'catch_up')),
  catch_up_max int check (catch_up_max between 1 and 1000),
  grace_ms bigint not null check (grace_ms between 1000 and 3153600000000),
  overlap text not null check (overlap in ('allow', 'skip', 'queue_one')),
  state text not null check (state in ('active', 'paused', 'quarantined')),
  -- The first occurrence not yet handled (NULL: none left in the value profile's range).
  next_fire_at timestamptz,
  -- queue_one: the occurrence waiting for the previous one to finish, and since when one waits.
  pending_fire_at timestamptz,
  pending_since timestamptz,
  -- When tick must look at it next: next_fire_at, or sooner to recheck a waiting occurrence.
  due_at timestamptz,
  -- The latest occurrence handled (created or not), and the latest task created.
  last_fire_at timestamptz,
  last_task_id uuid,
  -- The watermark: every fire time up to it has been handled (created, skipped, dropped, or set
  -- waiting), and never fires again. Resume and timing edits restart after it, even when the clock
  -- has gone back and retention has removed the occurrences and their keys. Only ever advances.
  handled_through timestamptz,
  -- Occurrences created; due ones not created because an earlier one was unfinished (overlap);
  -- ones dropped otherwise: a waiting one that a pause or a new definition dropped, or one whose
  -- key another task held; and the latest one dropped as missed.
  fired bigint not null default 0,
  overlapped bigint not null default 0,
  dropped bigint not null default 0,
  missed_through timestamptz,
  -- Why tick quarantined it: {"type": "maintenance_error", "job", "sqlstate", "message"}.
  error jsonb,
  created_at timestamptz not null,
  updated_at timestamptz not null,
  constraint schedules_one_kind check ((cron is null) <> (every_ms is null and anchor is null)),
  constraint schedules_catch_up check ((missed = 'catch_up') = (catch_up_max is not null))
);

-- Every time stored for a schedule is within the value profile's range (contract section 4), as
-- 060_constraints.sql keeps the tasks' (a second line of defence: times the engine computes are
-- saturated by ripresa.add_ms, and fire times past the range are NULL). NULL passes.
alter table ripresa.schedules
  add constraint schedules_anchor_in_profile
    check (anchor between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  add constraint schedules_next_fire_at_in_profile
    check (next_fire_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  add constraint schedules_pending_fire_at_in_profile
    check (pending_fire_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  add constraint schedules_pending_since_in_profile
    check (pending_since between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  add constraint schedules_due_at_in_profile
    check (due_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  add constraint schedules_last_fire_at_in_profile
    check (last_fire_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  add constraint schedules_handled_through_in_profile
    check (handled_through between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  add constraint schedules_missed_through_in_profile
    check (missed_through between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  add constraint schedules_created_at_in_profile
    check (created_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  add constraint schedules_updated_at_in_profile
    check (updated_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00');

-- Finding due schedules is a probe of this index; a pass locks at most its batch.
create index schedules_due on ripresa.schedules (due_at, name) where state = 'active';
create index schedules_owner on ripresa.schedules (owner, name) where owner is not null;

-- One row per owner that has declared schedules, kept for good. Every change to an owner's set
-- (reconcile_schedules, and put_schedule and delete_schedule on an owned schedule) locks and writes
-- this row before it reads the set. So concurrent changes of one owner's set queue up, even while
-- the owner has no schedules, and a REPEATABLE READ transaction whose snapshot predates another's
-- change fails with 40001 instead of acting on the set it saw.
create table ripresa.schedule_owners (
  owner text primary key check (owner ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'),
  -- How many changes have taken the row: what makes each one a write.
  changes bigint not null
);

-- Schedules tick could neither fire nor quarantine, because their row can't be updated (a trigger,
-- a damaged row): each is passed over until `until`, so the schedules after it are served, and
-- tried again then, backing off from 1 s to an hour. Progress that outlives the tick call, kept
-- outside the row that can't be written. Deleted when the schedule fires, is quarantined or left
-- due, or is deleted.
create table ripresa.schedule_parked (
  name text primary key references ripresa.schedules (name) on delete cascade,
  until timestamptz not null check (until between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  failures int not null,
  sqlstate text,
  message text
);
create index schedule_parked_until on ripresa.schedule_parked (until);

-- Locks and writes an owner's row (ripresa.schedule_owners): waits for a concurrent change of the
-- same owner, and raises 40001 at REPEATABLE READ when one committed after the snapshot.
create function ripresa.lock_schedule_owner(p_owner text) returns void
language sql
as $$
  insert into ripresa.schedule_owners as o (owner, changes) values (p_owner, 1)
  on conflict (owner) do update set changes = o.changes + 1
$$;

-- A JSON string option that must be one of p_choices; NULL when absent.
create function ripresa.json_choice(p_field text, p_value jsonb, p_choices text[]) returns text
language plpgsql immutable
as $$
begin
  if p_value is null then
    return null;
  end if;
  if jsonb_typeof(p_value) is distinct from 'string' or not (p_value #>> '{}') = any (p_choices) then
    perform ripresa.invalid(p_field, format('must be one of %s', array_to_string(p_choices, ', ')));
  end if;
  return p_value #>> '{}';
end $$;

-- The enqueue options a schedule gives each occurrence, validated as enqueue validates them and
-- normalized (absent and null keys dropped, the retry policy with every key).
create function ripresa.schedule_task_options(p_field text, p_value jsonb) returns jsonb
language plpgsql stable
as $$
declare
  v_opts jsonb;
  v_deadlines jsonb;
  v jsonb;
  v_out jsonb := '{}';
  v_out_deadlines jsonb := '{}';
  k text;
begin
  v_opts := ripresa.check_options(p_field, p_value,
    array['priority', 'max_attempts', 'retry', 'handler_version', 'headers', 'deadlines']);
  v := ripresa.opt(v_opts, 'priority');
  if v is not null then
    v_out := v_out || jsonb_build_object('priority', ripresa.json_int(p_field || '.priority', v, -32768, 32767));
  end if;
  v := ripresa.opt(v_opts, 'max_attempts');
  if v is not null then
    v_out := v_out || jsonb_build_object('max_attempts', ripresa.json_int(p_field || '.max_attempts', v, 1, 1000));
  end if;
  v := ripresa.opt(v_opts, 'retry');
  if v is not null then
    v_out := v_out || jsonb_build_object('retry', ripresa.check_retry(p_field || '.retry', v));
  end if;
  v := ripresa.opt(v_opts, 'handler_version');
  if v is not null then
    v_out := v_out || jsonb_build_object('handler_version',
      ripresa.json_int(p_field || '.handler_version', v, 1, 2147483647));
  end if;
  v := ripresa.opt(v_opts, 'headers');
  if v is not null then
    v := ripresa.check_headers(p_field || '.headers', v);
    -- As for enqueue: the engine's own (ripresa-schedule and ripresa-fire-at are the schedule's).
    if exists (select 1 from jsonb_object_keys(v) as h (name) where starts_with(h.name, 'ripresa-')) then
      perform ripresa.invalid(p_field || '.headers', 'names starting with ripresa- are reserved');
    end if;
    -- Leave room for the two headers every occurrence gets.
    perform ripresa.check_headers(p_field || '.headers', v || jsonb_build_object(
      'ripresa-schedule', repeat('x', 128), 'ripresa-fire-at', ripresa.iso(ripresa.max_ts())));
    v_out := v_out || jsonb_build_object('headers', v);
  end if;
  v := ripresa.opt(v_opts, 'deadlines');
  if v is not null then
    v_deadlines := ripresa.check_options(p_field || '.deadlines', v,
      array['start_ms', 'run_ms', 'total_ms', 'progress_ms']);
    foreach k in array array['start_ms', 'run_ms', 'total_ms', 'progress_ms'] loop
      v := ripresa.opt(v_deadlines, k);
      if v is not null then
        v_out_deadlines := v_out_deadlines || jsonb_build_object(k,
          ripresa.json_int(p_field || '.deadlines.' || k, v, 0, ripresa.max_duration_ms()));
      end if;
    end loop;
    v_out := v_out || jsonb_build_object('deadlines', v_out_deadlines);
  end if;
  return v_out;
end $$;

-- Validates a schedule definition into a schedules row with the definition columns set:
-- p_allowed lists the keys the caller accepts, p_field prefixes field names in errors, and with
-- p_timing_only the task fields may be absent and nothing is written (previews: a time zone found
-- the slow way isn't added to ripresa.time_zones).
create function ripresa.schedule_definition(
  p_field text, p_spec jsonb, p_allowed text[], p_timing_only boolean)
returns ripresa.schedules
language plpgsql
as $$
declare
  v_spec jsonb;
  v jsonb;
  s ripresa.schedules;
  v_cron text;
begin
  if p_spec is null or jsonb_typeof(p_spec) <> 'object' then
    perform ripresa.invalid(p_field, 'must be a JSON object');
  end if;
  v_spec := ripresa.check_options(p_field, p_spec, p_allowed);

  v := ripresa.opt(v_spec, 'time_zone');
  if v is not null and jsonb_typeof(v) <> 'string' then
    perform ripresa.invalid(p_field || '.time_zone', 'must be a string such as "Europe/Rome"');
  end if;
  s.time_zone := ripresa.check_time_zone(p_field || '.time_zone', coalesce(v #>> '{}', 'UTC'), not p_timing_only);

  if ripresa.opt(v_spec, 'cron') is not null and ripresa.opt(v_spec, 'every_ms') is not null then
    perform ripresa.invalid(p_field, 'set cron or every_ms, not both');
  end if;
  v := ripresa.opt(v_spec, 'cron');
  if v is not null then
    if jsonb_typeof(v) <> 'string' then
      perform ripresa.invalid(p_field || '.cron', 'must be a string such as "0 3 * * *"');
    end if;
    if ripresa.opt(v_spec, 'anchor') is not null then
      perform ripresa.invalid(p_field || '.anchor', 'is only for every_ms schedules');
    end if;
    s.cron := ripresa.cron_parse(p_field || '.cron', v #>> '{}');
    v_cron := regexp_replace(btrim(v #>> '{}', E' \t'), '[ \t]+', ' ', 'g');
  else
    v := ripresa.opt(v_spec, 'every_ms');
    if v is null then
      perform ripresa.invalid(p_field, 'set cron or every_ms');
    end if;
    s.every_ms := ripresa.json_int(p_field || '.every_ms', v, 1000, ripresa.max_duration_ms());
    v := ripresa.opt(v_spec, 'anchor');
    -- By default intervals count from midnight, 2000-01-01, local time.
    s.anchor := case when v is not null then ripresa.json_timestamp(p_field || '.anchor', v)
                     else timestamp '2000-01-01 00:00:00' at time zone s.time_zone end;
  end if;

  v := ripresa.opt(v_spec, 'queue');
  if v is not null or not p_timing_only then
    s.queue := ripresa.json_name(p_field || '.queue', v);
  end if;
  v := ripresa.opt(v_spec, 'task');
  if v is not null or not p_timing_only then
    s.task := ripresa.json_name(p_field || '.task', v);
  end if;
  s.payload := ripresa.check_json(p_field || '.payload', v_spec -> 'payload');
  v := ripresa.opt(v_spec, 'options');
  s.options := case when v is null then '{}' else ripresa.schedule_task_options(p_field || '.options', v) end;

  s.missed := coalesce(ripresa.json_choice(p_field || '.missed', ripresa.opt(v_spec, 'missed'),
    array['skip', 'latest', 'catch_up']), 'latest');
  v := ripresa.opt(v_spec, 'catch_up_max');
  if v is not null and s.missed <> 'catch_up' then
    perform ripresa.invalid(p_field || '.catch_up_max', 'is only for missed = catch_up');
  end if;
  if s.missed = 'catch_up' then
    s.catch_up_max := coalesce(ripresa.json_int(p_field || '.catch_up_max', coalesce(v, '10'), 1, 1000), 10);
  end if;
  v := ripresa.opt(v_spec, 'grace_ms');
  s.grace_ms := ripresa.json_int(p_field || '.grace_ms', coalesce(v, '60000'), 1000, ripresa.max_duration_ms());
  s.overlap := coalesce(ripresa.json_choice(p_field || '.overlap', ripresa.opt(v_spec, 'overlap'),
    array['allow', 'skip', 'queue_one']), 'allow');
  v := ripresa.opt(v_spec, 'owner');
  if v is not null then
    s.owner := ripresa.json_name(p_field || '.owner', v);
  end if;

  s.spec := jsonb_build_object(
      'time_zone', s.time_zone, 'queue', s.queue, 'task', s.task, 'payload', s.payload,
      'options', s.options, 'missed', s.missed, 'grace_ms', s.grace_ms, 'overlap', s.overlap)
    || case when v_cron is not null then jsonb_build_object('cron', v_cron)
            else jsonb_build_object('every_ms', s.every_ms, 'anchor', ripresa.iso(s.anchor)) end
    || case when s.catch_up_max is not null then jsonb_build_object('catch_up_max', s.catch_up_max)
            else '{}' end;
  return s;
end $$;

-- A stored schedule's first fire time after p_after.
create function ripresa.schedule_next(p_s ripresa.schedules, p_after timestamptz) returns timestamptz
language sql stable
as $$ select ripresa.fire_after(p_s.cron, p_s.every_ms, p_s.anchor, p_s.time_zone, p_after) $$;
