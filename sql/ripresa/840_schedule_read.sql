-- Schedules (E10), part 6: reading schedules and previewing fire times.
-- Contract: docs/design/core-contract.md, "Schedules (E10)".

-- One row per schedule, as the API shows it.
create type ripresa.schedule_info as (
  name text,
  owner text,
  state text,
  spec jsonb,
  next_fire_at timestamptz,
  pending_fire_at timestamptz,
  last_fire_at timestamptz,
  last_task_id uuid,
  fired bigint,
  overlapped bigint,
  dropped bigint,
  missed_through timestamptz,
  handled_through timestamptz,
  error jsonb,
  created_at timestamptz,
  updated_at timestamptz
);

-- A schedule; no row when it doesn't exist.
create function ripresa_v1.schedule(p_name text)
returns setof ripresa.schedule_info
language sql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
  select s.name, s.owner, s.state, s.spec, s.next_fire_at, s.pending_fire_at, s.last_fire_at,
         s.last_task_id, s.fired, s.overlapped, s.dropped, s.missed_through, s.handled_through, s.error,
         s.created_at, s.updated_at
  from ripresa.schedules as s
  where s.name = p_name
$$;

-- Every schedule, or one owner's, by name.
create function ripresa_v1.schedules(p_owner text default null)
returns setof ripresa.schedule_info
language sql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
  select s.name, s.owner, s.state, s.spec, s.next_fire_at, s.pending_fire_at, s.last_fire_at,
         s.last_task_id, s.fired, s.overlapped, s.dropped, s.missed_through, s.handled_through, s.error,
         s.created_at, s.updated_at
  from ripresa.schedules as s
  where p_owner is null or s.owner = p_owner
  order by s.name
$$;

-- The first p_count (1–1,000) fire times of a definition after p_after (default now), without
-- storing anything: what a schedule with that definition would fire. The definition is validated
-- as put_schedule validates it, except that queue and task may be left out. local_time is the
-- fire time as local time in the schedule's zone, with the offset.
create function ripresa_v1.preview_schedule(p_spec jsonb, p_count int default 10, p_after timestamptz default null)
returns table (fire_at timestamptz, local_time text)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
set timezone_abbreviations = 'Default'
as $$
#variable_conflict use_column
declare
  v_s ripresa.schedules;
  v_f timestamptz;
begin
  perform ripresa.check_int('count', p_count, 1, 1000);
  if p_after is not null then
    perform ripresa.check_timestamp('after', p_after);
  end if;
  v_s := ripresa.schedule_definition('spec', p_spec, ripresa.schedule_keys(), true);
  v_f := ripresa.schedule_next(v_s, coalesce(p_after, ripresa.now()));
  for i in 1 .. p_count loop
    exit when v_f is null;
    fire_at := v_f;
    local_time := ripresa.local_iso(v_f, v_s.time_zone);
    return next;
    v_f := ripresa.schedule_next(v_s, v_f);
  end loop;
end $$;

-- A stored schedule's next p_count (1–1,000) occurrences: from its next fire time when it is
-- active, and as if resumed now when it is paused or quarantined. No rows when it doesn't exist.
create function ripresa_v1.next_fire_times(p_name text, p_count int default 10)
returns table (fire_at timestamptz, local_time text)
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set timezone_abbreviations = 'Default'
as $$
#variable_conflict use_column
declare
  v_s ripresa.schedules;
  v_f timestamptz;
begin
  perform ripresa.check_int('count', p_count, 1, 1000);
  select * into v_s from ripresa.schedules as s where s.name = p_name;
  if not found then
    return;
  end if;
  v_f := case when v_s.state = 'active' then v_s.next_fire_at else ripresa.schedule_next(v_s, ripresa.now()) end;
  for i in 1 .. p_count loop
    exit when v_f is null;
    fire_at := v_f;
    local_time := ripresa.local_iso(v_f, v_s.time_zone);
    return next;
    v_f := ripresa.schedule_next(v_s, v_f);
  end loop;
end $$;
