-- Schedules (E10), part 1: time zones, cron expressions and fire times. Fire times are computed
-- here, with PostgreSQL's time-zone database, so every SDK agrees on them.
-- Contract: docs/design/core-contract.md, "Schedules (E10)".

-- The names a schedule's time zone may have: the IANA names PostgreSQL knows, less 'localtime',
-- 'posixrules' and 'Factory', and less the names AT TIME ZONE reads as an abbreviation first
-- (CET, EST, MET and the like would mean a fixed offset there, not the zone's rules). UTC and its
-- aliases stay: both readings agree. pg_timezone_names reads the whole time-zone directory, so the
-- list is kept here; a name the operating system's time-zone data gained after the install is
-- checked the slow way and added.
create table ripresa.time_zones (
  name text primary key
);
create unique index time_zones_lower on ripresa.time_zones (lower(name));

create function ripresa.zone_name_allowed(p_name text) returns boolean
language sql stable
as $$
  select p_name ~ '^[A-Za-z][A-Za-z0-9_+-]*(/[A-Za-z0-9_+-]+)*$'
    and p_name not in ('localtime', 'posixrules', 'Factory')
    and (p_name in ('UTC', 'UCT', 'GMT', 'Zulu')
         or not exists (select 1 from pg_catalog.pg_timezone_abbrevs as a where lower(a.abbrev) = lower(p_name)))
$$;

insert into ripresa.time_zones (name)
select z.name from pg_catalog.pg_timezone_names as z where ripresa.zone_name_allowed(z.name);

-- A schedule's time zone: an IANA name, in any case, returned as the time-zone database spells it.
-- A name found the slow way is added to the list only with p_store: a preview (preview_schedule,
-- which every role may call) writes nothing.
create function ripresa.check_time_zone(p_field text, p_value text, p_store boolean default true) returns text
language plpgsql
as $$
declare
  v_name text;
begin
  select z.name into v_name from ripresa.time_zones as z where lower(z.name) = lower(p_value);
  if v_name is null and p_value ~ '^[A-Za-z][A-Za-z0-9_+-]*(/[A-Za-z0-9_+-]+)*$' then
    select z.name into v_name from pg_catalog.pg_timezone_names as z
    where lower(z.name) = lower(p_value) and ripresa.zone_name_allowed(z.name)
    order by z.name = p_value desc
    limit 1;
    if v_name is not null and p_store then
      insert into ripresa.time_zones (name) values (v_name) on conflict do nothing;
    end if;
  end if;
  if v_name is null then
    perform ripresa.invalid(p_field, format(
      '%s is not a time zone: use an IANA name such as Europe/Rome or UTC (abbreviations such as CET or EST are not accepted)',
      coalesce(quote_literal(p_value), 'NULL')));
  end if;
  return v_name;
end $$;

-- After a change of PostgreSQL's time-zone data (an upgrade, or the system's tzdata when
-- PostgreSQL uses it): drops the names it no longer has from ripresa.time_zones, so declarations
-- refuse them, and returns them with the schedules still using them, which tick quarantines at their
-- next fire. Names it gained are added when first used. Run by the owner, in each database.
create function ripresa.refresh_time_zones()
returns table (time_zone text, schedules text[])
language plpgsql
as $$
#variable_conflict use_column
begin
  return query
    with gone as (
      delete from ripresa.time_zones as z
      where not exists (select 1 from pg_catalog.pg_timezone_names as n where n.name = z.name)
      returning z.name)
    select g.name, array(select s.name from ripresa.schedules as s where s.time_zone = g.name order by s.name)
    from gone as g
    order by g.name;
end $$;

-- Whether a stored time zone still resolves: for the error that quarantines a schedule whose zone
-- the time-zone data no longer has. Reads the whole time-zone directory: for failures only.
create function ripresa.zone_resolves(p_name text) returns boolean
language sql stable
as $$ select exists (select 1 from pg_catalog.pg_timezone_names as n where n.name = p_name) $$;

-- A parsed cron expression: each field's allowed values, sorted, and whether the day-of-month and
-- day-of-week fields were written as '*', which decides how the two combine.
create type ripresa.cron_spec as (
  seconds int[],
  minutes int[],
  hours int[],
  days int[],
  months int[],
  weekdays int[],
  any_day boolean,
  any_weekday boolean
);

-- One value of a cron field: a number of one or two digits, or a three-letter name in any case
-- where p_names is given (the first name is p_min).
create function ripresa.cron_value(
  p_field text, p_label text, p_text text, p_min int, p_max int, p_names text[])
returns int
language plpgsql immutable
as $$
declare
  v int;
begin
  if p_text is null then
    return null;
  end if;
  if p_text ~ '^[0-9]{1,2}$' then
    v := p_text::int;
  elsif p_names is not null then
    v := array_position(p_names, lower(p_text)) - 1 + p_min;
  end if;
  if v is null or v < p_min or v > p_max then
    perform ripresa.invalid(p_field, format('%s field: %s must be from %s to %s%s', p_label,
      quote_literal(p_text), p_min, p_max,
      case when p_names is not null then format(' or a name (%s)', array_to_string(p_names, ', ')) else '' end));
  end if;
  return v;
end $$;

-- One field of a cron expression: a comma-separated list of '*', a value, or a range 'a-b', the
-- '*' and ranges optionally stepped ('*/15', '8-18/2'). Returns the allowed values, sorted.
-- p_star_max is the top of '*' (6 for the day of week, where 7 is Sunday again).
create function ripresa.cron_field(
  p_field text, p_label text, p_text text, p_min int, p_max int, p_star_max int, p_names text[])
returns int[]
language plpgsql immutable
as $$
declare
  v_item text;
  v_m text[];
  v_lo int;
  v_hi int;
  v_step int;
  v_values int[] := '{}';
begin
  foreach v_item in array string_to_array(p_text, ',') loop
    v_m := regexp_match(v_item, '^(?:(\*)|([0-9A-Za-z]+)(?:-([0-9A-Za-z]+))?)(?:/([0-9]+))?$');
    if v_m is null then
      perform ripresa.invalid(p_field, format('%s field: %s is not *, a value, a range or a step',
        p_label, quote_literal(v_item)));
    end if;
    if v_m[1] is not null then
      v_lo := p_min;
      v_hi := p_star_max;
    else
      if v_m[3] is null and v_m[4] is not null then
        perform ripresa.invalid(p_field, format('%s field: %s steps a single value; write */%s or a range such as %s-%s/%s',
          p_label, quote_literal(v_item), v_m[4], v_m[2], p_star_max, v_m[4]));
      end if;
      v_lo := ripresa.cron_value(p_field, p_label, v_m[2], p_min, p_max, p_names);
      v_hi := coalesce(ripresa.cron_value(p_field, p_label, v_m[3], p_min, p_max, p_names), v_lo);
      if v_lo > v_hi then
        perform ripresa.invalid(p_field, format('%s field: the range %s runs backwards', p_label, quote_literal(v_item)));
      end if;
    end if;
    v_step := 1;
    if v_m[4] is not null then
      if length(v_m[4]) <= 2 then
        v_step := v_m[4]::int;
      end if;
      if length(v_m[4]) > 2 or v_step < 1 or v_step > p_max - p_min + 1 then
        perform ripresa.invalid(p_field, format('%s field: the step in %s must be from 1 to %s',
          p_label, quote_literal(v_item), p_max - p_min + 1));
      end if;
    end if;
    v_values := v_values || array(select generate_series(v_lo, v_hi, v_step));
  end loop;
  return array(select distinct v from unnest(v_values) as v order by v);
end $$;

-- Why a day field written with '*' beside a restricted other day field is refused (cron_parse):
-- both readings, and how to write each. p_range is the field's values written out ('1-31', '0-6');
-- p_all whether the field allows every one of them.
create function ripresa.cron_ambiguous(
  p_label text, p_text text, p_other_label text, p_other text, p_range text, p_all boolean)
returns text
language sql immutable
as $$
  select format('%s %s with %s %s reads differently across cron implementations: days matching '
      || 'either field (Ripresa), or days matching both (Vixie cron, cronie). For either, write the '
      || '%s as %s; for both, %s',
    p_label, quote_literal(p_text), p_other_label, quote_literal(p_other),
    p_label, quote_literal(replace(p_text, '*', p_range)),
    case when p_all then format('write the %s as ''*''', p_label)
         else format('no single expression does it: write the %s as %s, and skip the other days in the task',
                     p_label, quote_literal('*')) end)
$$;

-- Parses a cron expression: five fields (minute, hour, day of month, month, day of week), or six
-- with seconds first, or one of @yearly, @annually, @monthly, @weekly, @daily, @midnight and
-- @hourly. Raises 22023 naming p_field when the expression is invalid or never fires.
create function ripresa.cron_parse(p_field text, p_expr text) returns ripresa.cron_spec
language plpgsql immutable
as $$
declare
  v_expr text := btrim(coalesce(p_expr, ''), E' \t');
  v_f text[];
  v ripresa.cron_spec;
begin
  if octet_length(v_expr) = 0 or octet_length(v_expr) > 255 then
    perform ripresa.invalid(p_field, 'must be a cron expression of 1 to 255 bytes');
  end if;
  v_expr := case lower(v_expr)
    when '@yearly' then '0 0 1 1 *' when '@annually' then '0 0 1 1 *'
    when '@monthly' then '0 0 1 * *' when '@weekly' then '0 0 * * 0'
    when '@daily' then '0 0 * * *' when '@midnight' then '0 0 * * *'
    when '@hourly' then '0 * * * *' else v_expr end;
  v_f := regexp_split_to_array(v_expr, '[ \t]+');
  if cardinality(v_f) = 5 then
    v_f := array['0'] || v_f;
  elsif cardinality(v_f) <> 6 then
    perform ripresa.invalid(p_field,
      'must have 5 fields (minute hour day-of-month month day-of-week), or 6 with seconds first');
  end if;
  v.seconds := ripresa.cron_field(p_field, 'seconds', v_f[1], 0, 59, 59, null);
  v.minutes := ripresa.cron_field(p_field, 'minute', v_f[2], 0, 59, 59, null);
  v.hours := ripresa.cron_field(p_field, 'hour', v_f[3], 0, 23, 23, null);
  v.days := ripresa.cron_field(p_field, 'day-of-month', v_f[4], 1, 31, 31, null);
  v.months := ripresa.cron_field(p_field, 'month', v_f[5], 1, 12, 12,
    array['jan', 'feb', 'mar', 'apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec']);
  v.weekdays := array(
    select distinct d % 7
    from unnest(ripresa.cron_field(p_field, 'day-of-week', v_f[6], 0, 7, 6,
      array['sun', 'mon', 'tue', 'wed', 'thu', 'fri', 'sat'])) as d
    order by 1);
  v.any_day := v_f[4] = '*';
  v.any_weekday := v_f[6] = '*';
  -- A day field using '*' in more than a lone '*' (such as '*/2' or '*,5') while the other day
  -- field is restricted means different days in different cron implementations: Vixie cron and
  -- cronie take a field starting with '*' as unrestricted, so a day must match both fields;
  -- Ripresa, where only a lone '*' is unrestricted, takes either. Refused, saying how to write each.
  if not v.any_day and not v.any_weekday and (strpos(v_f[4], '*') > 0 or strpos(v_f[6], '*') > 0) then
    perform ripresa.invalid(p_field, case when strpos(v_f[4], '*') > 0
      then ripresa.cron_ambiguous('day-of-month', v_f[4], 'day-of-week', v_f[6], '1-31', cardinality(v.days) = 31)
      else ripresa.cron_ambiguous('day-of-week', v_f[6], 'day-of-month', v_f[4], '0-6', cardinality(v.weekdays) = 7) end);
  end if;
  -- With the day of week '*', the day of month alone decides: some allowed month must have one of
  -- its days (February counts 29).
  if v.any_weekday and not v.any_day and not exists (
    select 1 from unnest(v.months) as m, unnest(v.days) as d
    where d <= (array[31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31])[m]) then
    perform ripresa.invalid(p_field, 'never fires: none of its months has any of its days');
  end if;
  return v;
end $$;

-- The first value of a sorted array above p_after, or NULL.
create function ripresa.cron_after(p_values int[], p_after int) returns int
language plpgsql immutable
as $$
declare
  v int;
begin
  foreach v in array p_values loop
    if v > p_after then
      return v;
    end if;
  end loop;
  return null;
end $$;

-- The first local time after p_after, at a whole second, that a cron expression matches; NULL when
-- there is none before the year 10000. A field that doesn't match moves the time to the next value
-- that could, and resets the smaller fields. Days match when both day fields do if either is '*',
-- and when either does otherwise.
create function ripresa.cron_next_local(p_cron ripresa.cron_spec, p_after timestamp) returns timestamp
language plpgsql immutable
as $$
declare
  t timestamp := date_trunc('second', p_after) + interval '1 second';
  v int;
  v_day boolean;
begin
  for i in 1 .. 100000 loop
    if t >= timestamp '10000-01-01' then
      return null;
    end if;
    v := extract(month from t)::int;
    if not v = any (p_cron.months) then
      v := ripresa.cron_after(p_cron.months, v);
      t := case when v is null
                then make_timestamp(extract(year from t)::int + 1, p_cron.months[1], 1, 0, 0, 0)
                else make_timestamp(extract(year from t)::int, v, 1, 0, 0, 0) end;
      continue;
    end if;
    if p_cron.any_day or p_cron.any_weekday then
      v_day := extract(day from t)::int = any (p_cron.days) and extract(dow from t)::int = any (p_cron.weekdays);
    else
      v_day := extract(day from t)::int = any (p_cron.days) or extract(dow from t)::int = any (p_cron.weekdays);
    end if;
    if not v_day then
      t := date_trunc('day', t) + interval '1 day';
      continue;
    end if;
    v := extract(hour from t)::int;
    if not v = any (p_cron.hours) then
      v := ripresa.cron_after(p_cron.hours, v);
      t := date_trunc('day', t) + case when v is null then interval '1 day' else make_interval(hours => v) end;
      continue;
    end if;
    v := extract(minute from t)::int;
    if not v = any (p_cron.minutes) then
      v := ripresa.cron_after(p_cron.minutes, v);
      t := date_trunc('hour', t) + case when v is null then interval '1 hour' else make_interval(mins => v) end;
      continue;
    end if;
    v := extract(second from t)::int;
    if not v = any (p_cron.seconds) then
      v := ripresa.cron_after(p_cron.seconds, v);
      t := date_trunc('minute', t) + case when v is null then interval '1 minute' else make_interval(secs => v) end;
      continue;
    end if;
    return t;
  end loop;
  raise exception 'ripresa: the cron search from % did not finish', p_after;
end $$;
