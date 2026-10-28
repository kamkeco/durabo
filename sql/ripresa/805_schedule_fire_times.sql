-- Schedules (E10), part 2: fire times in a time zone. A cron schedule names local wall-clock
-- times; each one fires once, at the first instant whose local time is that time or later:
-- - a local time the clocks skip (they go forward) fires at the end of the gap, the first valid
--   instant after it, and the skipped times of one gap fire once, together;
-- - a local time that occurs twice (they go back) fires at its first occurrence only.
-- So the fire times are the instants g(L) = min{t : local(t) >= L} for the matching local times
-- L, and g never decreases as L grows. An interval schedule fires every every_ms of elapsed time
-- from its anchor, whatever the clocks do.
-- Contract: docs/design/core-contract.md, "Schedules (E10)".

-- A zone's UTC offset at an instant.
create function ripresa.zone_offset(p_zone text, p_at timestamptz) returns interval
language sql stable
as $$ select (p_at at time zone p_zone) - (p_at at time zone 'UTC') $$;

-- The instant a zone's offset changes between p_lo (exclusive) and p_hi (inclusive), which have
-- different offsets, found by bisection. The time-zone database changes offsets on whole seconds.
create function ripresa.zone_transition(p_zone text, p_lo timestamptz, p_hi timestamptz)
returns timestamptz
language plpgsql stable
as $$
declare
  v_lo timestamptz := p_lo;
  v_hi timestamptz := p_hi;
  v_mid timestamptz;
  v_offset interval := ripresa.zone_offset(p_zone, p_lo);
begin
  while v_hi - v_lo > interval '1 second' loop
    v_mid := v_lo + make_interval(secs => floor(extract(epoch from v_hi - v_lo) / 2)::float8);
    if ripresa.zone_offset(p_zone, v_mid) = v_offset then
      v_lo := v_mid;
    else
      v_hi := v_mid;
    end if;
  end loop;
  return v_hi;
end $$;

-- When a local time fires in a zone: g(L), the first instant whose local time is p_local or later.
create function ripresa.zone_fire_instant(p_zone text, p_local timestamp) returns timestamptz
language plpgsql stable
as $$
declare
  -- PostgreSQL reads a skipped local time with the offset from before the gap, and a repeated one
  -- as its later occurrence.
  v_at timestamptz := p_local at time zone p_zone;
  v_back timestamp := v_at at time zone p_zone;
  v_offset interval;
  v_earlier timestamptz;
begin
  if v_back <> p_local then
    -- Skipped: the gap ends between the two readings of p_local, (v_back - p_local) apart.
    return ripresa.zone_transition(p_zone,
      least(v_at, v_at - (v_back - p_local)), greatest(v_at, v_at - (v_back - p_local)));
  end if;
  -- Repeated: the first occurrence has the larger offset in force before the clocks went back,
  -- which is the offset a day earlier, since no zone changes its offset twice within a day.
  v_offset := ripresa.zone_offset(p_zone, v_at - interval '1 day');
  if v_offset > p_local - (v_at at time zone 'UTC') then
    v_earlier := (p_local - v_offset) at time zone 'UTC';
    if v_earlier < v_at and (v_earlier at time zone p_zone) = p_local then
      return v_earlier;
    end if;
  end if;
  return v_at;
end $$;

-- A cron schedule's first fire time after p_after; NULL when no later one falls within the value
-- profile's timestamps.
create function ripresa.cron_next_fire(p_cron ripresa.cron_spec, p_zone text, p_after timestamptz)
returns timestamptz
language plpgsql stable
as $$
declare
  v_local timestamp := p_after at time zone p_zone;
  v_next timestamp;
  v_fire timestamptz;
begin
  for i in 1 .. 4 loop
    v_next := ripresa.cron_next_local(p_cron, v_local);
    if v_next is null then
      return null;
    end if;
    v_fire := ripresa.zone_fire_instant(p_zone, v_next);
    if v_fire > p_after then
      return case when v_fire <= ripresa.max_ts() then v_fire end;
    end if;
    -- p_after is in the second pass through local times the clocks went back over, and v_next
    -- fired in the first pass: go on from the last local time before the clocks went back.
    v_local := (ripresa.zone_transition(p_zone, v_fire, date_trunc('second', p_after, 'UTC'))
                - interval '1 second') at time zone p_zone;
  end loop;
  raise exception 'ripresa: no fire time found after % in %', p_after, p_zone;
end $$;

-- An interval schedule's first fire time after p_after: anchor + k × every_ms for the smallest
-- such integer k (negative before the anchor). Whole hours and milliseconds keep the sum exact.
create function ripresa.interval_next_fire(p_anchor timestamptz, p_every_ms bigint, p_after timestamptz)
returns timestamptz
language plpgsql stable
as $$
declare
  v_ms bigint := (floor(extract(epoch from p_after - p_anchor) * 1000 / p_every_ms)::bigint + 1) * p_every_ms;
  v_fire timestamptz;
begin
  if v_ms > 3153600000000 * 100 or v_ms < -3153600000000 * 100 then
    return null;
  end if;
  v_fire := p_anchor + make_interval(hours => (v_ms / 3600000)::int)
            + make_interval(secs => (v_ms % 3600000)::float8 / 1000);
  return case when v_fire between ripresa.min_ts() and ripresa.max_ts() then v_fire end;
end $$;

-- A schedule's first fire time after p_after, whichever kind it is.
create function ripresa.fire_after(
  p_cron ripresa.cron_spec, p_every_ms bigint, p_anchor timestamptz, p_zone text, p_after timestamptz)
returns timestamptz
language sql stable
as $$
  select case when p_cron is not null then ripresa.cron_next_fire(p_cron, p_zone, p_after)
              else ripresa.interval_next_fire(p_anchor, p_every_ms, p_after) end
$$;

-- An instant as local time in a zone: ISO 8601 with the zone's offset at that instant, such as
-- 2030-03-31T03:00:00+02:00, for previews.
create function ripresa.local_iso(p_at timestamptz, p_zone text) returns text
language plpgsql stable
as $$
declare
  v_local timestamp := p_at at time zone p_zone;
  v_offset interval := v_local - (p_at at time zone 'UTC');
  v_abs interval := case when v_offset < interval '0' then -v_offset else v_offset end;
begin
  return to_char(v_local, case when date_trunc('second', v_local) = v_local
                               then 'YYYY-MM-DD"T"HH24:MI:SS' else 'YYYY-MM-DD"T"HH24:MI:SS.US' end)
    || case when v_offset < interval '0' then '-' else '+' end
    || to_char(v_abs, case when extract(second from v_abs) = 0 then 'HH24:MI' else 'HH24:MI:SS' end);
end $$;
