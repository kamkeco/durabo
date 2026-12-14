-- Durabo engine, protocol 1: schemas, the installation record, ids and the database clock.
-- Contract: docs/design/core-contract.md, sections 1 and 4.
--
-- The installer runs every file in sql/durabo in lexical order, in one transaction, on a
-- database without Durabo.

do $$
begin
  if current_setting('server_encoding') <> 'UTF8' then
    raise exception using errcode = '22023',
      message = format('Durabo needs a UTF8 database, this one is %s', current_setting('server_encoding'));
  end if;
  if current_setting('server_version_num')::int < 150000 then
    raise exception using errcode = '22023',
      message = format('Durabo supports PostgreSQL 15 to 18, this server is %s', current_setting('server_version'));
  end if;
end $$;

-- Tables, types and internal functions: no client access.
create schema durabo;
-- The public API: SECURITY DEFINER functions and read-only views.
create schema durabo_v1;

revoke all on schema durabo from public;
revoke all on schema durabo_v1 from public;

comment on schema durabo is 'Durabo internals: tables, types and helpers. Clients never use this schema.';
comment on schema durabo_v1 is 'Durabo public API, protocol 1.';

-- One row, written by 990_finish.sql from settings the installing session passes (contract
-- section 1): the source hash, and whether this is a test install, the only kind where
-- durabo.fake_now moves the clock.
create table durabo.installation (
  protocol int not null,
  source_hash text,
  installed_at timestamptz not null,
  test_install boolean not null default false
);

-- The value profile's timestamp range (contract section 4). The upper bound is midnight UTC on
-- 9999-12-31, so a value shown in any time zone still falls within year 9999, which every SDK's
-- date type can hold.
create function durabo.min_ts() returns timestamptz
language sql immutable parallel safe
as $$ select timestamptz '1970-01-01 00:00:00+00' $$;

create function durabo.max_ts() returns timestamptz
language sql immutable parallel safe
as $$ select timestamptz '9999-12-31 00:00:00+00' $$;

-- The virtual clock: on a test install a session may set durabo.fake_now to a timestamp for
-- virtual time (E15). Returns it, validated, or NULL when the setting is unset or empty or the
-- install isn't a test install, where the setting is ignored, so no client can move the engine's
-- clock (E20). The installation row is read only when the setting is present. Both clocks take a
-- fake time from here, so one that equals the real time is still the fake clock.
create function durabo.fake_now() returns timestamptz
language plpgsql stable parallel restricted
as $$
declare
  v_fake text := current_setting('durabo.fake_now', true);
  v_ts timestamptz;
begin
  if v_fake is null or v_fake = '' then
    return null;
  end if;
  if not exists (select 1 from durabo.installation as i where i.test_install) then
    return null;
  end if;
  begin
    v_ts := v_fake::timestamptz;
  exception when others then
    raise exception using errcode = '22023',
      message = format('durabo.fake_now: %s is not a timestamp', quote_literal(v_fake));
  end;
  if not isfinite(v_ts) or v_ts < durabo.min_ts() or v_ts > durabo.max_ts() then
    raise exception using errcode = '22023',
      message = 'durabo.fake_now: must be a finite timestamp from 1970-01-01 to 9999-12-31';
  end if;
  return v_ts;
end $$;

-- The database clock: the only clock engine logic reads (design rule 5). It is the start of the
-- current client statement, or the virtual clock where one is in effect.
create function durabo.now() returns timestamptz
language plpgsql stable parallel restricted
as $$
begin
  -- Without the setting there's no virtual clock, and nothing else to read.
  if coalesce(current_setting('durabo.fake_now', true), '') = '' then
    return statement_timestamp();
  end if;
  return coalesce(durabo.fake_now(), statement_timestamp());
end $$;

-- Adds a duration to a timestamp, clamped to the value profile so that no computed time
-- (a retry, a lease, a deadline) can leave the range every SDK can decode.
create function durabo.add_ms(p_ts timestamptz, p_ms bigint) returns timestamptz
language sql stable parallel safe
as $$
  select least(greatest(p_ts + p_ms * interval '1 millisecond', durabo.min_ts()), durabo.max_ts())
$$;

-- Milliseconds between two timestamps, for reports.
create function durabo.ms_between(p_from timestamptz, p_to timestamptz) returns bigint
language sql immutable parallel safe
as $$ select floor(extract(epoch from (p_to - p_from)) * 1000)::bigint $$;

-- UUIDv7: Unix milliseconds in the first 48 bits, version 7, and the random bits of a v4 UUID.
-- IDs only need to be unique and roughly time-ordered, so this reads the wall clock; it's the one
-- place the engine calls clock_timestamp(), and no logic depends on the value.
create function durabo.uuidv7() returns uuid
language sql volatile parallel safe
as $$
  select encode(
    set_bit(
      set_bit(
        overlay(uuid_send(gen_random_uuid())
          placing substring(int8send((extract(epoch from clock_timestamp()) * 1000)::bigint) from 3)
          from 1 for 6),
        52, 1),
      53, 1),
    'hex')::uuid
$$;

-- A timestamp as the ISO 8601 text stored in JSON values, always in UTC.
create function durabo.iso(p_ts timestamptz) returns text
language sql stable parallel safe
as $$ select to_char(p_ts at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') $$;
