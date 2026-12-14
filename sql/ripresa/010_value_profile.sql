-- The value profile (contract section 4): what the engine accepts, every SDK can process.
-- Every public function validates what it writes with these helpers, which raise SQLSTATE 22023
-- with a message that starts with the field's name.

create function ripresa.invalid(p_field text, p_problem text) returns void
language plpgsql volatile
as $$
begin
  raise exception using errcode = '22023', message = format('%s: %s', p_field, p_problem);
end $$;

-- An option's value, or NULL when the key is absent or JSON null.
create function ripresa.opt(p_object jsonb, p_key text) returns jsonb
language sql immutable parallel safe
as $$ select nullif(p_object -> p_key, 'null'::jsonb) $$;

-- An option object: SQL NULL means {}. An unknown key is invalid, so 1.x can add options.
create function ripresa.check_options(p_field text, p_value jsonb, p_allowed text[]) returns jsonb
language plpgsql stable parallel safe
as $$
declare
  v_key text;
begin
  if p_value is null then
    return '{}'::jsonb;
  end if;
  if jsonb_typeof(p_value) <> 'object' then
    perform ripresa.invalid(p_field, 'must be a JSON object');
  end if;
  select k into v_key from jsonb_object_keys(p_value) as k where k <> all (p_allowed) order by k limit 1;
  if v_key is not null then
    perform ripresa.invalid(p_field || '.' || v_key,
      format('is not a known option (known: %s)', array_to_string(p_allowed, ', ')));
  end if;
  return p_value;
end $$;

-- A JSON value: nesting depth at most 64, every number within ±(2^53 − 1), and at most
-- p_max_bytes as jsonb text. SQL NULL becomes JSON null.
create function ripresa.check_json(p_field text, p_value jsonb, p_max_bytes int default 1048576)
returns jsonb
language plpgsql stable parallel safe
as $$
begin
  if p_value is null then
    return 'null'::jsonb;
  end if;
  if octet_length(p_value::text) > p_max_bytes then
    perform ripresa.invalid(p_field, format('must be at most %s bytes as JSON text', p_max_bytes));
  end if;
  -- A container at level 64 (the root is level 0) is the 65th nested one. The walk stops there.
  if jsonb_path_exists(p_value, 'strict $.**{64} ? (@.type() == "object" || @.type() == "array")') then
    perform ripresa.invalid(p_field, 'must not nest deeper than 64 levels');
  end if;
  -- Every number, integer or fraction, within ±(2^53 − 1). An SDK decodes a JSON number to a
  -- double (JavaScript, Python's float) or an exact integer (Python's int); within the bound the
  -- double it rounds to is still within it, and encodes back to a number this accepts, so a value
  -- survives a decode and encode in any SDK. jsonb keeps numbers as exact decimals and writes
  -- exponents out in full, so 1e20 is the integer 100000000000000000000. Larger exact numbers go
  -- as strings.
  if jsonb_path_exists(p_value,
       'strict $.** ? (@.type() == "number" && (@ > 9007199254740991 || @ < -9007199254740991))') then
    perform ripresa.invalid(p_field,
      'numbers must be within -9007199254740991..9007199254740991 (send larger exact numbers as strings)');
  end if;
  return p_value;
end $$;

-- An error or a quarantine reason: a JSON object with "type" and "message" strings, 64 KiB at most.
create function ripresa.check_error(p_field text, p_value jsonb) returns jsonb
language plpgsql stable parallel safe
as $$
begin
  if p_value is null or jsonb_typeof(p_value) <> 'object' then
    perform ripresa.invalid(p_field, 'must be a JSON object with "type" and "message" strings');
  end if;
  if jsonb_typeof(p_value -> 'type') is distinct from 'string'
     or jsonb_typeof(p_value -> 'message') is distinct from 'string' then
    perform ripresa.invalid(p_field, 'must have "type" and "message" strings');
  end if;
  return ripresa.check_json(p_field, p_value, 65536);
end $$;

-- Headers: a JSON object of string to string, 16 KiB at most. SQL NULL means {}.
create function ripresa.check_headers(p_field text, p_value jsonb) returns jsonb
language plpgsql stable parallel safe
as $$
begin
  if p_value is null then
    return '{}'::jsonb;
  end if;
  if jsonb_typeof(p_value) <> 'object'
     or exists (select 1 from jsonb_each(p_value) as e where jsonb_typeof(e.value) <> 'string') then
    perform ripresa.invalid(p_field, 'must be a JSON object of string to string');
  end if;
  return ripresa.check_json(p_field, p_value, 16384);
end $$;

-- Queue and task names.
create function ripresa.check_name(p_field text, p_value text) returns text
language plpgsql stable parallel safe
as $$
begin
  if p_value is null or p_value !~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$' then
    perform ripresa.invalid(p_field, 'must match ^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$');
  end if;
  return p_value;
end $$;

-- Text such as a step name (1–255 bytes) or an idempotency key (1–512 bytes). PostgreSQL text
-- can't hold NUL, and the database is UTF8, so only the length needs checking.
create function ripresa.check_text(p_field text, p_value text, p_max_bytes int) returns text
language plpgsql stable parallel safe
as $$
begin
  if p_value is null or octet_length(p_value) < 1 or octet_length(p_value) > p_max_bytes then
    perform ripresa.invalid(p_field, format('must be text of 1 to %s bytes', p_max_bytes));
  end if;
  return p_value;
end $$;

create function ripresa.check_timestamp(p_field text, p_value timestamptz) returns timestamptz
language plpgsql stable parallel safe
as $$
begin
  if p_value is null or not isfinite(p_value)
     or p_value < ripresa.min_ts() or p_value > ripresa.max_ts() then
    perform ripresa.invalid(p_field, 'must be a finite timestamp from 1970-01-01 to 9999-12-31 (UTC)');
  end if;
  return p_value;
end $$;

-- An integer argument within bounds (SQL NULL is invalid).
create function ripresa.check_int(p_field text, p_value bigint, p_min bigint, p_max bigint) returns bigint
language plpgsql stable parallel safe
as $$
begin
  if p_value is null or p_value < p_min or p_value > p_max then
    perform ripresa.invalid(p_field, format('must be an integer from %s to %s', p_min, p_max));
  end if;
  return p_value;
end $$;

-- JSON option values. Each takes the value from ripresa.opt (NULL when absent) and raises
-- when it's absent too, so callers coalesce a default before calling when the option is optional.
create function ripresa.json_int(p_field text, p_value jsonb, p_min bigint, p_max bigint) returns bigint
language plpgsql stable parallel safe
as $$
declare
  v numeric;
begin
  if jsonb_typeof(p_value) is distinct from 'number' then
    perform ripresa.invalid(p_field, format('must be an integer from %s to %s', p_min, p_max));
  end if;
  v := p_value::numeric;
  if v <> trunc(v) or v < p_min or v > p_max then
    perform ripresa.invalid(p_field, format('must be an integer from %s to %s', p_min, p_max));
  end if;
  return v::bigint;
end $$;

create function ripresa.json_number(p_field text, p_value jsonb, p_min numeric, p_max numeric)
returns numeric
language plpgsql stable parallel safe
as $$
declare
  v numeric;
begin
  if jsonb_typeof(p_value) is distinct from 'number' then
    perform ripresa.invalid(p_field, format('must be a number from %s to %s', p_min, p_max));
  end if;
  v := p_value::numeric;
  if v < p_min or v > p_max then
    perform ripresa.invalid(p_field, format('must be a number from %s to %s', p_min, p_max));
  end if;
  return v;
end $$;

create function ripresa.json_bool(p_field text, p_value jsonb) returns boolean
language plpgsql stable parallel safe
as $$
begin
  if jsonb_typeof(p_value) is distinct from 'boolean' then
    perform ripresa.invalid(p_field, 'must be true or false');
  end if;
  return p_value::boolean;
end $$;

create function ripresa.json_text(p_field text, p_value jsonb, p_max_bytes int) returns text
language plpgsql stable parallel safe
as $$
begin
  if jsonb_typeof(p_value) is distinct from 'string' then
    perform ripresa.invalid(p_field, format('must be a string of 1 to %s bytes', p_max_bytes));
  end if;
  return ripresa.check_text(p_field, p_value #>> '{}', p_max_bytes);
end $$;

create function ripresa.json_name(p_field text, p_value jsonb) returns text
language plpgsql stable parallel safe
as $$
begin
  if jsonb_typeof(p_value) is distinct from 'string' then
    perform ripresa.invalid(p_field, 'must be a string matching ^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$');
  end if;
  return ripresa.check_name(p_field, p_value #>> '{}');
end $$;

-- An ISO 8601 timestamp string with an explicit UTC offset or Z, so it never depends on the
-- session's time zone.
create function ripresa.json_timestamp(p_field text, p_value jsonb) returns timestamptz
language plpgsql stable parallel restricted
as $$
declare
  v_text text;
  v_ts timestamptz;
begin
  v_text := case when jsonb_typeof(p_value) = 'string' then p_value #>> '{}' end;
  if v_text is null
     or v_text !~ '^\d{4}-\d{2}-\d{2}[Tt ]\d{2}:\d{2}(:\d{2}(\.\d{1,9})?)?([Zz]|[+-]\d{2}(:?\d{2})?)$' then
    perform ripresa.invalid(p_field, 'must be an ISO 8601 timestamp with a UTC offset or Z');
  end if;
  begin
    v_ts := v_text::timestamptz;
  exception when others then
    perform ripresa.invalid(p_field, 'must be an ISO 8601 timestamp with a UTC offset or Z');
  end;
  return ripresa.check_timestamp(p_field, v_ts);
end $$;

create function ripresa.json_uuid(p_field text, p_value jsonb) returns uuid
language plpgsql stable parallel restricted
as $$
begin
  if jsonb_typeof(p_value) is distinct from 'string' then
    perform ripresa.invalid(p_field, 'must be a UUID string');
  end if;
  begin
    return (p_value #>> '{}')::uuid;
  exception when invalid_text_representation then
    perform ripresa.invalid(p_field, 'must be a UUID string');
  end;
  return null;
end $$;

-- Durations in milliseconds: 0 to 100 years.
create function ripresa.max_duration_ms() returns bigint
language sql immutable parallel safe
as $$ select 3153600000000::bigint $$;

-- Retry delays: at most 7 days.
create function ripresa.max_retry_delay_ms() returns bigint
language sql immutable parallel safe
as $$ select 604800000::bigint $$;
