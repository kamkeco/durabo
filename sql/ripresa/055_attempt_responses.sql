-- How a lease-owned call ended an attempt (contract section 3, OI-15): the lease token it
-- presented, the operation, a hash of its small arguments and its exact response, retry_at or
-- wake_at included. A worker whose reply was lost repeats the call; when the operation, token and
-- arguments match, it gets the recorded response again, read-only. Arguments match when they are
-- equal as jsonb: numbers by value, object keys in any order. NULL when the attempt is still
-- running or tick ended it.
alter table ripresa.attempts
  add column lease_token uuid,
  add column operation text,
  add column request_hash bytea,
  add column response_status text,
  add column response_at timestamptz;

-- The registration an attempt ended waiting on (E06, T10): its seq and name, written by the update
-- that ends the attempt (ripresa.suspend), so they outlive the wait row its resolution deletes and
-- a resolver checkpoint can be checked against them (catalog I2r). NULL for any other outcome.
alter table ripresa.attempts
  add column wait_seq int,
  add column wait_name text;

-- A JSON value with every number at its least scale (trim_scale). jsonb compares numbers by value
-- and objects whatever their key order, but its text keeps a number's scale: 1.0 and 1.00e1 render
-- as 1.0 and 10.0. Once trimmed, values equal as jsonb render the same text. (numeric has no
-- negative zero: -0 is 0, and -0.0 is 0.0, which trims to 0.)
create function ripresa.trim_numbers(p_value jsonb) returns jsonb
language plpgsql immutable parallel safe
as $$
begin
  case jsonb_typeof(p_value)
    when 'number' then
      return to_jsonb(trim_scale(p_value::numeric));
    when 'array' then
      return (select coalesce(jsonb_agg(ripresa.trim_numbers(e.value) order by e.n), '[]'::jsonb)
              from jsonb_array_elements(p_value) with ordinality as e(value, n));
    when 'object' then
      return (select coalesce(jsonb_object_agg(e.key, ripresa.trim_numbers(e.value)), '{}'::jsonb)
              from jsonb_each(p_value) as e);
    else
      return p_value;
  end case;
end $$;

-- A request's identity, for its small arguments: the SHA-256 of their jsonb text with every number
-- trimmed, so arguments equal as jsonb hash the same, whatever their key order, spacing or numbers'
-- scale, and others don't. A large value isn't hashed: recorded_response compares it with the copy
-- the engine stores anyway.
create function ripresa.request_hash(p_arguments jsonb) returns bytea
language plpgsql immutable parallel safe
as $$
declare
  v_text text := p_arguments::text;
begin
  -- jsonb writes numbers without exponents, so only a fraction ending in 0 can carry extra scale;
  -- without one (a match inside a string only costs the walk), the text is already canonical.
  if v_text ~ '\.[0-9]*0([^0-9]|$)' then
    v_text := ripresa.trim_numbers(p_arguments)::text;
  end if;
  return sha256(convert_to(v_text, 'UTF8'));
end $$;

-- The response a lease-owned call already gave: when the attempt (p_task_id, p_epoch) was ended by
-- this operation, presenting this token, with these arguments. Small arguments are compared by
-- their request_hash. A large one is compared, by jsonb equality, with the copy the engine stores
-- anyway: p_error with the attempt's error (fail, quarantine), p_result with the task's result
-- (complete: a succeeded task never runs again, so its result is that attempt's). Always one row,
-- of NULLs when there is no such response. Read under the task's row lock, which the caller holds.
-- 070_history.sql replaces it with the read over both places (E17, P1, LeaseCall).
create function ripresa.recorded_response(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_operation text, p_request_hash bytea,
  p_error jsonb default null, p_result jsonb default null,
  out o_status text, out o_at timestamptz)
language sql stable
as $$
  select a.response_status, a.response_at
  from (select) as one
  left join ripresa.attempts as a
    on a.task_id = p_task_id and a.epoch = p_epoch and a.lease_token = p_lease_token
   and a.operation = p_operation and a.request_hash = p_request_hash
   and (p_error is null or a.error = p_error)
   and (p_result is null or exists (
     select 1 from ripresa.tasks as t where t.id = p_task_id and t.result = p_result))
$$;
