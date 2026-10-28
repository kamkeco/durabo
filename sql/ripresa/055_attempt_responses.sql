-- How a lease-owned call ended an attempt (contract section 3, OI-15): the lease token it
-- presented, the operation, a hash of its arguments and its exact response, retry_at or wake_at
-- included. A worker whose reply was lost repeats the call; when the operation, token and arguments
-- match, it gets the recorded response again, read-only. NULL when the attempt is still running or
-- tick ended it.
alter table ripresa.attempts
  add column lease_token uuid,
  add column operation text,
  add column request_hash bytea,
  add column response_status text,
  add column response_at timestamptz;

-- A request's identity: the SHA-256 of its arguments as jsonb text, which is the same for the
-- same JSON whatever its key order or spacing.
create function ripresa.request_hash(p_arguments jsonb) returns bytea
language sql immutable parallel safe
as $$ select sha256(convert_to(p_arguments::text, 'UTF8')) $$;

-- The response a lease-owned call already gave: when the attempt (p_task_id, p_epoch) was ended by
-- this operation, presenting this token, with these arguments. Always one row, of NULLs when there
-- is no such response. Read under the task's row lock, which the caller holds.
create function ripresa.recorded_response(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_operation text, p_request_hash bytea,
  out o_status text, out o_at timestamptz)
language sql stable
as $$
  select a.response_status, a.response_at
  from (select) as one
  left join ripresa.attempts as a
    on a.task_id = p_task_id and a.epoch = p_epoch and a.lease_token = p_lease_token
   and a.operation = p_operation and a.request_hash = p_request_hash
$$;
