-- The fence clock (contract section 1).
--
-- ripresa.now() is the start of the client statement. A call can wait for a row lock long after
-- that, so deciding with it whether a lease is still live would let a call that waited past the
-- lease's expiry revive the lease. Whatever a function decides or records under a task's row lock
-- uses this clock instead, read once after the lock is taken: the database's current time, or on a
-- test install whose session set ripresa.fake_now, that virtual time, so virtual clocks stay whole.

create function ripresa.fence_now() returns timestamptz
language plpgsql volatile
as $$
declare
  v_now timestamptz := ripresa.now();
begin
  -- ripresa.now() differs from the statement's start only when a fake clock is in effect.
  if v_now is distinct from statement_timestamp() then
    return v_now;
  end if;
  return clock_timestamp();
end $$;
