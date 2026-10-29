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
begin
  -- Without the setting there's no virtual clock (ripresa.fake_now(), 000_schemas.sql).
  if coalesce(current_setting('ripresa.fake_now', true), '') = '' then
    return clock_timestamp();
  end if;
  return coalesce(ripresa.fake_now(), clock_timestamp());
end $$;
