-- Constraints on the tables of 050 and the columns of 055, added here so those files stay as they
-- are. Like the CHECKs in 050, they are a second line of defence behind the value profile's checks:
-- a bug or a manual edit fails at once, instead of leaving a row that breaks whoever reads it.

-- Every time stored for a task, its lease and its attempts is within the value profile's range
-- (contract section 4), so tick, claims and every SDK can compute with it and decode it. Times the
-- engine computes are clamped to the range (ripresa.add_ms). NULL passes.
alter table ripresa.tasks
  add constraint tasks_enqueued_at_in_profile
    check (enqueued_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  add constraint tasks_started_at_in_profile
    check (started_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  add constraint tasks_finished_at_in_profile
    check (finished_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  add constraint tasks_start_deadline_at_in_profile
    check (start_deadline_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  add constraint tasks_total_deadline_at_in_profile
    check (total_deadline_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  add constraint tasks_attempt_deadline_at_in_profile
    check (attempt_deadline_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  add constraint tasks_progress_at_in_profile
    check (progress_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  -- E17: a retention that runs past the profile's last instant saturates there, which retention
  -- treats as never (430_tick_retention.sql).
  add constraint tasks_expire_at_in_profile
    check (expire_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00');
-- tasks.run_at has had the same CHECK since 050.

alter table ripresa.leases
  add constraint leases_expires_at_in_profile
    check (expires_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00');

alter table ripresa.attempts
  add constraint attempts_started_at_in_profile
    check (started_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  add constraint attempts_ended_at_in_profile
    check (ended_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  add constraint attempts_response_at_in_profile
    check (response_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00');

-- A recorded response (055) is whole: the token, the operation, the request's hash and the status
-- together, from the calls that end an attempt, with a status that call can return (E06's waits,
-- mailboxes and children included).
alter table ripresa.attempts
  add constraint attempts_response_whole check (
    (operation is null and request_hash is null and response_status is null and response_at is null)
    or (operation is not null and lease_token is not null and request_hash is not null
        and response_status is not null and ended_at is not null)),
  add constraint attempts_response_known check (
    (operation, response_status) in (
      ('complete', 'ok'), ('fail', 'retry_scheduled'), ('fail', 'failed'), ('fail', 'cancelled'),
      ('release', 'ok'), ('release', 'cancelled'), ('acknowledge_cancel', 'cancelled'),
      ('quarantine', 'quarantined'), ('sleep', 'suspended'), ('sleep', 'cancelled'),
      ('sleep', 'quarantined'), ('put_checkpoint', 'quarantined'),
      ('receive', 'waiting'), ('receive', 'cancelled'), ('receive', 'quarantined'),
      ('wait_tasks', 'waiting'), ('wait_tasks', 'cancelled'), ('wait_tasks', 'quarantined'),
      ('send', 'quarantined'), ('spawn', 'quarantined'),
      ('continue_as_new', 'continued'), ('continue_as_new', 'cancelled')));
