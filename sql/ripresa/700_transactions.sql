-- Transactional steps (E08; core contract, section "Transactional steps (E08)").
--
-- A transactional step's own SQL and its checkpoint commit together or not at all: the SDK runs
-- the step's SQL on a connection to the engine's database, inside a transaction, and then, on that
-- same connection and in that same transaction, calls transaction_checkpoint, which checks the
-- lease under the task's row lock and writes the checkpoint. The checkpoint's status decides
-- whether the SDK commits: only `stored` commits. The row lock is held until the caller's commit,
-- so neither tick nor a claim can take the task over between the check and the commit.

-- A transaction checkpoint's value: the step envelope, exactly one of {"ok": <value>} (what the
-- step's function returned, committed with its SQL) and {"error": <error object>} (what it raised
-- when the handler survived the failure: written alone, after the step's transaction rolled back).
-- Every lease-owned call checks a stored checkpoint with corrupt_checkpoint before it returns it or
-- acts on it (put_checkpoint's exists and conflict, transaction_checkpoint's exists, E06's calls),
-- so this replaces 310_checkpoints.sql's to hold the transaction kind to the envelope there. Every
-- other kind is left to check_checkpoint_value, the per-kind validator that the epics adding kinds
-- replace (E06's 500_waits.sql does), so this file and theirs compose in either merge order. It
-- doesn't rename that validator to wrap it: scripts/check-sql.mjs reads no statement that renames a
-- function, so an install file may hold none.
create or replace function ripresa.corrupt_checkpoint(p_stored ripresa.checkpoints) returns jsonb
language plpgsql stable
as $$
begin
  if p_stored.kind = 'transaction' then
    perform ripresa.check_step_value(format('checkpoints[%s].value', p_stored.seq), p_stored.value);
  else
    perform ripresa.check_checkpoint_value(
      format('checkpoints[%s].value', p_stored.seq), p_stored.kind, p_stored.value);
  end if;
  return null;
exception when data_exception then
  return jsonb_build_object('type', 'corrupt_checkpoint', 'message', sqlerrm,
    'seq', p_stored.seq, 'kind', p_stored.kind, 'name', p_stored.name);
end $$;

-- Writes the checkpoint of transactional step p_seq, named p_name, in the caller's transaction:
-- call it on the connection that ran the step's SQL, after that SQL and before COMMIT. p_xact_id is
-- that transaction's id, which the SDK read with pg_current_xact_id() as the transaction's first
-- statement, before the step's code ran: if the step's code ended the transaction itself (a COMMIT
-- or a ROLLBACK), this call runs in another one, and must write nothing. It is null only for an
-- {"error"} value, which is written alone, in a transaction of its own (22023 otherwise). Fenced
-- like put_checkpoint: the task row is locked (FOR NO KEY UPDATE) and the lease checked against the
-- fence clock read after the lock. It writes nothing but the checkpoint (and the task's progress
-- time), and nothing at all unless the status is stored. Status: lease_lost first, then
-- transaction_ended, then stored if p_seq is free, or else exists, conflict or corrupt:
--   lease_lost the attempt no longer holds the lease: roll back, and stop;
--   transaction_ended  the current transaction isn't p_xact_id: the step's code ended it, so what
--              it committed is outside the step and the rest rolled back. Value is null: roll back,
--              and fail the step without running it again (TransactionEnded, non-retryable);
--   stored     the checkpoint is written, value as stored: COMMIT (the step's SQL commits with it);
--   exists     p_seq already holds this transaction (it committed before): value is the stored one;
--              roll back, so the step's SQL doesn't commit twice, and use the stored value;
--   conflict   p_seq holds another kind or name (the replay diverged): value is the stored one;
--              roll back, and quarantine the task as nondeterministic;
--   corrupt    p_seq holds this transaction, but its stored value fails the transaction schema:
--              value is the error that quarantines the task, {"type": "corrupt_checkpoint",
--              "message", "seq", "kind", "name"}. The caller's transaction rolls back, so the engine
--              can't quarantine from here: roll back, then call quarantine with that error.
-- It ends no attempt and records no response: a repeat of a call that committed answers exists.
-- So the same call made again in a new transaction, with that transaction's own id and rolled back
-- afterwards, tells whether a COMMIT whose outcome is unknown committed (exists) or not (stored): it
-- takes the task's row lock, which that COMMIT holds while it is in flight, so it answers after it.
create function ripresa_v1.transaction_checkpoint(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_seq int, p_name text, p_value jsonb, p_xact_id xid8)
returns table (status text, value jsonb)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_lock record;
  v_now timestamptz;
  v_value jsonb;
  v_task ripresa.tasks;
  v_stored ripresa.checkpoints;
  v_corrupt jsonb;
begin
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  perform ripresa.check_seq(p_seq);
  perform ripresa.check_text('name', p_name, 255);
  v_value := ripresa.check_step_value('value', p_value);
  if p_xact_id is null and v_value ? 'ok' then
    perform ripresa.invalid('xact_id', 'must not be null with an {"ok"} value: it is the id of the step''s'
      ' transaction, read with pg_current_xact_id() as its first statement');
  end if;

  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  v_now := v_lock.o_now;
  if v_task.id is null then
    status := 'lease_lost';
    return next;
    return;
  end if;
  -- The row lock gave this transaction an id, if the step's statements hadn't.
  if p_xact_id is not null and p_xact_id <> pg_current_xact_id() then
    status := 'transaction_ended';
    return next;
    return;
  end if;
  insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
  values (p_task_id, p_seq, 'transaction', p_name, v_value, p_epoch, v_now)
  on conflict (task_id, seq) do nothing;
  if found then
    -- Durable progress, for the progress deadline. progress_at is in no index: a HOT update.
    if v_task.progress_ms is not null then
      update ripresa.tasks as t set progress_at = v_now where t.id = p_task_id;
    end if;
    status := 'stored';
    value := v_value;
    return next;
    return;
  end if;
  select * into v_stored from ripresa.checkpoints as c where c.task_id = p_task_id and c.seq = p_seq;
  if v_stored.kind <> 'transaction' or v_stored.name <> p_name then
    status := 'conflict';
    value := v_stored.value;
    return next;
    return;
  end if;
  v_corrupt := ripresa.corrupt_checkpoint(v_stored);
  if v_corrupt is not null then
    status := 'corrupt';
    value := v_corrupt;
    return next;
    return;
  end if;
  status := 'exists';
  value := v_stored.value;
  return next;
end $$;

-- Identifies the engine's database, so that an SDK can refuse a transactional step on a connection
-- to another database (the step's SQL and its checkpoint must commit in one transaction, so on one
-- database) with a clear error, before running anything: an SDK reads it once on its own
-- connection and once on each connection an application hands it, and compares the ids. The id
-- is opaque text, equal on every connection to this database and different on any other: it names
-- the cluster (its system identifier, where the engine's owner may read it), the database (its
-- oid) and this installation (its time). A physical copy of the cluster started on its own shares
-- it. database is the database's name, for error messages. A connection to a database without
-- Ripresa fails to call it (3F000, 42883 or 42501): that is another database too.
create function ripresa_v1.engine_database()
returns table (id text, database text)
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_system text;
begin
  begin
    select s.system_identifier::text into v_system from pg_control_system() as s;
  exception when insufficient_privilege then
    v_system := null;
  end;
  id := concat_ws('/', coalesce(v_system, 'unknown'),
    (select d.oid::text from pg_database as d where d.datname = current_database()),
    (select ripresa.iso(i.installed_at) from ripresa.installation as i order by i.installed_at limit 1));
  database := current_database();
  return next;
end $$;
