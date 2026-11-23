-- Patches (E11; contract section "Changing workflow code (E11)", design docs/design/versioning.md,
-- section 2.1). A patch is a change id a run records outside the operations' numbering: a row of
-- ripresa.checkpoints of kind patch, the id as name, the value {"seq": k} (k, the seq the run's next
-- durable call would take when the patch was taken), and a negative seq: -1 for the run's first
-- patch, -2 for the next, at most 1,000 a run. checkpoints() returns seq > p_after_seq with
-- p_after_seq at least -1, so it never returns one; continue_as_new, retention and purge delete a
-- run's patches with its checkpoints.

-- Patches at -1 to -1000, every other kind at 0 or more (replacing 050_tables.sql's seq >= 0).
alter table ripresa.checkpoints
  drop constraint checkpoints_seq_check,
  add constraint checkpoints_seq_check check ((kind = 'patch') = (seq < 0) and seq >= -1000);

-- 060_constraints.sql's list of the responses a call that ended an attempt can record, with
-- patched's: its quarantine of a corrupt patch records its response as put_checkpoint's does.
alter table ripresa.attempts
  drop constraint attempts_response_known,
  add constraint attempts_response_known check (
    (operation, response_status) in (
      ('complete', 'ok'), ('fail', 'retry_scheduled'), ('fail', 'failed'), ('fail', 'cancelled'),
      ('release', 'ok'), ('release', 'cancelled'), ('acknowledge_cancel', 'cancelled'),
      ('quarantine', 'quarantined'), ('sleep', 'suspended'), ('sleep', 'cancelled'),
      ('sleep', 'quarantined'), ('put_checkpoint', 'quarantined'),
      ('receive', 'waiting'), ('receive', 'cancelled'), ('receive', 'quarantined'),
      ('wait_tasks', 'waiting'), ('wait_tasks', 'cancelled'), ('wait_tasks', 'quarantined'),
      ('send', 'quarantined'), ('spawn', 'quarantined'),
      ('continue_as_new', 'continued'), ('continue_as_new', 'cancelled'),
      ('patched', 'quarantined'), ('log_append', 'quarantined')));

-- A patch's value, {"seq": <integer from 0 to 2147483647>} and nothing else: returns the seq, or
-- raises 22023.
create function ripresa.patch_seq(p_field text, p_value jsonb) returns int
language plpgsql stable parallel safe
as $$
begin
  if jsonb_typeof(p_value) is distinct from 'object' or not (p_value ? 'seq' and p_value - 'seq' = '{}'::jsonb) then
    perform ripresa.invalid(p_field, 'must be {"seq": <integer from 0 to 2147483647>}');
  end if;
  return ripresa.json_int(p_field || '.seq', p_value -> 'seq', 0, 2147483647);
end $$;

-- The engine's per-kind validator (310_checkpoints.sql), replaced to hold the patch kind to its
-- schema, so every lease-owned call that checks a stored checkpoint (ripresa.corrupt_checkpoint)
-- checks a patch too. It carries the branches of the replacements before it: E06's kinds
-- (500_waits.sql) and E08's transaction kind (which 700_transactions.sql checks in
-- corrupt_checkpoint, before this validator, with the same schema).
create or replace function ripresa.check_checkpoint_value(p_field text, p_kind text, p_value jsonb)
returns void
language plpgsql stable
as $$
begin
  case p_kind
    when 'step' then
      perform ripresa.check_step_value(p_field, p_value);
    when 'sleep' then
      perform ripresa.sleep_wake_at(p_field, p_value);
    when 'spawn', 'send', 'receive', 'wait' then
      perform ripresa.check_wait_checkpoint(p_field, p_kind, p_value);
    when 'transaction' then
      perform ripresa.check_step_value(p_field, p_value);
    when 'patch' then
      perform ripresa.patch_seq(p_field, p_value);
    when 'log' then
      perform ripresa.check_log_checkpoint(p_field, p_value);                            -- E22
    else
      perform ripresa.check_json(p_field, p_value);
  end case;
end $$;

-- Records change id p_name for the run, taken when the run had reserved p_seq seqs (k: the seq its
-- next durable call would take). Lease-owned and fenced like put_checkpoint.
--
-- An isolation restriction under contract section 3's Snapshots rule: whether the run holds a
-- checkpoint at k or later is a decision on rows that may be absent, which locking the rows a
-- snapshot returns doesn't protect. So it refuses REPEATABLE READ and SERIALIZABLE (25000) before
-- anything else; its first statement after the argument checks locks the task row (lock_lease);
-- and the patch and the checkpoints are read by later statements, each with a new READ COMMITTED
-- snapshot, which holds every writer that committed before the lock was granted. Every writer of
-- a checkpoint at a seq of 0 or more takes the task row lock before it inserts and holds it until
-- its transaction ends (scripts/check-sql.mjs lists them), so a writer that comes later commits
-- after the patch.
--
-- Status, in this order:
--   lease_lost   the attempt no longer holds the lease;
--   exists       the run recorded p_name already: seq is the k it was taken with (its stored value
--                is checked first: one that isn't {"seq": <int>} quarantines the task with
--                corrupt_checkpoint, status quarantined, and the lease is released);
--   conflict     the run holds a checkpoint at p_seq or later: seq, kind and name are the lowest
--                one's, and nothing is written;
--   stored       recorded at the run's next negative seq; seq is p_seq. Counts as progress.
-- stored and exists return kind patch and name p_name. A run already holding 1,000 patches raises
-- RP003 (CONSTRAINT max_task_patches), writing nothing. stored, exists and conflict end no attempt
-- and record no response: a repeat gets exists or conflict again (a run's history only grows), and
-- RP003 again. quarantined ends the attempt and records its response (operation patched, the
-- request hash of [p_seq, p_name]): a repeat with the same arguments gets quarantined again, any
-- other lease_lost.
create function ripresa_v1.patched(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_seq int, p_name text)
returns table (status text, seq int, kind text, name text)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_lock record;
  v_now timestamptz;
  v_task ripresa.tasks;
  v_hash bytea;
  v_stored ripresa.checkpoints;
  v_corrupt jsonb;
  v_next int;
begin
  if current_setting('transaction_isolation') in ('repeatable read', 'serializable') then
    raise exception 'patched must run at READ COMMITTED, not %', current_setting('transaction_isolation')
      using errcode = 'invalid_transaction_state',
        detail = 'patched decides whether the run holds a checkpoint at the seq or later, rows an older snapshot '
          'may not have: it locks the task row, then reads in later READ COMMITTED statements, which see every '
          'writer that committed before the lock (contract section 3, "Snapshots").',
        hint = 'Call patched on the SDK''s own connection, at READ COMMITTED, outside the application''s transaction.';
  end if;
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  perform ripresa.check_seq(p_seq);
  perform ripresa.check_name('name', p_name);
  v_hash := ripresa.request_hash(jsonb_build_array(p_seq, p_name));

  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  v_now := v_lock.o_now;
  if v_task.id is null then
    -- A repeat of the call that quarantined the task over a corrupt patch gets that response again.
    status := coalesce((ripresa.recorded_response(p_task_id, p_epoch, p_lease_token, 'patched', v_hash)).o_status,
      'lease_lost');
    return next;
    return;
  end if;

  -- Each read below is a statement of its own: under READ COMMITTED it takes a new snapshot, taken
  -- after the lock was granted.
  select * into v_stored from ripresa.checkpoints as c
  where c.task_id = p_task_id and c.seq < 0 and c.kind = 'patch' and c.name = p_name;
  if found then
    v_corrupt := ripresa.corrupt_checkpoint(v_stored);
    if v_corrupt is not null then
      -- One update of the task with its error and provenance (E18's handoff checklist).
      perform ripresa.end_running(p_task_id, p_epoch, 'quarantined', 'quarantined', null, v_now, v_corrupt,
        null, null, p_lease_token, 'patched', v_hash, 'quarantined', null);
      status := 'quarantined';
      return next;
      return;
    end if;
    status := 'exists';
    seq := ripresa.patch_seq('value', v_stored.value);
    kind := 'patch';
    name := p_name;
    return next;
    return;
  end if;

  select c.seq, c.kind, c.name into seq, kind, name
  from ripresa.checkpoints as c
  where c.task_id = p_task_id and c.seq >= p_seq
  order by c.seq
  limit 1;
  if found then
    status := 'conflict';
    return next;
    return;
  end if;

  v_next := coalesce((select c.seq from ripresa.checkpoints as c
                      where c.task_id = p_task_id and c.seq < 0
                      order by c.seq limit 1), 0) - 1;
  if v_next < -1000 then
    raise exception 'task %: at most 1000 patches per run', p_task_id
      using errcode = 'RP003', constraint = 'max_task_patches',
            hint = 'Retire patches the run no longer needs from the code, or bound the workflow with continue_as_new.';
  end if;
  insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
  values (p_task_id, v_next, 'patch', p_name, jsonb_build_object('seq', p_seq), p_epoch, v_now);
  -- Durable progress, for the progress deadline. progress_at is in no index: a HOT update.
  if v_task.progress_ms is not null then
    update ripresa.tasks as t set progress_at = v_now where t.id = p_task_id;
  end if;
  status := 'stored';
  seq := p_seq;
  kind := 'patch';
  name := p_name;
  return next;
end $$;

-- What an attempt replays against, read once before the handler runs (with the first page of
-- checkpoints, at every attempt above epoch 1): the run's highest seq of 0 or more (-1 when it has
-- none) and its patches' names in the order taken. Read without a lease, like checkpoints, and over
-- both places as checkpoints() reads (E17, P1, Read; final review D4): a live task's from the live
-- table alone, a finished one's from the live table (what its move left pending, or an overflow
-- task's) and its bucket's twin, each row in one place, all under the STABLE function's one
-- snapshot.
create function ripresa_v1.replay_outline(p_task_id uuid)
returns table (last_seq int, patches text[])
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
begin
  if p_task_id is null then
    perform ripresa.invalid('task_id', 'must not be null');
  end if;
  if exists (select 1 from ripresa.tasks as t where t.id = p_task_id) then
    return query
      select coalesce((select c.seq from ripresa.checkpoints as c
                       where c.task_id = p_task_id and c.seq >= 0
                       order by c.seq desc limit 1), -1),
             coalesce((select array_agg(c.name order by c.seq desc) from ripresa.checkpoints as c
                       where c.task_id = p_task_id and c.seq < 0), '{}'::text[]);
    return;
  end if;
  return query
    select greatest(coalesce((select c.seq from ripresa.checkpoints as c
                              where c.task_id = p_task_id and c.seq >= 0
                              order by c.seq desc limit 1), -1),
                    coalesce((select c.seq from ripresa.finished_checkpoints as c
                              where c.task_id = p_task_id and c.seq >= 0
                              order by c.seq desc limit 1), -1)),
           coalesce((select array_agg(c.name order by c.seq desc) from (
                       select c.seq, c.name from ripresa.checkpoints as c where c.task_id = p_task_id and c.seq < 0
                       union all
                       select c.seq, c.name from ripresa.finished_checkpoints as c where c.task_id = p_task_id and c.seq < 0) as c),
                    '{}'::text[]);
end $$;
