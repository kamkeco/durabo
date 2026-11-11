-- Counts maintained incrementally (E18, contract "Observability (E18)"): every transition of a task
-- writes one row to ripresa.metric_deltas in its own transaction, from a row trigger on
-- ripresa.tasks. Every writer changes a task's state in one update that also writes its provenance
-- (tasks.entered_by, tasks.entered_at, 050_tables.sql) and every column the transition changes, so
-- the trigger reads the whole transition from OLD and NEW and nothing else. The tick job that folds
-- the deltas into published cuts, and the reads, are in 901 and 905.
--
-- A delta: the task's routing key (queue, task, version), its kind, the edge from_state → to_state
-- ('-' for an insert's from and a delete's to), its op and cause, and ms:
-- - kind: m a move (both gauges, the edge and the events); o out of the old routing key (its
--   from-state's gauge, the edge, the events) and i into the new one (its to-state's gauge only), the
--   pair a transition that changes the routing key writes (continue_as_new into another version), so
--   it is never an enqueue; r a repair (gauges only, recount_metrics).
-- - op: NEW.entered_by (ripresa.entered_code); c for an insert, D for the delete of a live task, and
--   ? (unknown) for a transition out of running whose writer left the claim's code: a writer that
--   forgot to set entered_by.
-- - cause: the error's type in the fixed vocabulary (ripresa.metric_cause) when op is failed, lost,
--   deadline or quarantined, else ''; the error is read only then, so a large stored error costs a
--   claim or a completion nothing.
-- - ms: schedule-to-start on a claim (NEW.entered_at - OLD.run_at), the attempt's duration on a
--   transition out of running (NEW.entered_at - OLD.entered_at, OLD.entered_at being the claim's).
-- - xact: the writer's top-level transaction id, for the fold's seal (2.2).
-- An insert with a fresh identity key decides nothing, takes no row lock and meets no conflict at
-- any isolation level; it commits or rolls back with the transition, subtransactions included.
create table ripresa.metric_deltas (
  id bigint generated always as identity primary key,
  xact xid8 not null default pg_current_xact_id(),
  queue text not null,
  task text not null,
  version int not null,
  kind "char" not null default 'm' check (kind in ('m', 'o', 'i', 'r')),
  from_state text not null,
  to_state text not null,
  op "char" not null,
  cause text not null default '',
  ms bigint,
  n int not null default 1
);
-- Inserted and deleted at the transition rate, as flow_free is.
alter table ripresa.metric_deltas set (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 500);

-- A cause label: the engine's and the SDKs' shared error types, else 'error'. A handler's own error
-- type is the application's and unbounded, so it is never a label.
create function ripresa.metric_cause(p_type text) returns text
language sql immutable parallel safe
as $$ select case when p_type in ('lease_expired', 'deadline_exceeded', 'cancel_enforced', 'maintenance_error',
  'missing_child', 'corrupt_checkpoint', 'cancelled', 'nondeterminism', 'undecodable_checkpoint', 'value_profile',
  'step_timeout', 'unknown_task', 'recovery_budget_exhausted') then p_type else 'error' end $$;

-- The trigger: the delta from OLD and NEW alone, no read of any other row.
create function ripresa.metric_moved() returns trigger
language plpgsql
as $$
declare
  v_op "char";
  v_cause text := '';
  v_ms bigint;
begin
  if tg_op = 'INSERT' then
    insert into ripresa.metric_deltas (queue, task, version, from_state, to_state, op)
    values (new.queue, new.task, new.handler_version, '-', new.state, 'c');
    return null;
  elsif tg_op = 'DELETE' then
    insert into ripresa.metric_deltas (queue, task, version, from_state, to_state, op)
    values (old.queue, old.task, old.handler_version, old.state, '-', 'D');
    return null;
  end if;
  v_op := new.entered_by;
  if old.state = 'running' and new.state <> 'running' then
    -- Only a claim enters running: its code left on the way out is a writer that forgot.
    if v_op = 'C' then
      v_op := '?';
    end if;
    v_ms := ripresa.ms_between(old.entered_at, new.entered_at);
  elsif new.state = 'running' then
    v_ms := ripresa.ms_between(old.run_at, new.entered_at);
  end if;
  if v_op in ('f', 'l', 'd', 'q') then
    v_cause := ripresa.metric_cause(new.error ->> 'type');
  end if;
  if (old.queue, old.task, old.handler_version) is distinct from (new.queue, new.task, new.handler_version) then
    insert into ripresa.metric_deltas (queue, task, version, kind, from_state, to_state, op, cause, ms)
    values (old.queue, old.task, old.handler_version, 'o', old.state, new.state, v_op, v_cause, v_ms),
           (new.queue, new.task, new.handler_version, 'i', old.state, new.state, v_op, v_cause, null);
  else
    insert into ripresa.metric_deltas (queue, task, version, from_state, to_state, op, cause, ms)
    values (new.queue, new.task, new.handler_version, old.state, new.state, v_op, v_cause, v_ms);
  end if;
  return null;
end $$;

-- An insert; an update of the state or of the routing key; the delete of a live task. The WHEN
-- clauses are evaluated in C without calling the function, so the other updates of a task (its
-- progress, wait version, mailbox, flags) and the deletes of finished tasks (retention, purge),
-- which no gauge counts, cost nothing per row. E17 (P1, E18's handoff): a final transition's move
-- deletes the final row (skipped, as a final task's delete), and Resume's move back inserts the row
-- with its final state, which no enqueue writes: skipped, so the resume's update to ready is the one
-- transition counted.
create trigger tasks_metric_insert after insert on ripresa.tasks
for each row when (new.state not in ('succeeded', 'failed', 'cancelled'))
execute function ripresa.metric_moved();
create trigger tasks_metric_update after update of state, queue, task, handler_version on ripresa.tasks
for each row when ((old.state, old.queue, old.task, old.handler_version)
                   is distinct from (new.state, new.queue, new.task, new.handler_version))
execute function ripresa.metric_moved();
create trigger tasks_metric_delete after delete on ripresa.tasks
for each row when (old.state not in ('succeeded', 'failed', 'cancelled'))
execute function ripresa.metric_moved();

-- TRUNCATE ripresa.tasks (test installs) leaves nothing to count: the deltas go with it, and the
-- fold's pending and cut rows and its key directory (901_metrics_fold.sql), by one TRUNCATE in the
-- same transaction. TRUNCATE isn't MVCC-safe: a REPEATABLE READ or SERIALIZABLE snapshot older
-- than the reset sees the tasks table empty, so it must see the counts empty too (a DELETE would
-- leave it the old rows: GPT-6 Astra's B1 on 1a), or, holding a lock on one of them already, make
-- the reset wait (or end in a deadlock), never see live gauges beside no task. CONTINUE IDENTITY:
-- delta ids only grow, so the published low-water marks stay below every new delta, and the
-- published generations stay (an empty cut). The open round starts again from its seal; the fold's
-- row is read by the fold alone, at READ COMMITTED. PL/pgSQL, so it may name the tables 901
-- creates. The only TRUNCATE in the engine (check-sql's truncate rule).
create function ripresa.metric_truncated() returns trigger
language plpgsql
as $$
begin
  truncate ripresa.metric_deltas, ripresa.metric_pending, ripresa.metric_queue_cut, ripresa.metric_key_cut,
    ripresa.metric_key_dir continue identity;
  update ripresa.metric_fold as f set phase = 's', snap = null, seal_max = null, seal_xid = null, seal_at = null,
    passed = null, next_low = null, batch = 0, a_queue = null, a_task = null, a_version = null
  where f.id = true;
  return null;
end $$;
create trigger tasks_metric_truncate after truncate on ripresa.tasks
for each statement execute function ripresa.metric_truncated();
