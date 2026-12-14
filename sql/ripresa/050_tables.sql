-- Shared tables: queues, tasks, attempts, checkpoints, idempotency keys, workers and the audit log.
-- Every bound the value profile sets is also a CHECK constraint, as a second line of defence.

create table ripresa.queues (
  name text primary key,
  paused boolean not null default false,
  -- How long a finished task's history is kept (E17), and how long an idempotency key stays
  -- reserved after that.
  retention_ms bigint not null default 604800000
    check (retention_ms between 0 and 3153600000000),
  default_max_attempts int not null default 5
    check (default_max_attempts between 1 and 1000),
  -- The recovery budget a task gets at enqueue (revised OI-14): how many lost leases it survives.
  default_max_losses int not null default 10
    check (default_max_losses between 1 and 1000),
  default_retry jsonb not null
    default '{"kind": "exponential", "base_ms": 1000, "factor": 2, "max_ms": 300000, "jitter": 0.1}',
  default_lease_ms int not null default 30000
    check (default_lease_ms between 1000 and 3600000),
  created_at timestamptz not null,
  updated_at timestamptz not null
);

-- A ready task's place in the claim order (contract section 7): its ready time, never earlier than
-- its enqueue, less one second per priority level, so priority is a head start in time and a task
-- waiting behind higher priorities ages. The interval has no day or month part, so the result
-- doesn't depend on the time zone and the function is immutable, as a generated column needs.
create function ripresa.claim_rank(p_run_at timestamptz, p_enqueued_at timestamptz, p_priority smallint)
returns timestamptz
language sql immutable parallel safe
as $$ select greatest(p_run_at, p_enqueued_at) - p_priority * interval '1 second' $$;

-- Provenance (E18, contract "Observability (E18)"): the one-byte code of what made a task's last
-- transition, a closed vocabulary. Out of running, the outcome of the attempt it ended, the value
-- written to attempts.outcome; otherwise the operation. Writers name it (entered_code('claim')),
-- which folds to a constant; NULL for a name outside the vocabulary, which the NOT NULL refuses.
create function ripresa.entered_code(p_name text) returns "char"
language sql immutable parallel safe
as $$ select case p_name
  when 'succeeded' then 's' when 'failed' then 'f' when 'lost' then 'l' when 'released' then 'r'
  when 'suspended' then 'u' when 'waiting' then 'w' when 'cancelled' then 'x' when 'quarantined' then 'q'
  when 'create' then 'c' when 'promote' then 'P' when 'claim' then 'C' when 'park' then 'p'
  when 'admit' then 'a' when 'wake' then 'k' when 'deadline' then 'd' when 'cancel' then 'X'
  when 'resume' then 'R' end::"char" $$;

-- The name of a code of entered_code, and of a delta's op (900_metrics_counts.sql): also 'delete'
-- (D) and 'unknown' (?).
create function ripresa.entered_name(p_code "char") returns text
language sql immutable parallel safe
as $$ select case p_code
  when 's' then 'succeeded' when 'f' then 'failed' when 'l' then 'lost' when 'r' then 'released'
  when 'u' then 'suspended' when 'w' then 'waiting' when 'x' then 'cancelled' when 'q' then 'quarantined'
  when 'c' then 'create' when 'P' then 'promote' when 'C' then 'claim' when 'p' then 'park'
  when 'a' then 'admit' when 'k' then 'wake' when 'd' then 'deadline' when 'X' then 'cancel'
  when 'R' then 'resume' when 'D' then 'delete' else 'unknown' end $$;

create table ripresa.tasks (
  id uuid primary key,
  queue text not null references ripresa.queues (name),
  task text not null,
  state text not null check (state in (
    'scheduled', 'ready', 'held', 'running', 'waiting', 'quarantined',
    'succeeded', 'failed', 'cancelled')),
  priority smallint not null default 0,
  -- When the task is due: for a scheduled task the time it becomes ready, for a ready one the
  -- time it became ready, which places it in the claim order (claim_rank).
  run_at timestamptz not null
    check (run_at between '1970-01-01 00:00:00+00' and '9999-12-31 00:00:00+00'),
  handler_version int not null default 1 check (handler_version >= 1),
  payload jsonb not null,
  headers jsonb not null default '{}',
  idempotency_key text,
  max_attempts int not null check (max_attempts between 1 and 1000),
  -- The retry policy, normalized and snapshotted at enqueue (ripresa.check_retry).
  retry jsonb not null,
  -- Claims so far: the fencing token.
  epoch bigint not null default 0 check (epoch >= 0),
  -- Failed attempts since the last reset: the only thing that uses up attempts (max_attempts).
  failures int not null default 0 check (failures >= 0),
  -- The recovery budget (revised OI-14): lost leases since the last reset, against max_losses,
  -- snapshotted at enqueue from the queue's default_max_losses. A lost lease is never a failure.
  losses int not null default 0 check (losses >= 0),
  max_losses int not null default 10 check (max_losses between 1 and 1000),
  -- The epoch at the last reset of both counters (resume, continue_as_new; 0 before any): failures
  -- and losses count the failed and lost attempts above it (I5).
  reset_epoch bigint not null default 0 check (reset_epoch >= 0),
  -- The run: 1 for a new task, one more at each continue_as_new, which starts a fresh history.
  -- Nothing else changes it (retries, lost leases and resume keep it). The claim returns it, so an
  -- SDK's idempotency keys tell the runs apart (contract section 6).
  run int not null default 1 check (run >= 1),
  -- Provenance (E18): what made the last transition (ripresa.entered_code) and its fence time.
  -- Every writer sets both in the one update that changes state, so the metric trigger reads the
  -- whole transition from OLD and NEW; out of running, OLD.entered_at is the claim's time. The
  -- defaults are a creation now, for rows written outside enqueue (tests).
  entered_by "char" not null default 'c' check (entered_by in (
    's', 'f', 'l', 'r', 'u', 'w', 'x', 'q', 'c', 'P', 'C', 'p', 'a', 'k', 'd', 'X', 'R')),
  entered_at timestamptz not null default ripresa.fence_now(),
  -- The lease holder and token, set by the claim. The expiry lives in ripresa.leases.
  worker_id uuid,
  lease_token uuid,
  cancel_requested boolean not null default false,
  result jsonb,
  error jsonb,
  enqueued_at timestamptz not null,
  started_at timestamptz,
  finished_at timestamptz,
  -- When retention may delete the task (E17): finished_at plus its queue's retention_ms at that
  -- moment (ripresa.add_ms, so it saturates at the profile's last instant), set in the same
  -- statement as finished_at by every final transition and cleared by whatever takes the task out
  -- of its final state (resume). A later change of the queue's retention applies to tasks that
  -- finish afterwards (contract section 8, Retention).
  expire_at timestamptz,
  -- Deadlines on the database clock. start_deadline_at is cleared by the first claim.
  start_deadline_at timestamptz,
  total_deadline_at timestamptz,
  run_ms bigint check (run_ms between 0 and 3153600000000),
  progress_ms bigint check (progress_ms between 0 and 3153600000000),
  attempt_deadline_at timestamptz,
  progress_at timestamptz,
  parent_id uuid,
  root_id uuid,
  -- When cancellation of the running attempt was first requested, and the lease length in force
  -- then: once cancel_requested_at + cancel_lease_ms has passed, tick cancels the task itself if the
  -- lease holder hasn't (contract section 2, enforce cancel). Set once by cancel, cleared by a claim.
  cancel_requested_at timestamptz,
  cancel_lease_ms int,
  -- E17 (P3): the task is final and some of its history is still in the live tables, left for
  -- tick's job 72 by the final transition's bound. Set on the finished row, never on a live one.
  history_pending boolean not null default false,
  -- The task's current administrative event (E18, explain): the audit row of the last cancel or
  -- resume of it, written by that call under the task's row lock in the same transaction as the
  -- row, so the last one to take the lock is the current one whatever the audit's times, and a
  -- rollback takes both back. NULL before any. No foreign key: audit rows outlive their task.
  audit_id uuid,
  -- The claim order of a ready task. Every transition that sets run_at, enqueued_at or priority
  -- places the task, without knowing about the ready index.
  claim_rank timestamptz not null
    generated always as (ripresa.claim_rank(run_at, enqueued_at, priority)) stored,
  constraint tasks_lease_iff_running check (
    (state = 'running') = (lease_token is not null and worker_id is not null))
) with (fillfactor = 90);

-- Lease expiry, one row per running task: the running set, bounded by worker concurrency.
-- Renewals update only expires_at, which no index holds, so they are HOT updates while the page
-- has room for the new version:
-- - A renewal batch updates every running task on a page in one transaction, and the old versions
--   can't be pruned until it commits, so a page needs more free space than live rows.
-- - Pruning waits for older snapshots in this database, and for transactions with an xid in any
--   database (PostgreSQL doesn't recompute the horizon while the oldest running xid stays). While
--   one holds it back, a page at fillfactor F absorbs about (100 - F) / F renewal rounds before a
--   row moves to another page, so roughly F% of renewals stop being HOT.
-- Hence a narrow row and the lowest fillfactor: 15 rows a page, a few pages for 1,000 leases.
create table ripresa.leases (
  -- No foreign key to ripresa.tasks (E17, P1): a final task leaves that table with its history, and
  -- every writer of a table that names a task locks the task's row first.
  task_id uuid primary key,
  expires_at timestamptz not null,
  -- The length the last claim or renewal granted: "one lease" for tick's enforced cancellation
  -- (contract section 2).
  lease_ms int not null default 30000 check (lease_ms between 1000 and 3600000)
) with (fillfactor = 10);

-- The ready structure (contract section 7): exactly the ready tasks, by queue, routing key
-- (task, handler_version), then claim order. A claim probes the head of each routing key it
-- serves, so it never steps over work it can't take; held, scheduled, waiting and finished tasks
-- aren't in it at all.
create index tasks_ready on ripresa.tasks (queue, task, handler_version, claim_rank, run_at, id)
  where state = 'ready';
-- Promotion: scheduled tasks by due time.
create index tasks_scheduled on ripresa.tasks (run_at, id) where state = 'scheduled';
-- The running set, bounded by worker concurrency, for the reaper. Renewals don't touch tasks.
create index tasks_running on ripresa.tasks (id) where state = 'running';
-- Start and total deadlines of tasks that aren't running. Running tasks are checked by scanning
-- the running set.
create index tasks_pending_deadline on ripresa.tasks ((least(start_deadline_at, total_deadline_at)), id)
  where state in ('scheduled', 'ready', 'held', 'waiting')
    and (start_deadline_at is not null or total_deadline_at is not null);
-- Operators look for quarantined tasks; flow control's admission count walks a queue's by id
-- (765_flow_count.sql).
create index tasks_quarantined on ripresa.tasks (queue, id) where state = 'quarantined';

-- One row per claim.
create table ripresa.attempts (
  task_id uuid not null,
  epoch bigint not null,
  worker_id uuid not null,
  started_at timestamptz not null,
  ended_at timestamptz,
  outcome text not null default 'running' check (outcome in (
    'running', 'succeeded', 'failed', 'lost', 'released', 'suspended', 'waiting',
    'cancelled', 'quarantined')),
  error jsonb,
  -- The row's stored size as the value profile measures it (E17: the move's bounds), recorded when
  -- the row is written.
  stored_size int not null generated always as (coalesce(octet_length(error::text), 0)) stored,
  primary key (task_id, epoch)
);

-- Durable operations, by sequence number. The first write for a seq wins.
create table ripresa.checkpoints (
  task_id uuid not null,
  seq int not null check (seq >= 0),
  kind text not null check (kind in (
    'step', 'sleep', 'wait', 'spawn', 'send', 'receive', 'patch', 'transaction')),
  name text not null,
  value jsonb not null,
  epoch bigint not null,
  created_at timestamptz not null,
  -- The row's stored size as the value profile measures it (E17: the move's bounds).
  stored_size int not null generated always as (octet_length(value::text)) stored,
  primary key (task_id, seq)
);

-- Idempotency reservations, scoped to a queue. A reservation has no foreign key: it lives while
-- its task exists, and once retention removes the task, until expires_at.
create table ripresa.idempotency_keys (
  queue text not null,
  key text not null,
  task_id uuid not null,
  created_at timestamptz not null,
  expires_at timestamptz,
  -- E17 (C): the bucket the task went to at its final transition, which a keep-move updates; the
  -- reservation lives until that bucket is dropped plus the key's retention. NULL while the task is
  -- live.
  bucket bigint,
  primary key (queue, key)
);
create index idempotency_keys_task on ripresa.idempotency_keys (task_id);

create table ripresa.workers (
  id uuid primary key,
  queues text[] not null default '{}',
  capabilities jsonb not null default '[]',
  sdk text,
  host text,
  pid bigint,
  draining boolean not null default false,
  registered_at timestamptz not null,
  last_seen_at timestamptz not null
);

-- Administrative transitions, with who made them.
create table ripresa.audit (
  id uuid primary key,
  -- The audit's order: each row's place among them all, in the order ripresa.audit() wrote them
  -- (contract, "Roles, privileges and audit (E20)"). Neither `at` (ripresa.now(), the client
  -- statement's start: the same for every action of one statement) nor id (UUIDv7, random within a
  -- millisecond) orders two actions.
  seq bigint generated always as identity,
  at timestamptz not null,
  -- The database role that called (session_user).
  actor text not null,
  -- Who the caller says it acts for, such as a person behind an admin tool.
  on_behalf_of text,
  action text not null,
  task_id uuid,
  details jsonb not null default '{}'
);
create index audit_task on ripresa.audit (task_id, seq);
-- Find a caller's latest intent for one holder without walking unrelated administrative history.
create index audit_migrate_takeover on ripresa.audit (actor collate "C", (details ->> 'caller_pid'), (details ->> 'pid'), seq desc)
  where action = 'migrate_takeover';

-- Rows that a maintenance job could neither process nor quarantine (design rule 6: never silent).
create table ripresa.maintenance_errors (
  id uuid primary key,
  at timestamptz not null,
  job text not null,
  task_id uuid,
  sqlstate text,
  message text
);
