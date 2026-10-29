-- Push wake-ups (E07): notifications sent at commit when work becomes claimable and when a task
-- finishes. Contract: docs/design/core-contract.md, "Notifications"; wake arming:
-- docs/design/wake-arming.md.
--
-- A notification is only a hint. A worker that misses one still finds the work through claim and
-- tick's next_due_at (the safety poll), so nothing here may make the transaction that triggers it
-- fail, and nothing here is needed for correctness.
--
-- Channels (lowercase, so LISTEN needs no quoting):
--   ripresa_wake_<shard>       work became claimable on a queue of this shard (0 to 63), while a
--                              worker of the shard is armed; empty payload. A worker giving up
--                              its arm hands over on it with payload 'handover' (620_wake.sql)
--   ripresa_result_<32 hex>    this task finished: succeeded, failed or cancelled; only for a
--                              task whose result someone watches (notify_result, below)
--   ripresa_ping_<suffix>      listener health checks, sent only by ping_listener
--
-- Triggers on ripresa.tasks send them, so every function that makes one of these transitions,
-- including those added later (E06 waits, E09 slots), notifies without calling anything.
--
-- Wake-ups by idle arming: a producer, any transaction that makes work claimable on shard s,
-- notifies s only while a worker of s is armed, that is holds s's arm key (lock_space(), 1000 + s)
-- exclusively at session level (620_wake.sql). Its decision is a try of that key in shared mode,
-- taken just before commit, once per shard and transaction: false (a worker is armed) notifies;
-- true keeps the key shared to the end of the transaction, so no worker can arm before the rows
-- are visible, and a worker that arms afterwards finds them when it claims again. A busy shard's
-- producers notify nobody and never take NOTIFY's cluster-wide commit lock.
--
-- The first ready row of a shard, of a queue whose wake-ups are on, queues the decision (a
-- deferred constraint trigger) and marks the shard (a transaction-local setting); the wake
-- triggers' WHEN clauses skip the shard's later rows, so enqueue_many's thousand rows queue one
-- event per shard, and a multi-row update one per shard too: the marking runs in the WHEN clause
-- of each row as it's written. A row of a queue whose wake-ups are off (its switch or the
-- installation's) queues and marks nothing, so the transaction's later ready rows ask again: a
-- switch turned on in the middle of a transaction, or another queue of the shard with its own
-- switch on, still gets the shard its decision at commit. The update trigger's WHEN clause
-- leaves updates that ready nothing (claims, completions) costing nothing more.

-- The switches, one row per scope: '*' for the installation, or a queue name (never '*'). A
-- missing row means on. A queue's notifications go out only while both its row and the
-- installation's allow them.
create table ripresa.notify_settings (
  scope text primary key,
  wake boolean not null default true,
  results boolean not null default true,
  updated_at timestamptz not null
);

-- Above this share of PostgreSQL's notification queue, wake-ups and result notifications stop
-- until it drains. The queue is shared by the whole cluster and holds every notification until
-- the slowest listener (in any database) has read it; when it fills, every commit that notifies
-- fails. Stopping at half leaves the other half as headroom for a stuck listener elsewhere. It's
-- not a guarantee: the check runs before commit, not atomically with it, so commits that pass it
-- together can still fill the queue (contract, "Notifications").
create function ripresa.notify_queue_limit() returns double precision
language sql immutable parallel safe
as $$ select 0.5::double precision $$;

-- Wake shards: a constant of protocol 1.
create function ripresa.wake_shards() returns int
language sql immutable parallel safe
as $$ select 64 $$;

-- A queue's shard: a 64-bit hash of the name (the hash PostgreSQL's hash partitioning keeps stable
-- across versions) modulo the shard count.
create function ripresa.wake_shard(p_queue text) returns int
language sql immutable parallel safe
as $$ select ((hashtextextended(p_queue, 0) & 9223372036854775807) % ripresa.wake_shards())::int $$;

-- The wake channel of a queue.
create function ripresa.wake_channel(p_queue text) returns text
language sql immutable parallel safe
as $$
  select 'ripresa_wake_'
    || ((hashtextextended(p_queue, 0) & 9223372036854775807) % ripresa.wake_shards())::text
$$;

-- The wake keys of shard p_shard, in lock_space() (contract section 8, "Advisory-lock keys"): the
-- arm, 1000 + s, which a sentinel holds exclusively and producers try shared; and the cover,
-- 1100 + s, which covered workers hold shared (620_wake.sql).
create function ripresa.wake_arm_key(p_shard int) returns int
language sql immutable parallel safe
as $$ select 1000 + p_shard $$;

create function ripresa.wake_cover_key(p_shard int) returns int
language sql immutable parallel safe
as $$ select 1100 + p_shard $$;

create function ripresa.result_channel(p_task_id uuid) returns text
language sql immutable parallel safe
as $$ select 'ripresa_result_' || replace(p_task_id::text, '-', '') $$;

-- The shards whose decision this transaction has queued are marked in one transaction-local
-- setting, ripresa.wake_marks: ',3,,17,' once shards 3 and 17 are. It's reset at every commit or
-- abort and rolled back with a subtransaction, like the queued decision itself (PostgreSQL drops
-- the deferred trigger events of a subtransaction that rolls back). Its name is a literal, as
-- scripts/check-sql.mjs requires of every setting a function reads or changes. A queue's mark is
-- its shard between commas, so no mark is found inside another.
create function ripresa.wake_mark(p_queue text) returns text
language sql immutable parallel safe
as $$
  select ','
    || ((hashtextextended(p_queue, 0) & 9223372036854775807) % ripresa.wake_shards())::text
    || ','
$$;

-- True until this transaction has queued the decision of the queue's shard. The wake triggers'
-- WHEN clauses call it first, and PostgreSQL inlines it there, so a decided shard's later rows
-- cost no function call.
create function ripresa.wake_undecided(p_queue text) returns boolean
language sql stable parallel safe
as $$ select strpos(coalesce(current_setting('ripresa.wake_marks', true), ''), ripresa.wake_mark(p_queue)) = 0 $$;

-- Whether notifications of a kind ('wake' or 'results') go out for a queue now; for the
-- installation alone when p_queue is NULL.
create function ripresa.notify_enabled(p_queue text, p_kind text) returns boolean
language plpgsql stable
as $$
declare
  v_on boolean;
begin
  select coalesce(bool_and(case when p_kind = 'wake' then s.wake else s.results end), true)
  into v_on
  from ripresa.notify_settings as s
  where s.scope = any (array['*', p_queue]);
  return v_on;
end $$;

-- Queues the decision of the queue's shard: the wake triggers' WHEN clauses call it after
-- wake_undecided, so for the shard's first ready row in the transaction. While the queue's
-- wake-ups are on (its switch and the installation's), it marks the shard and returns true, and
-- the deferred trigger is queued for this row. While they're off, it marks nothing and returns
-- false: no decision, no key, and the shard's later ready rows ask again.
create function ripresa.wake_queue(p_queue text) returns boolean
language plpgsql
as $$
begin
  if not ripresa.notify_enabled(p_queue, 'wake') then
    return false;
  end if;
  perform set_config('ripresa.wake_marks',
                     coalesce(current_setting('ripresa.wake_marks', true), '') || ripresa.wake_mark(p_queue), true);
  return true;
end $$;

-- The producer's decision for the queue's shard (docs/design/wake-arming.md, section 3), taken by
-- the deferred wake triggers just before commit, once per marked shard: the shard's arm key, tried
-- shared. The try fails only while a worker holds the arm, asleep or about to sleep: notify. It
-- succeeds otherwise, and the transaction keeps the key until it ends, so no worker can arm before
-- this transaction's rows are visible (or gone, on a rollback), and one that arms afterwards finds
-- them when it claims again. The key is taken whatever the notification queue's usage: above
-- notify_queue_limit() only the notify is skipped. A lock call that raises (out of shared lock
-- memory) is caught, and the producer notifies: it can't tell whether a worker is armed.
create function ripresa.wake_decide(p_queue text) returns void
language plpgsql
as $$
declare
  v_quiet boolean;
begin
  begin
    v_quiet := pg_try_advisory_xact_lock_shared(ripresa.lock_space(), ripresa.wake_arm_key(ripresa.wake_shard(p_queue)));
  exception when others then
    v_quiet := false;
  end;
  if not v_quiet and pg_notification_queue_usage() < ripresa.notify_queue_limit() then
    perform pg_notify(ripresa.wake_channel(p_queue), '');
  end if;
end $$;

-- The deferred wake trigger of a task that became ready: inserted ready, promoted, released,
-- retried at once, resumed, woken from a wait, or given a slot. The WHEN clauses pick the rows, so
-- other updates, and the later ready rows of a marked shard, never queue it.
create function ripresa.notify_ready() returns trigger
language plpgsql
as $$
begin
  perform ripresa.wake_decide(new.queue);
  return null;
end $$;

-- Result notifications are opt-in per task (the coordinator's decision 4): NOTIFY serializes
-- every notifying commit in the cluster, and most results have no one waiting. A task's flag is
-- set by the enqueue option notify_result or later by watch_result (610_notify_api.sql), under the
-- task's row lock, the lock every transition to a final state takes. It lives on the row, so it
-- survives resume (and anything else that keeps the row), and retention deletes it with the task;
-- there's no index on it. The finished trigger's WHEN clause reads it from the row the finishing
-- update already has, so a completion nobody watches costs nothing more.
alter table ripresa.tasks add column notify_result boolean not null default false;

-- Tells a client waiting for this task's result that it finished.
create function ripresa.notify_finished() returns trigger
language plpgsql
as $$
begin
  if ripresa.notify_enabled(new.queue, 'results')
     and pg_notification_queue_usage() < ripresa.notify_queue_limit() then
    perform pg_notify(ripresa.result_channel(new.id), '');
  end if;
  return null;
end $$;

-- A queue's ready tasks become claimable again when it's unpaused: the same decision.
create function ripresa.notify_unpaused() returns trigger
language plpgsql
as $$
begin
  perform ripresa.wake_decide(new.name);
  return null;
end $$;

-- The wake triggers are constraint triggers, deferred, so the decision runs just before commit
-- and the shared key is held only through the commit itself; an application's SET CONSTRAINTS ...
-- IMMEDIATE makes it earlier, which holds the key longer and is as safe. Their WHEN clauses run as
-- each row is written, not at commit: wake_undecided first (inlined), then wake_queue, which
-- marks the shard. Every transition into ready fires one: an insert, or an update of state from
-- another state (no update may move a ready row to another queue, task or handler version:
-- docs/design/wake-arming.md, section 3).
create constraint trigger tasks_notify_ready_insert
  after insert on ripresa.tasks
  deferrable initially deferred
  for each row when (new.state = 'ready' and ripresa.wake_undecided(new.queue) and ripresa.wake_queue(new.queue))
  execute function ripresa.notify_ready();

create constraint trigger tasks_notify_ready
  after update of state on ripresa.tasks
  deferrable initially deferred
  for each row when (new.state = 'ready' and old.state <> 'ready'
                     and ripresa.wake_undecided(new.queue) and ripresa.wake_queue(new.queue))
  execute function ripresa.notify_ready();

create trigger tasks_notify_finished
  after update of state on ripresa.tasks
  for each row when (new.notify_result
                     and new.state in ('succeeded', 'failed', 'cancelled')
                     and old.state not in ('succeeded', 'failed', 'cancelled'))
  execute function ripresa.notify_finished();

create constraint trigger queues_notify_unpaused
  after update of paused on ripresa.queues
  deferrable initially deferred
  for each row when (old.paused and not new.paused
                     and ripresa.wake_undecided(new.name) and ripresa.wake_queue(new.name))
  execute function ripresa.notify_unpaused();
