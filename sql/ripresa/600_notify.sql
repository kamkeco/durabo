-- Push wake-ups (E07): notifications without payloads, sent at commit when work becomes
-- claimable and when a task finishes. Contract: docs/design/core-contract.md, "Notifications".
--
-- A notification is only a hint. A worker that misses one still finds the work through claim and
-- tick's next_due_at (the safety poll), so nothing here may make the transaction that triggers it
-- fail, and nothing here is needed for correctness.
--
-- Channels (lowercase, so LISTEN needs no quoting; the payload is always empty):
--   ripresa_wake_<shard>       work became claimable on a queue of this shard (0 to 63)
--   ripresa_result_<32 hex>    this task finished: succeeded, failed or cancelled; only for a
--                              task whose result someone watches (notify_result, below)
--   ripresa_ping_<suffix>      listener health checks, sent only by ping_listener
--
-- Triggers on ripresa.tasks send them, so every function that makes one of these transitions,
-- including those added later (E06 waits, E09 slots), notifies without calling anything.
-- PostgreSQL drops a notification that duplicates one already pending in the same transaction
-- (same channel and payload, across subtransactions), so a transaction sends at most one per
-- channel: one wake-up per shard however many tasks it readies. e2e/tests/notify measures it.
--
-- The first ready task of a shard whose wake-up is actually sent marks the shard notified (a
-- transaction-local setting), and the wake triggers' WHEN clauses skip the shard's later rows:
-- enqueue_many's inserts, a BEFORE trigger, enter the function once per shard. A wake-up that's
-- suppressed (a switch off, or the queue-usage limit) marks nothing, so the transaction's later
-- ready rows decide again with what they see then: a switch turned on, or a queue that drained,
-- in the middle of a transaction still gets its wake-up out. The update trigger runs AFTER, so
-- that updates that ready nothing (claims, completions) cost nothing but its WHEN clause; the
-- rows of one multi-row statement are queued before the first one runs, and return at once.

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

-- The wake channel of a queue: its shard is a 64-bit hash of the name (the hash PostgreSQL's hash
-- partitioning keeps stable across versions) modulo the shard count.
create function ripresa.wake_channel(p_queue text) returns text
language sql immutable parallel safe
as $$
  select 'ripresa_wake_'
    || ((hashtextextended(p_queue, 0) & 9223372036854775807) % ripresa.wake_shards())::text
$$;

create function ripresa.result_channel(p_task_id uuid) returns text
language sql immutable parallel safe
as $$ select 'ripresa_result_' || replace(p_task_id::text, '-', '') $$;

-- The shards whose wake-up this transaction has sent are marked in one transaction-local setting,
-- ripresa.wake_marks: ',3,,17,' once shards 3 and 17 are notified. It's reset at every commit or
-- abort and rolled back with a subtransaction, like the notifications themselves. Its name is a
-- literal, as scripts/check-sql.mjs requires of every setting a function reads or changes. A
-- queue's mark is its shard between commas, so no mark is found inside another.
create function ripresa.wake_mark(p_queue text) returns text
language sql immutable parallel safe
as $$
  select ','
    || ((hashtextextended(p_queue, 0) & 9223372036854775807) % ripresa.wake_shards())::text
    || ','
$$;

-- True until this transaction has sent the wake-up of the queue's shard. The wake triggers' WHEN
-- clauses call it, and PostgreSQL inlines it there, so a notified shard costs no function call.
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

-- Wakes the queue's shard: the task becomes ready (inserted ready, promoted, released, retried at
-- once, resumed, or woken from a wait). The triggers' WHEN clauses pick the rows, so other
-- updates, and other ready rows of a notified shard, never enter this function. The shard is
-- marked only once pg_notify has queued its wake-up: while a switch is off or the queue is above
-- its limit, every ready row of the shard checks again, since the switch may be turned on, or the
-- queue drain, before the transaction's next ready row (another queue of the shard may also have
-- its own switch on).
create function ripresa.notify_ready() returns trigger
language plpgsql
as $$
begin
  if not ripresa.wake_undecided(new.queue) then
    return new;
  end if;
  if ripresa.notify_enabled(new.queue, 'wake')
     and pg_notification_queue_usage() < ripresa.notify_queue_limit() then
    perform pg_notify(ripresa.wake_channel(new.queue), '');
    perform set_config('ripresa.wake_marks',
                       coalesce(current_setting('ripresa.wake_marks', true), '') || ripresa.wake_mark(new.queue), true);
  end if;
  return new;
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

-- A queue's ready tasks become claimable again when it's unpaused.
create function ripresa.notify_unpaused() returns trigger
language plpgsql
as $$
begin
  if ripresa.notify_enabled(new.name, 'wake')
     and pg_notification_queue_usage() < ripresa.notify_queue_limit() then
    perform pg_notify(ripresa.wake_channel(new.name), '');
  end if;
  return null;
end $$;

create trigger tasks_notify_ready_insert
  before insert on ripresa.tasks
  for each row when (new.state = 'ready' and ripresa.wake_undecided(new.queue))
  execute function ripresa.notify_ready();

create trigger tasks_notify_ready
  after update of state on ripresa.tasks
  for each row when (new.state = 'ready' and old.state <> 'ready' and ripresa.wake_undecided(new.queue))
  execute function ripresa.notify_ready();

create trigger tasks_notify_finished
  after update of state on ripresa.tasks
  for each row when (new.notify_result
                     and new.state in ('succeeded', 'failed', 'cancelled')
                     and old.state not in ('succeeded', 'failed', 'cancelled'))
  execute function ripresa.notify_finished();

create trigger queues_notify_unpaused
  after update of paused on ripresa.queues
  for each row when (old.paused and not new.paused)
  execute function ripresa.notify_unpaused();
