-- Durable waits (E06): the one wait primitive under receive and the child waits, the mailboxes,
-- and the lock protocol between registering, feeding, resolving and cancelling a wait (contract
-- section 9).
--
-- The lock protocol. Every transaction that can affect a wait (register it; feed it with a
-- message or a finished child; resolve it by timeout; end it by cancel, deadline or quarantine)
-- first locks the waiting task's row FOR NO KEY UPDATE, explicitly, and writes that row, whatever
-- it then finds, before it reads the state the wait depends on:
-- - registration (receive, wait_tasks) locks it through ripresa.lock_lease, then looks at the
--   mailbox or the children, and either resolves at once or registers the wait and sets the task
--   waiting;
-- - send locks the target's row and bumps its mailbox_seq, then resolves a matching wait or queues
--   the message;
-- - a child reaching a final state locks its parent's row and bumps its wait_version (the trigger
--   below), then resolves the parent's wait when it's satisfied;
-- - the timeout job and cancel lock the task's row and change its state as they resolve or drop
--   its wait.
-- So these operations run one after another on any one task. In READ COMMITTED a function that
-- waited for the lock reads with its next statement's new snapshot, which holds what the other
-- transaction committed: the message, the wait, the finished child. In REPEATABLE READ or
-- SERIALIZABLE the later transaction fails with 40001 instead of acting on an old snapshot, because
-- the earlier one wrote the very row it locks: a lock alone wouldn't do, as a row that was only
-- locked can be locked again from an older snapshot without an error. Either way no wake-up is
-- lost and no wait resolves twice. Nothing relies on the lock a foreign key check takes
-- implicitly. The engine can't choose the isolation level (the session's default applies), so all
-- three must be correct; the SDKs retry 40001.
--
-- A wait row exists exactly while its task is waiting: registration inserts it as the task enters
-- waiting, and every way out deletes it in the transaction that moves the task.

-- Per-task message counter: the position of the next message, so a task's messages keep the
-- order in which their sends committed. It also makes every send write the task row (see above).
alter table ripresa.tasks add column mailbox_seq bigint not null default 0;
-- Bumped on a parent by each of its children's final transitions: the write of the lock protocol
-- (see above), whether or not the parent waits. Not indexed, so the update stays HOT.
alter table ripresa.tasks add column wait_version bigint not null default 0;
-- Set by spawn on the parent: once the parent is final, the cascade job cancels its open children,
-- then clears the flag.
alter table ripresa.tasks add column cascade_pending boolean not null default false;

-- Open children per parent, for the cascade and continue_as_new. Top-level tasks never enter it.
create index tasks_open_children on ripresa.tasks (parent_id)
  where parent_id is not null and state not in ('succeeded', 'failed', 'cancelled');
-- Final parents whose open children the cascade still has to cancel.
create index tasks_cascade on ripresa.tasks (finished_at, id)
  where cascade_pending and state in ('succeeded', 'failed', 'cancelled');

-- The wait of a waiting task: at most one per task. Its outcome becomes the checkpoint for seq.
create table ripresa.waits (
  task_id uuid primary key references ripresa.tasks (id) on delete cascade,
  seq int not null check (seq >= 0),
  -- The checkpoint kind: receive (a message on topic) or wait (children).
  kind text not null check (kind in ('receive', 'wait')),
  name text not null,
  -- The attempt that registered the wait; its outcome is checkpointed under this epoch.
  epoch bigint not null,
  topic text,
  -- Child waits: the children in spawn order, all of them or the first to finish.
  children uuid[],
  mode text check (mode in ('all', 'first')),
  -- A child wait's timeout cancels the children that haven't finished, unless this is false.
  cancel_on_timeout boolean not null default true,
  -- NULL: no timeout.
  deadline_at timestamptz,
  created_at timestamptz not null,
  constraint waits_receive_has_topic check ((kind = 'receive') = (topic is not null)),
  constraint waits_children check ((kind = 'wait') = (children is not null and mode is not null))
);
-- The timeout job's index: due waits by deadline.
create index waits_deadline on ripresa.waits (deadline_at, task_id) where deadline_at is not null;

-- Mailboxes: messages not yet received, per task and topic in send order. receive deletes the
-- message it takes, whose payload lives on as the receive's checkpoint.
create table ripresa.messages (
  task_id uuid not null references ripresa.tasks (id) on delete cascade,
  topic text not null,
  position bigint not null,
  payload jsonb not null,
  sent_at timestamptz not null,
  -- The sending task, for a send from inside a workflow.
  sender_id uuid,
  primary key (task_id, topic, position)
);

-- Tasks to cancel because their owner left them behind: a child wait that timed out, or a run that
-- continued as new. The cascade job drains it. No foreign key: the task may be gone already.
create table ripresa.cancel_queue (
  task_id uuid primary key,
  reason text not null,
  owner_id uuid,
  queued_at timestamptz not null
);

-- A child's outcome as a child wait reports it.
create function ripresa.child_result(p_task ripresa.tasks) returns jsonb
language sql immutable
as $$
  select jsonb_build_object('task_id', p_task.id, 'state', p_task.state,
    'result', p_task.result, 'error', p_task.error)
$$;

-- The value a child wait resolves with, or NULL while it isn't satisfied. all: every child final,
-- the results in the given (spawn) order. first: the earliest child to finish, with its index.
-- A child retention already deleted counts as finished, with a null state.
create function ripresa.children_value(p_children uuid[], p_mode text) returns jsonb
language plpgsql
as $$
declare
  v_value jsonb;
begin
  if p_mode = 'all' then
    if exists (select 1 from ripresa.tasks as t
               where t.id = any (p_children) and t.state not in ('succeeded', 'failed', 'cancelled')) then
      return null;
    end if;
    select jsonb_agg(case when t.id is null
                          then jsonb_build_object('task_id', c.id, 'state', null, 'result', null, 'error', null)
                          else ripresa.child_result(t) end
                     order by c.ord)
    into v_value
    from unnest(p_children) with ordinality as c(id, ord)
    left join ripresa.tasks as t on t.id = c.id;
    return v_value;
  end if;
  select ripresa.child_result(t) || jsonb_build_object('index', c.ord - 1) into v_value
  from unnest(p_children) with ordinality as c(id, ord)
  join ripresa.tasks as t on t.id = c.id
  where t.state in ('succeeded', 'failed', 'cancelled')
  order by t.finished_at, c.ord
  limit 1;
  return v_value;
end $$;

-- Resolves a wait: deletes it, writes its outcome as the checkpoint for its seq and wakes the
-- task (waiting to ready), in the caller's transaction. The caller holds the task row lock and has
-- checked that the task is waiting on p_wait. Queues the unfinished children of a child wait that
-- timed out, unless the caller asked to keep them.
create function ripresa.resolve_wait(p_wait ripresa.waits, p_outcome jsonb, p_now timestamptz)
returns void
language plpgsql
as $$
begin
  delete from ripresa.waits as w where w.task_id = p_wait.task_id;
  insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
  values (p_wait.task_id, p_wait.seq, p_wait.kind, p_wait.name, p_outcome, p_wait.epoch, p_now);
  update ripresa.tasks as t set state = 'ready', run_at = p_now where t.id = p_wait.task_id;
  if p_wait.kind = 'wait' and p_wait.cancel_on_timeout and p_outcome ->> 'outcome' = 'timeout' then
    perform ripresa.abandon_children(p_wait.task_id, p_wait.children, p_now);
  end if;
end $$;

-- Queues the unfinished tasks among p_children for the cascade job to cancel.
create function ripresa.abandon_children(p_owner_id uuid, p_children uuid[], p_now timestamptz)
returns void
language sql
as $$
  insert into ripresa.cancel_queue (task_id, reason, owner_id, queued_at)
  select t.id, 'abandoned', p_owner_id, p_now
  from ripresa.tasks as t
  where t.id = any (p_children) and t.state not in ('succeeded', 'failed', 'cancelled')
  on conflict (task_id) do nothing
$$;

-- A child reached a final state: resolve its parent's wait if it waits on this child and is now
-- satisfied. First locks and writes the parent's row (the lock protocol), always, whatever the
-- parent's state: an unlocked look could miss a wait that commits a moment later, and a lock
-- without a write would let a concurrent transaction whose snapshot predates this one's commit
-- (REPEATABLE READ, SERIALIZABLE) lock the parent next without an error and act on that snapshot:
-- a registration that doesn't see this child final and suspends for good, or a sibling's final
-- transition that doesn't see this one and leaves a satisfied wait-for-all waiting. With the
-- write, either gets 40001 and is retried. Locks go child, then parent, everywhere.
create function ripresa.child_finished(p_parent_id uuid, p_child_id uuid, p_now timestamptz)
returns void
language plpgsql
as $$
declare
  v_state text;
  v_wait ripresa.waits;
  v_value jsonb;
begin
  update ripresa.tasks as t set wait_version = t.wait_version + 1
  where t.id = p_parent_id
  returning t.state into v_state;
  if v_state is distinct from 'waiting' then
    return;
  end if;
  -- New statements under the lock: the wait and the siblings as committed before it was granted.
  select * into v_wait from ripresa.waits as w where w.task_id = p_parent_id;
  if not found or v_wait.kind <> 'wait' or not (p_child_id = any (v_wait.children)) then
    return;
  end if;
  v_value := ripresa.children_value(v_wait.children, v_wait.mode);
  if v_value is not null then
    perform ripresa.resolve_wait(v_wait, jsonb_build_object('outcome', 'value', 'value', v_value), p_now);
  end if;
end $$;

-- Fires when a task leaves waiting, or a child becomes final, whoever made the change: the
-- lease-owned functions, cancel, tick's jobs or the cascade. Not recursive: waking a parent makes
-- it ready, never final, and a woken task has no wait row left to drop.
-- - A task that leaves waiting by any way other than resolve_wait (which deletes the wait first)
--   loses its wait: cancel writes {"outcome": "cancelled"} as its checkpoint; a deadline or a
--   quarantine leaves no checkpoint, so a resumed task waits again.
-- - A final child wakes its parent when the parent's wait is satisfied.
create function ripresa.tasks_wait_trigger() returns trigger
language plpgsql
as $$
declare
  v_wait ripresa.waits;
begin
  if old.state = 'waiting' then
    delete from ripresa.waits as w where w.task_id = new.id returning * into v_wait;
    if found and new.state = 'cancelled' then
      insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
      values (v_wait.task_id, v_wait.seq, v_wait.kind, v_wait.name, '{"outcome": "cancelled"}',
              v_wait.epoch, ripresa.now())
      on conflict (task_id, seq) do nothing;
    end if;
  end if;
  if new.parent_id is not null and new.state in ('succeeded', 'failed', 'cancelled') then
    perform ripresa.child_finished(new.parent_id, new.id, ripresa.now());
  end if;
  return null;
end $$;

create trigger tasks_wait after update of state on ripresa.tasks
for each row
when (old.state is distinct from new.state
      and (old.state = 'waiting'
           or (new.parent_id is not null and new.state in ('succeeded', 'failed', 'cancelled'))))
execute function ripresa.tasks_wait_trigger();

-- A final task whose open children the cascade hasn't cancelled yet is kept: retention (or any
-- delete) skips it until the cascade clears cascade_pending, so its children are never orphaned.
create function ripresa.tasks_keep_until_cascaded() returns trigger
language plpgsql
as $$
begin
  return null;
end $$;

create trigger tasks_keep_until_cascaded before delete on ripresa.tasks
for each row
when (old.cascade_pending)
execute function ripresa.tasks_keep_until_cascaded();

-- The wait outcomes, as checkpoints store them.
create function ripresa.outcome_value(p_value jsonb) returns jsonb
language sql immutable parallel safe
as $$ select jsonb_build_object('outcome', 'value', 'value', p_value) $$;

-- The checkpoint already stored for p_seq, if any: status exists when it holds p_kind and p_name,
-- conflict otherwise, NULL when the seq is free.
create function ripresa.replayed(p_task_id uuid, p_seq int, p_kind text, p_name text,
  out o_status text, out o_value jsonb)
language plpgsql
as $$
declare
  v_stored ripresa.checkpoints;
begin
  select * into v_stored from ripresa.checkpoints as c where c.task_id = p_task_id and c.seq = p_seq;
  if found then
    o_status := case when v_stored.kind = p_kind and v_stored.name = p_name then 'exists' else 'conflict' end;
    o_value := v_stored.value;
  end if;
end $$;

-- An optional timeout in milliseconds: NULL means none.
create function ripresa.check_timeout(p_field text, p_timeout_ms bigint) returns void
language plpgsql stable parallel safe
as $$
begin
  if p_timeout_ms is not null then
    perform ripresa.check_int(p_field, p_timeout_ms, 0, ripresa.max_duration_ms());
  end if;
end $$;

-- Stores a new checkpoint for a running task whose lease the caller holds, as put_checkpoint does,
-- counting as durable progress for the progress deadline.
create function ripresa.store_checkpoint(
  p_task ripresa.tasks, p_seq int, p_kind text, p_name text, p_value jsonb, p_now timestamptz)
returns void
language plpgsql
as $$
begin
  insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
  values (p_task.id, p_seq, p_kind, p_name, p_value, p_task.epoch, p_now);
  if p_task.progress_ms is not null then
    update ripresa.tasks as t set progress_at = p_now where t.id = p_task.id;
  end if;
end $$;

-- Suspends a running task whose lease the caller holds on a new wait (T10): registers the wait,
-- ends the attempt as waiting and gives up the lease, in the caller's transaction. A wait row left
-- over from an earlier run can't survive this, but if one did, the new wait replaces it.
create function ripresa.suspend(
  p_task ripresa.tasks, p_seq int, p_kind text, p_name text, p_topic text, p_children uuid[],
  p_mode text, p_cancel_on_timeout boolean, p_deadline timestamptz, p_now timestamptz)
returns void
language plpgsql
as $$
begin
  insert into ripresa.waits as w (task_id, seq, kind, name, epoch, topic, children, mode,
    cancel_on_timeout, deadline_at, created_at)
  values (p_task.id, p_seq, p_kind, p_name, p_task.epoch, p_topic, p_children, p_mode,
    p_cancel_on_timeout, p_deadline, p_now)
  on conflict (task_id) do update set
    seq = excluded.seq, kind = excluded.kind, name = excluded.name, epoch = excluded.epoch,
    topic = excluded.topic, children = excluded.children, mode = excluded.mode,
    cancel_on_timeout = excluded.cancel_on_timeout, deadline_at = excluded.deadline_at,
    created_at = excluded.created_at;
  perform ripresa.end_attempt(p_task.id, p_task.epoch, 'waiting', null, p_now);
  perform ripresa.leave_running(p_task.id, 'waiting', null, p_now);
end $$;

-- A wait function called while cancellation is requested: the wait resolves as cancelled, its
-- checkpoint written, and the task is cancelled instead of suspending, as sleep does.
create function ripresa.cancel_at_wait(
  p_task ripresa.tasks, p_seq int, p_kind text, p_name text, p_now timestamptz)
returns void
language plpgsql
as $$
begin
  insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
  values (p_task.id, p_seq, p_kind, p_name, '{"outcome": "cancelled"}', p_task.epoch, p_now);
  perform ripresa.end_attempt(p_task.id, p_task.epoch, 'cancelled', null, p_now);
  perform ripresa.leave_running(p_task.id, 'cancelled', null, p_now);
end $$;
