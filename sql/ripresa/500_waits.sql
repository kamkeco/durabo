-- Durable waits (E06): the one wait primitive under receive and the child waits, the mailboxes,
-- and the lock protocol between registering, feeding, resolving and cancelling a wait (contract
-- section "Waits, mailboxes and child workflows (E06)").
--
-- The lock protocol. Every transaction that can affect a wait (register it; feed it with a
-- message or a finished child; resolve it by timeout; end it by cancel, deadline or quarantine)
-- first locks the waiting task's row FOR NO KEY UPDATE, explicitly, and writes that row, whatever
-- it then finds, before it reads the state the wait depends on (a registration that resolves at
-- once writes only the mailbox or the checkpoint: a send committing after it from an older
-- snapshot queues its message, as a send that finds no wait does):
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
-- Who wrote a checkpoint: the lease holder, or a resolver that ended a wait after the attempt that
-- registered it had ended (a send, a child's final transition, tick, cancel). A resolver's row
-- carries the registering attempt's epoch. IF NOT EXISTS: the engine may add it too.
alter table ripresa.checkpoints add column if not exists written_by text not null default 'holder'
  check (written_by in ('holder', 'resolver'));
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
-- Like every table that names a task, it has no foreign key (E17, P1: 070_history.sql): retention
-- deletes what names a task before the task (430_tick_retention.sql), and every writer locks the
-- task's row first.
create table ripresa.waits (
  task_id uuid primary key,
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
  constraint waits_children check ((kind = 'wait') = (children is not null and mode is not null)),
  -- What bounds the rows a child wait's resolution records in one transaction (contract section
  -- "Waits, mailboxes and child workflows (E06)").
  constraint waits_children_bound check (cardinality(children) between 1 and 1000)
);
-- The timeout job's index: due waits by deadline.
create index waits_deadline on ripresa.waits (deadline_at, task_id) where deadline_at is not null;

-- Mailboxes: messages not yet received, per task and topic in send order. receive deletes the
-- message it takes, whose payload lives on as the receive's checkpoint. Those a finished task
-- leaves unreceived, up to max_task_messages, retention deletes in bounded chunks before the task.
create table ripresa.messages (
  task_id uuid not null,
  topic text not null,
  position bigint not null,
  payload jsonb not null,
  sent_at timestamptz not null,
  -- The sending task, for a send from inside a workflow.
  sender_id uuid,
  -- The row's stored size as the value profile measures it (E17: the move's bounds).
  stored_size int not null generated always as (octet_length(payload::text)) stored,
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
-- The cascade's oldest queued work, without scanning the queue.
create index cancel_queue_queued on ripresa.cancel_queue (queued_at);

-- The children a child wait abandoned when it timed out, still to be queued in cancel_queue: one
-- row per timeout, however many children, which the cascade job queues a bounded chunk at a time.
-- next_idx is how many of them it has handled, a persistent cursor, so a timeout's cost doesn't
-- grow with its number of children and each batch of the cascade stays bounded. No foreign key:
-- the owner may be gone already.
create table ripresa.abandoned (
  id uuid primary key,
  owner_id uuid not null,
  children uuid[] not null check (cardinality(children) between 1 and 1000),
  next_idx int not null default 0 check (next_idx >= 0),
  queued_at timestamptz not null
);
create index abandoned_queued on ripresa.abandoned (queued_at, id);
-- The rows of given owners: the cascade's deferred owners, due again (530_wait_jobs.sql).
create index abandoned_owner on ripresa.abandoned (owner_id);

-- What a child wait recorded when it resolved: one row per child for mode all, in the caller's
-- order, or the winner for mode first, each with the child's final state, result, error and
-- finished_at as of resolution. The wait's checkpoint holds the outcome and the count, and SDKs
-- page the rows with ripresa_v1.wait_results, so no single value grows with the number of
-- children. Rows never change: resuming a child later doesn't change what its parent recorded.
-- Deleted before the task, in retention's bounded chunks, or with its checkpoints by
-- continue_as_new.
create table ripresa.wait_results (
  task_id uuid not null,
  seq int not null,
  -- The child's position in the list the caller passed, from 0.
  idx int not null,
  child_id uuid not null,
  state text not null check (state in ('succeeded', 'failed', 'cancelled')),
  result jsonb,
  error jsonb,
  -- When the child finished, so a later first-wait over a child retention deleted still compares
  -- completion times truthfully.
  finished_at timestamptz,
  -- The recording order: a later record has a higher number. A parent's records are written under
  -- its row lock and the sequence isn't cached, so for one parent this is the order its waits
  -- resolved in, whichever session wrote them.
  recorded bigint generated always as identity,
  -- The row's stored size as the value profile measures it (E17: the move's bounds).
  stored_size int not null generated always as (
    coalesce(octet_length(result::text), 0) + coalesce(octet_length(error::text), 0)) stored,
  primary key (task_id, seq, idx)
);
-- History members (E17, 070_history.sql): messages by topic and position, wait results by seq and
-- idx, which job 72 and the move take in that order. For a task's rows that is also their recording
-- order: a task has one open wait at a time, so its waits resolve in seq order, a resolution
-- records its children in idx order (child_states' order), and continue_as_new deletes the old
-- run's. Their primary key's order: the live table's own key, and the twin's one index, (task_id,
-- seq, idx), which the reads by seq (wait_results, export_page) walk in order, without a sort.
select ripresa.history_add_member('ripresa.messages', 'finished_messages', '{topic,position}', 'stored_size', 'rows', 30);
select ripresa.history_add_member('ripresa.wait_results', 'finished_wait_results', '{seq,idx}', 'stored_size', 'rows', 40);
-- Whether a parent recorded a child: retention's pin, and a later wait on a deleted child, which
-- takes the most recent record.
create index wait_results_child on ripresa.wait_results (child_id, task_id, recorded);

-- Checks that an insert ... ON CONFLICT DO NOTHING (store_checkpoint, resolve_children) wrote every
-- row: one it skipped conflicted with a row its snapshot sees, which the lock protocol rules out
-- (the caller looked first, holding the row every writer of that key holds), so it's an internal
-- error, never a silent skip.
create function ripresa.assert_written(p_table text, p_written int, p_expected int) returns void
language plpgsql
as $$
begin
  if p_written is distinct from p_expected then
    raise exception 'ripresa: internal error: % of % rows written to %: a key was taken', p_written, p_expected, p_table;
  end if;
end $$;

-- The children of a child wait as they stand, in the caller's order: from the live task, or for a
-- child retention deleted after its parent recorded it, from the parent's most recent record of
-- it (a child resumed and finished again can have several), finished_at included. state is NULL
-- for a child that is neither: missing.
--
-- The parent's record of a child, read only for a child found in neither place: PL/pgSQL, so the
-- planner can't inline it into child_states and the read of ripresa.wait_results, with its two
-- indexes, is planned (and locked) only when a child is missing, keeping the children's path at
-- round 4's 22 + 3P relations (E17, B "Partitions and reads").
create function ripresa.child_recorded(p_task_id uuid, p_child_id uuid)
returns table (state text, result jsonb, error jsonb, finished_at timestamptz)
language plpgsql stable
as $$
begin
  return query
    select r.state, r.result, r.error, r.finished_at from ripresa.wait_results as r
    where r.child_id = p_child_id and r.task_id = p_task_id
    order by r.recorded desc
    limit 1;
end $$;

create function ripresa.child_states(p_task_id uuid, p_children uuid[])
returns table (idx int, child_id uuid, state text, result jsonb, error jsonb, finished_at timestamptz)
language sql stable
as $$
  select (c.ord - 1)::int, c.id,
         coalesce(t.state, r.state),
         case when t.id is not null then t.result else r.result end,
         case when t.id is not null then t.error else r.error end,
         case when t.id is not null then t.finished_at else r.finished_at end
  from unnest(p_children) with ordinality as c(id, ord)
  -- A probe by id for each child, whatever the planner thinks of a join with the array: a lateral
  -- subquery it can't flatten into a join (offset 0), as 530_wait_jobs.sql's rule g says.
  -- Over both places (E17, P1, Read): the live table first, then the finished table and the overflow
  -- table, the first hit; a final child has moved there, one finishing in this transaction not yet.
  left join lateral (
    select x.* from (
      select t.id, t.state, t.result, t.error, t.finished_at from ripresa.tasks as t where t.id = c.id
      union all
      select t.id, t.state, t.result, t.error, t.finished_at from ripresa.finished as t where t.id = c.id
      union all
      select t.id, t.state, t.result, t.error, t.finished_at from ripresa.finished_overflow as t where t.id = c.id
    ) as x limit 1) as t on true
  -- Only for a child in neither place: a one-time filter on the outer row gates the call (offset 0
  -- keeps the subquery from being pulled up into the join, where the filter would follow the call).
  left join lateral (
    select r.state, r.result, r.error, r.finished_at from ripresa.child_recorded(p_task_id, c.id) as r
    where t.id is null offset 0) as r on true
  order by c.ord
$$;

-- Resolves child wait p_seq of task p_task_id if it's satisfied: records its rows in wait_results
-- (ON CONFLICT DO NOTHING only so that a row another transaction committed after a REPEATABLE READ
-- or SERIALIZABLE caller's snapshot raises 40001, as store_checkpoint's does; every row is
-- written, or it raises) and returns the outcome to checkpoint: {"outcome": "value", "value": {"mode": "all", "count"}},
-- or {"mode": "first", "count": 1, "index"} with the winner's position. NULL while it isn't
-- satisfied. {"missing": <child id>} for a child that is gone without a record: an error, never a
-- null result. all: every child final. first: the earliest child to finish.
create function ripresa.resolve_children(p_task_id uuid, p_seq int, p_children uuid[], p_mode text)
returns jsonb
language plpgsql
as $$
declare
  v_missing uuid;
  v_winner int;
  v_n int;
begin
  select s.child_id into v_missing from ripresa.child_states(p_task_id, p_children) as s
  where s.state is null
  limit 1;
  if v_missing is not null then
    return jsonb_build_object('missing', v_missing);
  end if;
  if p_mode = 'all' then
    if exists (select 1 from ripresa.child_states(p_task_id, p_children) as s
               where s.state not in ('succeeded', 'failed', 'cancelled')) then
      return null;
    end if;
    insert into ripresa.wait_results (task_id, seq, idx, child_id, state, result, error, finished_at)
    select p_task_id, p_seq, s.idx, s.child_id, s.state, s.result, s.error, s.finished_at
    from ripresa.child_states(p_task_id, p_children) as s
    on conflict (task_id, seq, idx) do nothing;
    get diagnostics v_n = row_count;
    perform ripresa.assert_written('wait_results', v_n, cardinality(p_children));
    return jsonb_build_object('outcome', 'value', 'value',
      jsonb_build_object('mode', 'all', 'count', cardinality(p_children)));
  end if;
  select s.idx into v_winner from ripresa.child_states(p_task_id, p_children) as s
  where s.state in ('succeeded', 'failed', 'cancelled')
  order by s.finished_at, s.idx
  limit 1;
  if v_winner is null then
    return null;
  end if;
  insert into ripresa.wait_results (task_id, seq, idx, child_id, state, result, error, finished_at)
  select p_task_id, p_seq, s.idx, s.child_id, s.state, s.result, s.error, s.finished_at
  from ripresa.child_states(p_task_id, p_children) as s
  where s.idx = v_winner
  on conflict (task_id, seq, idx) do nothing;
  get diagnostics v_n = row_count;
  perform ripresa.assert_written('wait_results', v_n, 1);
  return jsonb_build_object('outcome', 'value', 'value',
    jsonb_build_object('mode', 'first', 'count', 1, 'index', v_winner));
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
  perform ripresa.assert_checkpoint(p_wait.task_id, p_wait.seq, p_wait.kind, p_outcome);
  insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at, written_by)
  values (p_wait.task_id, p_wait.seq, p_wait.kind, p_wait.name, p_outcome, p_wait.epoch, p_now,
          'resolver');
  update ripresa.tasks as t set state = 'ready', run_at = p_now,
    entered_by = ripresa.entered_code('wake'), entered_at = p_now
  where t.id = p_wait.task_id;
  if p_wait.kind = 'wait' and p_wait.cancel_on_timeout and p_outcome ->> 'outcome' = 'timeout' then
    perform ripresa.abandon_children(p_wait.task_id, p_wait.children, p_now);
  end if;
end $$;

-- Hands the unfinished tasks among p_children to the cascade job to cancel: one abandoned row,
-- which the cascade expands into cancel_queue a bounded chunk at a time.
create function ripresa.abandon_children(p_owner_id uuid, p_children uuid[], p_now timestamptz)
returns void
language sql
as $$
  insert into ripresa.abandoned (id, owner_id, children, queued_at)
  values (ripresa.uuidv7(), p_owner_id, p_children, p_now)
$$;

-- A child reached a final state: resolve its parent's wait if it waits on this child and is now
-- satisfied. First locks and writes the parent's row (the lock protocol), always, whatever the
-- parent's state: an unlocked look could miss a wait that commits a moment later, and a lock
-- without a write would let a concurrent transaction whose snapshot predates this one's commit
-- (REPEATABLE READ, SERIALIZABLE) lock the parent next without an error and act on that snapshot:
-- a registration that doesn't see this child final and suspends for good, or a sibling's final
-- transition that doesn't see this one and leaves a satisfied wait-for-all waiting. With the
-- write, either gets 40001 and is retried. The child is locked before its parent here; a
-- transaction that holds the parent and then wants the child (renew's batch, a caller's own
-- transaction) can deadlock with this, and the 40P01 is retried like 40001 (contract section
-- "Waits, mailboxes and child workflows (E06)").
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
  -- The resolution's time: sampled after the parent's row lock (contract section 3).
  p_now := ripresa.fence_now();
  -- New statements under the lock: the wait and the siblings as committed before it was granted.
  select * into v_wait from ripresa.waits as w where w.task_id = p_parent_id;
  if not found or v_wait.kind <> 'wait' or not (p_child_id = any (v_wait.children)) then
    return;
  end if;
  v_value := ripresa.resolve_children(p_parent_id, v_wait.seq, v_wait.children, v_wait.mode);
  if v_value ? 'missing' then
    -- A sibling is gone without a record (only a delete that bypassed the retention guard does
    -- that): the wait can't resolve truthfully, so the parent waits for an operator. Its wait is
    -- dropped; a resumed parent registers it again on replay.
    update ripresa.tasks as t set state = 'quarantined', rate_admitted = false,
      entered_by = ripresa.entered_code('quarantined'), entered_at = p_now, error = jsonb_build_object(
      'type', 'missing_child', 'task_id', v_value ->> 'missing',
      'message', format('child %s of a wait was deleted before the wait recorded it', v_value ->> 'missing'))
    where t.id = p_parent_id;
  elsif v_value is not null then
    perform ripresa.resolve_wait(v_wait, v_value, p_now);
  end if;
end $$;

-- Fires when a task leaves waiting, or a child becomes final, whoever made the change: the
-- lease-owned functions, cancel, tick's jobs or the cascade. Not recursive: waking a parent makes
-- it ready, never final, and a woken task has no wait row left to drop.
-- - A task that leaves waiting by any way other than resolve_wait (which deletes the wait first)
--   loses its wait: cancel writes {"outcome": "cancelled"} as its checkpoint; a deadline or a
--   quarantine leaves no checkpoint, so a resumed task waits again.
-- - A final child wakes its parent when the parent's wait is satisfied.
-- - A final child made open again (resume) writes its parent's row, as a final transition does,
--   child before parent: a parent transaction whose snapshot predates the resume gets 40001 under
--   REPEATABLE READ and SERIALIZABLE instead of acting on the child as still final (a new wait
--   recording an outcome the child no longer has), and spawn's count of open children sees it
--   (520_children.sql). What the parent's resolved waits recorded doesn't change. resume is an
--   administrator's action and isn't refused at the bound on open children: it may take the
--   parent above it (the bound applies to spawn).
create function ripresa.tasks_wait_trigger() returns trigger
language plpgsql
as $$
declare
  v_wait ripresa.waits;
begin
  if old.state = 'waiting' then
    delete from ripresa.waits as w where w.task_id = new.id returning * into v_wait;
    if found and new.state = 'cancelled' then
      insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at, written_by)
      values (v_wait.task_id, v_wait.seq, v_wait.kind, v_wait.name, '{"outcome": "cancelled"}',
              v_wait.epoch, ripresa.fence_now(), 'resolver')
      on conflict (task_id, seq) do nothing;
    end if;
  end if;
  if new.parent_id is not null and new.state in ('succeeded', 'failed', 'cancelled') then
    perform ripresa.child_finished(new.parent_id, new.id, null);
  elsif new.parent_id is not null and old.state in ('succeeded', 'failed', 'cancelled') then
    update ripresa.tasks as t set wait_version = t.wait_version + 1 where t.id = new.parent_id;
  end if;
  return null;
end $$;

create trigger tasks_wait after update of state on ripresa.tasks
for each row
when (old.state is distinct from new.state
      and (old.state = 'waiting'
           or (new.parent_id is not null
               and (new.state in ('succeeded', 'failed', 'cancelled')
                    or old.state in ('succeeded', 'failed', 'cancelled')))))
execute function ripresa.tasks_wait_trigger();

-- Every child of a parent, whatever its state: whether a task still has children (retention), and
-- a parent's children by id, a keyset page of `ripresa tasks list --parent` (CLI slice 6, item 11,
-- by agreement: the id serves every lookup by parent as before).
create index tasks_children on ripresa.tasks (parent_id, id) where parent_id is not null;

-- Retention's rule (contract section "Waits, mailboxes and child workflows (E06)"): whether a
-- finished task must be kept, because
-- - the cascade hasn't passed it yet (cascade_pending), or it still has children: a task's
--   children are deleted before it, so no descendant that isn't final ever loses an ancestor
--   (its parent, its root);
-- - or its parent isn't final and hasn't recorded it in a resolved wait (wait_results): the
--   parent may still wait for it, and a missing child is an error, never a null result.
-- Retention calls it for each candidate, holding the candidate's row lock; the delete guard below
-- calls it again for any delete. The parent's state is read under a FOR SHARE lock taken SKIP
-- LOCKED, held to commit: resume, registration and a child's final transition all write the
-- parent, so none of them can change what this decided before the delete commits, and a parent
-- another transaction holds keeps the task (never a wait). Under REPEATABLE READ or SERIALIZABLE
-- a parent written after the snapshot raises 40001 instead, which tick never catches (the caller
-- reruns it). Nothing else raises: the other reads take no lock. It replaces the hot path's stub
-- (430_tick_retention.sql), same signature, VOLATILE.
-- A task whose deletion began (tasks.deleting, B4-R3) is never kept: it was asked before the
-- first deletion and said no, and its deletion is one-way. Nothing it read then could have needed
-- the history since deleted: a marked task is final and can't be resumed, so it gains no children
-- and no cascade. A parent resumed since reads the child as child_states does: while the marked
-- row stands, its final state, result, error and finished_at, which the deletion never changes
-- (only its own history goes first: checkpoints, attempts, messages and the results it recorded
-- of its own children); once the row is deleted, the parent's own record of it in wait_results,
-- or, if it never recorded one, missing, as it would a child deleted whole. It never reads the
-- child's partial history.
-- Over both places (E17, L2; P2's keep rule): the task, its children and its parent are each in
-- ripresa.tasks or, finished, in ripresa.finished or the overflow table. A finished parent's row
-- is read FOR SHARE SKIP LOCKED there as a live one is here: resume takes it FOR UPDATE first.
create or replace function ripresa.retention_keeps(p_task_id uuid) returns boolean
language plpgsql volatile
as $$
declare
  v_task record;
  v_parent_state text;
begin
  select t.deleting, t.cascade_pending, t.parent_id into v_task from ripresa.tasks as t where t.id = p_task_id;
  if not found then
    select f.deleting, f.cascade_pending, f.parent_id into v_task from ripresa.finished as f where f.id = p_task_id;
    if not found then
      select f.deleting, f.cascade_pending, f.parent_id into v_task from ripresa.finished_overflow as f where f.id = p_task_id;
    end if;
  end if;
  if not found or v_task.deleting then
    return false;
  end if;
  if v_task.cascade_pending
     or exists (select 1 from ripresa.tasks as c where c.parent_id = p_task_id)
     or exists (select 1 from ripresa.finished as c where c.parent_id = p_task_id)
     or exists (select 1 from ripresa.finished_overflow as c where c.parent_id = p_task_id) then
    return true;
  end if;
  if v_task.parent_id is null then
    return false;
  end if;
  select p.state into v_parent_state from ripresa.tasks as p
  where p.id = v_task.parent_id
  for share skip locked;
  if not found and not exists (select 1 from ripresa.tasks as p where p.id = v_task.parent_id) then
    -- Finished: its row there, which a resume takes first.
    select p.state into v_parent_state from ripresa.finished as p
    where p.id = v_task.parent_id
    for share skip locked;
    if not found and not exists (select 1 from ripresa.finished as p where p.id = v_task.parent_id) then
      select p.state into v_parent_state from ripresa.finished_overflow as p
      where p.id = v_task.parent_id
      for share skip locked;
      if not found then
        return exists (select 1 from ripresa.finished_overflow as p where p.id = v_task.parent_id);
      end if;
    elsif not found then
      return true;
    end if;
  elsif not found then
    -- Held by another transaction: keep.
    return true;
  end if;
  return v_parent_state not in ('succeeded', 'failed', 'cancelled')
    and not exists (select 1 from ripresa.wait_results as r
                    where r.child_id = p_task_id and r.task_id = v_task.parent_id);
end $$;

-- The delete guard: any delete of a task retention_keeps says to keep is skipped, whoever
-- issues it, so a caller that doesn't check first can't orphan a live descendant or drop a result
-- a parent still needs. Retention should check first, so kept tasks don't fill its batches. A
-- move's delete (E17, P1) passes: the internal move code names the task it moves and its partition
-- key in the transaction-local marker ripresa.moving ('<id>@<bucket_at in microseconds since the
-- epoch>', or '<id>@overflow' for the overflow table), and the
-- guard confirms it: the move has already copied the task there, which no caller can write, so a
-- caller that sets the marker to a kept task's id changes nothing (an ordinary owner can't store
-- SET ripresa.moving on the public entries on 15 and later: 070_history.sql's
-- history_reset_entries). The partition key names the one partition to probe.
create function ripresa.tasks_retention_guard() returns trigger
language plpgsql
as $$
declare
  v_marker text := coalesce(current_setting('ripresa.moving', true), '');
  v_at text;
begin
  if split_part(v_marker, '@', 1) = old.id::text then
    v_at := split_part(v_marker, '@', 2);
    if v_at = 'overflow' then
      if exists (select 1 from ripresa.finished_overflow as f where f.id = old.id) then
        return old;
      end if;
    elsif v_at ~ '^-?[0-9]{1,18}$' then
      if exists (select 1 from ripresa.finished as f
                 where f.id = old.id
                   and f.bucket_at = timestamptz '1970-01-01 00:00:00+00' + v_at::bigint * interval '1 microsecond') then
        return old;
      end if;
    end if;
  end if;
  if ripresa.retention_keeps(old.id) then
    return null;
  end if;
  return old;
end $$;

create trigger tasks_retention_guard before delete on ripresa.tasks
for each row
when (old.cascade_pending or old.parent_id is not null
      or old.state in ('succeeded', 'failed', 'cancelled'))
execute function ripresa.tasks_retention_guard();

-- The same guard where removals of finished tasks happen (E17, P1: purge, the row-delete cursor):
-- a delete of a finished row retention_keeps says to keep is skipped. Resume's move back passes by
-- the marker, confirmed by the task's row already back in ripresa.tasks, which no caller can write
-- without the engine; a keep-move (P2, step 3; 440_tick_buckets.sql) by the marker naming its
-- destination's bucket_at, confirmed by the task's copy already there, in another partition.
create function ripresa.finished_retention_guard() returns trigger
language plpgsql
as $$
declare
  v_marker text := coalesce(current_setting('ripresa.moving', true), '');
  v_at text;
begin
  if split_part(v_marker, '@', 1) = old.id::text then
    if exists (select 1 from ripresa.tasks as t where t.id = old.id) then
      return old;
    end if;
    v_at := split_part(v_marker, '@', 2);
    if v_at ~ '^-?[0-9]{1,18}$' and exists (
         select 1 from ripresa.finished as f
         where f.id = old.id
           and f.bucket_at = timestamptz '1970-01-01 00:00:00+00' + v_at::bigint * interval '1 microsecond'
           and f.bucket_at <> old.bucket_at) then
      return old;
    end if;
  end if;
  if ripresa.retention_keeps(old.id) then
    return null;
  end if;
  return old;
end $$;

create trigger finished_retention_guard before delete on ripresa.finished
for each row execute function ripresa.finished_retention_guard();
create trigger finished_retention_guard before delete on ripresa.finished_overflow
for each row execute function ripresa.finished_retention_guard();

-- The wait outcomes, as checkpoints store them.
create function ripresa.outcome_value(p_value jsonb) returns jsonb
language sql immutable parallel safe
as $$ select jsonb_build_object('outcome', 'value', 'value', p_value) $$;

-- A message payload, checked at its entry point (send) for what it becomes: delivered to a
-- receive, it's stored wrapped in its outcome, {"outcome": "value", "value": <payload>}, 31 bytes
-- and one nesting level more. So it's accepted only if the wrapped form fits the value profile:
-- at most 1,048,545 bytes as jsonb text and 63 levels deep. Nothing valid at send time fails later.
create function ripresa.check_message(p_field text, p_payload jsonb) returns jsonb
language plpgsql stable
as $$
declare
  v_payload jsonb;
begin
  v_payload := ripresa.check_json(p_field, p_payload,
    1048576 - (octet_length(ripresa.outcome_value('0')::text) - 1));
  perform ripresa.check_json(p_field, ripresa.outcome_value(v_payload));
  return v_payload;
end $$;

-- Per-task bounds (contract section "Waits, mailboxes and child workflows (E06)"), checked at
-- send and spawn: RP003 once p_count, counted up to the bound, has reached p_max, naming the bound
-- (the queue setting) in the error's CONSTRAINT field, where SDKs read it. Per queue:
-- max_task_messages, unconsumed messages per task, and max_task_children, children per task that
-- aren't final; continue_as_new bounds a long-lived workflow.
alter table ripresa.queues
  add column max_task_messages int not null default 10000
    check (max_task_messages between 1 and 1000000),
  add column max_task_children int not null default 10000
    check (max_task_children between 1 and 1000000);

create function ripresa.check_task_bound(p_what text, p_task_id uuid, p_count bigint, p_max int)
returns void
language plpgsql
as $$
begin
  if p_count >= p_max then
    raise exception 'task %: at most % % per task', p_task_id, p_max,
      case p_what when 'messages' then 'unconsumed messages' else 'children that aren''t final' end
      using errcode = 'RP003', constraint = 'max_task_' || p_what,
            hint = 'Raise the queue''s max_task_' || p_what || ', or bound the workflow with continue_as_new.';
  end if;
end $$;

-- The schema of a checkpoint of E06's kinds, checked on the whole stored value: in the value
-- profile (size, depth and numbers of the envelope with what it wraps), with exactly the keys,
-- types and bounds the engine writes:
-- - spawn: {"task_id": <uuid>, "created": <boolean>};
-- - send: {"task_id": <uuid or null>, "delivery": "delivered", "queued", "finished" or "not_found"};
-- - receive, wait: {"outcome": "timeout"}, {"outcome": "cancelled"} or {"outcome": "value",
--   "value": <v>}: a receive's v is the message's payload; a child wait's is {"mode": "all",
--   "count": 1 to 1000} or {"mode": "first", "count": 1, "index": 0 to 999}, JSON integers.
-- Raises 22023 naming p_field when the value doesn't fit; other kinds aren't E06's to check. The
-- rows of a child wait are checked against its value by ripresa.wait_rows_match. No exception
-- block, so a set-based write that checks each row opens no subtransaction.
create function ripresa.check_wait_checkpoint(p_field text, p_kind text, p_value jsonb)
returns void
language plpgsql stable
as $$
declare
  v_uuid constant text := '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$';
  v_keys text[];
  v jsonb;
begin
  if p_kind not in ('spawn', 'send', 'receive', 'wait') then
    return;
  end if;
  perform ripresa.check_json(p_field, p_value);
  if jsonb_typeof(p_value) is distinct from 'object' then
    perform ripresa.invalid(p_field, format('must be a %s checkpoint''s JSON object', p_kind));
  end if;
  v_keys := array(select k from jsonb_object_keys(p_value) as k order by k);
  case p_kind
  when 'spawn' then
    if not (v_keys = array['created', 'task_id'] and jsonb_typeof(p_value -> 'created') = 'boolean'
            and jsonb_typeof(p_value -> 'task_id') = 'string' and p_value ->> 'task_id' ~ v_uuid) then
      perform ripresa.invalid(p_field, 'must be {"task_id": <uuid>, "created": <boolean>}');
    end if;
  when 'send' then
    if not (v_keys = array['delivery', 'task_id'] and jsonb_typeof(p_value -> 'delivery') = 'string'
            and p_value ->> 'delivery' in ('delivered', 'queued', 'finished', 'not_found')
            and (jsonb_typeof(p_value -> 'task_id') = 'null'
                 or jsonb_typeof(p_value -> 'task_id') = 'string' and p_value ->> 'task_id' ~ v_uuid)) then
      perform ripresa.invalid(p_field,
        'must be {"task_id": <uuid or null>, "delivery": "delivered", "queued", "finished" or "not_found"}');
    end if;
  else
    if v_keys = array['outcome'] and p_value -> 'outcome' in ('"timeout"', '"cancelled"') then
      return;
    end if;
    if not (v_keys = array['outcome', 'value'] and p_value -> 'outcome' = '"value"') then
      perform ripresa.invalid(p_field,
        'must be {"outcome": "value", "value": <v>}, {"outcome": "timeout"} or {"outcome": "cancelled"}');
    end if;
    if p_kind = 'wait' then
      v := p_value -> 'value';
      if jsonb_typeof(v) = 'object' and v - 'count' = '{"mode": "all"}' then
        perform ripresa.json_int(p_field || '.value.count', v -> 'count', 1, 1000);
      elsif jsonb_typeof(v) = 'object' and v - 'index' = '{"mode": "first", "count": 1}' then
        perform ripresa.json_int(p_field || '.value.index', v -> 'index', 0, 999);
      else
        perform ripresa.invalid(p_field || '.value',
          'must be {"mode": "all", "count"} or {"mode": "first", "count": 1, "index"}');
      end if;
    end if;
  end case;
end $$;

-- Whether a child wait's value outcome, already checked by check_wait_checkpoint, matches its
-- rows in wait_results: exactly count rows, at positions 0 to count - 1, for mode all; exactly one,
-- at the winner's index, for mode first. Every other checkpoint matches.
create function ripresa.wait_rows_match(p_task_id uuid, p_seq int, p_kind text, p_value jsonb)
returns boolean
language plpgsql stable
as $$
declare
  v_rows bigint;
  v_min int;
  v_max int;
begin
  if p_kind is distinct from 'wait' or p_value ->> 'outcome' is distinct from 'value' then
    return true;
  end if;
  select count(*), min(r.idx), max(r.idx) into v_rows, v_min, v_max
  from ripresa.wait_results as r
  where r.task_id = p_task_id and r.seq = p_seq;
  if p_value #>> '{value,mode}' = 'all' then
    return coalesce(v_rows = (p_value #> '{value,count}')::numeric and v_min = 0 and v_max = v_rows - 1, false);
  end if;
  return coalesce(v_rows = 1 and v_min = (p_value #> '{value,index}')::numeric, false);
end $$;

-- The engine's per-kind validator (310_checkpoints.sql), replaced to check E06's kinds against
-- their schemas (check_wait_checkpoint), so every write and every replay of a checkpoint, the
-- engine's own included (put_checkpoint's exists and conflict, sleep), holds them to it. The
-- engine's kinds are checked as there; the kinds later epics add are still held to the profile.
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
    else
      perform ripresa.check_json(p_field, p_value);
  end case;
end $$;

-- The engine never writes a checkpoint of E06's kinds that its schema refuses: the checks of a
-- replay (check_checkpoint_value, then the rows), raising, without a subtransaction, so a
-- set-based write that checks each row opens none.
create function ripresa.assert_checkpoint(p_task_id uuid, p_seq int, p_kind text, p_value jsonb)
returns void
language plpgsql
as $$
begin
  perform ripresa.check_checkpoint_value(format('checkpoints[%s].value', p_seq), p_kind, p_value);
  if not ripresa.wait_rows_match(p_task_id, p_seq, p_kind, p_value) then
    raise exception 'ripresa: internal error: the % checkpoint at seq % doesn''t match its rows', p_kind, p_seq;
  end if;
end $$;

-- The checkpoint already stored for p_seq, if any, checked before a call returns it or acts on it:
-- status exists when it holds p_kind and p_name, conflict when it holds another kind or name, NULL
-- when the seq is free; corrupt when what's stored fails its kind's schema (the engine's
-- ripresa.corrupt_checkpoint, through check_checkpoint_value) or is a child wait that doesn't match
-- its rows, with o_error, the error that quarantines the task: {"type": "corrupt_checkpoint",
-- "message", "seq", "kind", "name"}, naming the checkpoint but not its value. So a corrupt or
-- legacy value is never returned, acted on or cast. One subtransaction per call.
create function ripresa.replayed(p_task_id uuid, p_seq int, p_kind text, p_name text,
  out o_status text, out o_value jsonb, out o_error jsonb)
language plpgsql
as $$
declare
  v_stored ripresa.checkpoints;
begin
  select * into v_stored from ripresa.checkpoints as c where c.task_id = p_task_id and c.seq = p_seq;
  if not found then
    return;
  end if;
  o_error := ripresa.corrupt_checkpoint(v_stored);
  if o_error is null
     and not ripresa.wait_rows_match(v_stored.task_id, v_stored.seq, v_stored.kind, v_stored.value) then
    o_error := jsonb_build_object('type', 'corrupt_checkpoint',
      'message', format('checkpoints[%s].value: doesn''t match its rows in wait_results', v_stored.seq),
      'seq', v_stored.seq, 'kind', v_stored.kind, 'name', v_stored.name);
  end if;
  if o_error is not null then
    o_status := 'corrupt';
    return;
  end if;
  o_status := case when v_stored.kind = p_kind and v_stored.name = p_name then 'exists' else 'conflict' end;
  o_value := v_stored.value;
end $$;

-- A replay found a corrupt checkpoint (see replayed): the running task, whose lease the caller
-- holds, is quarantined with p_error, at the time read after the lock, and the call's response is
-- recorded (OI-15).
create function ripresa.quarantine_corrupt(p_task ripresa.tasks, p_error jsonb, p_now timestamptz,
  p_lease_token uuid, p_operation text, p_hash bytea)
returns void
language plpgsql
as $$
begin
  perform ripresa.end_running(p_task.id, p_task.epoch, 'quarantined', 'quarantined', null, p_now, p_error,
    null, null, p_lease_token, p_operation, p_hash, 'quarantined', null);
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
-- counting as durable progress for the progress deadline. A call that resolves at once (a receive
-- with a timeout of 0, a send to a final task, a wait on finished children) writes no row the
-- task's lock guards, so a repeat of it from a snapshot older than its commit locks the lease, misses
-- the checkpoint and comes here: ON CONFLICT DO NOTHING makes that repeat fail with 40001 under
-- REPEATABLE READ and SERIALIZABLE (the row it conflicts with is invisible to its snapshot), which
-- the caller retries and then gets exists, instead of a unique violation. Under READ COMMITTED the
-- repeat sees the checkpoint before it gets here (replayed).
create function ripresa.store_checkpoint(
  p_task ripresa.tasks, p_seq int, p_kind text, p_name text, p_value jsonb, p_now timestamptz)
returns void
language plpgsql
as $$
declare
  v_n int;
begin
  perform ripresa.assert_checkpoint(p_task.id, p_seq, p_kind, p_value);
  insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
  values (p_task.id, p_seq, p_kind, p_name, p_value, p_task.epoch, p_now)
  on conflict (task_id, seq) do nothing;
  get diagnostics v_n = row_count;
  perform ripresa.assert_written('checkpoints', v_n, 1);
  if p_task.progress_ms is not null then
    update ripresa.tasks as t set progress_at = p_now where t.id = p_task.id;
  end if;
end $$;

-- Suspends a running task whose lease the caller holds on a new wait (T10): registers the wait,
-- ends the attempt as waiting and gives up the lease, in the caller's transaction. A wait row left
-- over from an earlier run can't survive this, but if one did, the new wait replaces it.
create function ripresa.suspend(
  p_task ripresa.tasks, p_seq int, p_kind text, p_name text, p_topic text, p_children uuid[],
  p_mode text, p_cancel_on_timeout boolean, p_deadline timestamptz, p_now timestamptz,
  p_lease_token uuid, p_operation text, p_hash bytea)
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
  -- The response is recorded, so a repeat after a lost reply gets it again (OI-15), and so are the
  -- registration's seq and name, which outlive the wait row (catalog I2r).
  perform ripresa.end_running(p_task.id, p_task.epoch, 'waiting', 'waiting', null, p_now, null, null, null,
    p_lease_token, p_operation, p_hash, 'waiting', p_deadline, p_wait_seq => p_seq, p_wait_name => p_name);
end $$;

-- A wait function called while cancellation is requested: the wait resolves as cancelled, its
-- checkpoint written, and the task is cancelled instead of suspending, as sleep does.
create function ripresa.cancel_at_wait(
  p_task ripresa.tasks, p_seq int, p_kind text, p_name text, p_now timestamptz,
  p_lease_token uuid, p_operation text, p_hash bytea)
returns void
language plpgsql
as $$
begin
  insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
  values (p_task.id, p_seq, p_kind, p_name, '{"outcome": "cancelled"}', p_task.epoch, p_now);
  perform ripresa.end_running(p_task.id, p_task.epoch, 'cancelled', 'cancelled', null, p_now, null, null, null,
    p_lease_token, p_operation, p_hash, 'cancelled', null);
end $$;
