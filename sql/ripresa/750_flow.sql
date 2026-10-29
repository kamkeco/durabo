-- Flow control (E09): concurrency limits per queue and per key, and the admission limit (contract:
-- "Flow control (E09)"); invariant I7 (docs/spec/invariants.md); the protocol is specs/FlowSlots.tla.
--
-- A concurrency limit is a row of ripresa.flow_keys: the queue's own (key NULL) or one key's. Its
-- slots are rows too, each in exactly one of two tables: ripresa.flow_free, a token a claim takes,
-- or ripresa.flow_slots, a holder owned by the attempt (task_id, epoch) that took it. Every
-- transaction that moves a slot deletes it from one table and inserts it into the other, so for
-- each limit, tokens + holders - owed = max_running at every commit (ripresa.flow_owed: what a
-- lowered limit still owes). Nobody locks a limit's row to use it:
-- - a claim takes a token with SKIP LOCKED, so claims on one hot key spread over its tokens, and
--   parks the task as held (T20) when it can't lock one, which takes it out of the ready structure;
-- - a holder row is locked only by its own task's transactions, which hold the task's row first,
--   and by tick's flow job, which takes the task's row first too (SKIP LOCKED), so freeing a slot
--   never waits, in tick or anywhere. put_queue never touches holder rows or tasks: a removed
--   limit leaves its holders to their tasks and to the flow job (ripresa.flow_removed);
-- - the transaction that frees a slot admits a held task (T21), and tick's flow job admits what a
--   park that raced a free left behind (FlowSlots!NeverStranded).

-- The task's flow-control columns (added here, as E06 adds its own, until E17 consolidates the
-- schema).
alter table ripresa.tasks
  -- The task's concurrency key, from enqueue's concurrency_key option.
  add column flow_key text check (octet_length(flow_key) between 1 and 255),
  -- Set by a claim under a concurrency limit: the task may hold slots, which triggers free.
  add column flow_held boolean not null default false,
  -- While held: the limit (flow_keys.id) it waits for. Once admitted and until a claim takes it:
  -- the limit that admitted it.
  add column held_by bigint,
  -- Counted in its queue's outstanding tasks for the admission limit while it isn't final.
  add column counted boolean not null default false;

-- Held tasks, by the limit they wait for, in claim order: admission takes the first.
create index tasks_held on ripresa.tasks (held_by, claim_rank, run_at, id) where state = 'held';
-- Tasks admitted and not yet claimed, by the limit that admitted them.
create index tasks_admitted on ripresa.tasks (held_by) where state = 'ready' and held_by is not null;

create table ripresa.flow_keys (
  id bigint generated always as identity primary key,
  queue text not null references ripresa.queues (name),
  -- NULL for the queue's own limit.
  key text check (octet_length(key) between 1 and 255),
  max_running int not null check (max_running between 1 and 100000),
  -- Whether a suspended (sleeping or waiting) task keeps its slot.
  keep_slots boolean not null,
  created_at timestamptz not null,
  updated_at timestamptz not null,
  constraint flow_keys_queue_key unique nulls not distinct (queue, key)
);

-- No foreign keys between the slot tables and flow_keys: a foreign-key check locks the limit's row,
-- and a claim must never wait for an administrator changing it.
create table ripresa.flow_free (
  key_id bigint not null,
  slot bigint not null,
  primary key (key_id, slot)
);
create table ripresa.flow_slots (
  key_id bigint not null,
  slot bigint not null,
  task_id uuid not null,
  epoch bigint not null,
  taken_at timestamptz not null,
  primary key (key_id, slot)
);
create index flow_slots_task on ripresa.flow_slots (task_id);
create table ripresa.flow_owed (
  key_id bigint not null,
  slot bigint not null,
  primary key (key_id, slot)
);
create sequence ripresa.flow_slot_ids;
-- Limits put_queue removed whose rows may remain: tokens a free returned while the removal ran (it
-- still saw the limit), and holders, which only their tasks' transactions and the flow job delete.
-- The flow job sweeps them and forgets the limit once none remain (760_flow_tick.sql).
create table ripresa.flow_removed (
  key_id bigint primary key
);
-- Every claim and every exit deletes a row of one and inserts one into the other: vacuum them as
-- often as leases.
alter table ripresa.flow_free set (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 500);
alter table ripresa.flow_slots set (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 500);

-- The admission limit's count of a queue's outstanding tasks: the sum of its rows. A writer adds to
-- a row it can lock at once, or inserts one, so writers never wait for each other; tick's flow job
-- folds the rows back together.
create table ripresa.flow_counts (
  queue text not null,
  id bigint generated always as identity,
  n bigint not null,
  primary key (queue, id)
);

-- Advisory locks (contract section 8): (flow_lock_space(), hashtext(queue)) is taken shared by a
-- claim creating a key's limit and exclusive by put_queue; (flow_lock_space(), hashtext(queue, key))
-- exclusive by that claim.
create function ripresa.flow_lock_space() returns int
language sql immutable parallel safe
as $$ select 1380536403 $$; -- 'RIPS'

create function ripresa.final_state(p_state text) returns boolean
language sql immutable parallel safe
as $$ select p_state in ('succeeded', 'failed', 'cancelled') $$;

-- Adds p_n to queue p_queue's outstanding count, in a row it can lock at once or a new one.
create function ripresa.flow_count_add(p_queue text, p_n bigint) returns void
language plpgsql
as $$
begin
  update ripresa.flow_counts as c set n = c.n + p_n
  where c.ctid = (select c2.ctid from ripresa.flow_counts as c2 where c2.queue = p_queue
                  limit 1 for update skip locked);
  if not found then
    insert into ripresa.flow_counts (queue, n) values (p_queue, p_n);
  end if;
end $$;

-- Enqueue's admission (contract: flow control): counts one more outstanding task in p_queue, or raises
-- RP001 when it already has p_max. The count is of committed tasks and the caller's own, so
-- concurrent enqueues that commit together can pass it by their own tasks.
create function ripresa.flow_count_admit(p_queue text, p_max bigint) returns void
language plpgsql
as $$
declare
  v_n bigint := (select coalesce(sum(c.n), 0) from ripresa.flow_counts as c where c.queue = p_queue);
begin
  if v_n >= p_max then
    raise exception using errcode = 'RP001',
      message = format('queue %s is full: %s outstanding tasks, at most %s', p_queue, v_n, p_max),
      hint = 'back off and enqueue again once tasks finish';
  end if;
  perform ripresa.flow_count_add(p_queue, 1);
end $$;

-- Moves p_n slots into limit p_key_id (out of it when negative). Raised: cancels what it owes, then
-- adds tokens. Lowered: removes free tokens, waiting for a claim holding one, and owes the rest,
-- which freed slots pay. The caller holds the limit's row and set its max_running.
create function ripresa.flow_resize(p_key_id bigint, p_n int) returns void
language plpgsql
as $$
declare
  v_k int;
begin
  if p_n > 0 then
    with d as (
      delete from ripresa.flow_owed as o
      where o.ctid = any (array(select o2.ctid from ripresa.flow_owed as o2
                                where o2.key_id = p_key_id limit p_n for update))
      returning 1)
    select count(*) into v_k from d;
    insert into ripresa.flow_free (key_id, slot)
    select p_key_id, nextval('ripresa.flow_slot_ids') from generate_series(1, p_n - v_k);
  elsif p_n < 0 then
    with d as (
      delete from ripresa.flow_free as f
      where f.ctid = any (array(select f2.ctid from ripresa.flow_free as f2
                                where f2.key_id = p_key_id limit -p_n for update))
      returning 1)
    select count(*) into v_k from d;
    insert into ripresa.flow_owed (key_id, slot)
    select p_key_id, nextval('ripresa.flow_slot_ids') from generate_series(1, -p_n - v_k);
  end if;
end $$;

-- Admits up to p_n tasks held by limit p_key_id (T21): ready again, at the fence time, oldest in
-- claim order first, but no more than its free tokens outnumber the tasks it admitted that no claim
-- has taken yet. Takes held tasks without waiting. Returns how many it admitted.
create function ripresa.flow_admit(p_key_id bigint, p_n int) returns int
language plpgsql
as $$
declare
  v_admitted int;
  v_free int;
  v_k int;
begin
  select count(*) into v_admitted from (
    select 1 from ripresa.tasks as t where t.state = 'ready' and t.held_by = p_key_id limit 1000) as a;
  select count(*) into v_free from (
    select 1 from ripresa.flow_free as f where f.key_id = p_key_id limit v_admitted + p_n) as f;
  if v_free - v_admitted <= 0 then
    return 0;
  end if;
  update ripresa.tasks as t set state = 'ready', run_at = ripresa.fence_now()
  where t.id = any (array(
    select h.id from ripresa.tasks as h
    where h.state = 'held' and h.held_by = p_key_id
    order by h.claim_rank, h.run_at, h.id
    limit least(p_n, v_free - v_admitted)
    for no key update skip locked));
  get diagnostics v_k = row_count;
  return v_k;
end $$;

-- A holder of limit p_key_id was deleted: the limit is paid one slot it owes, or gets the slot back
-- as a token and admits one held task. Never waits: owed rows are taken with SKIP LOCKED, the token
-- can't conflict (its slot was held), and admission skips locked tasks.
create function ripresa.flow_release(p_key_id bigint, p_slot bigint) returns void
language plpgsql
as $$
begin
  delete from ripresa.flow_owed as o
  where o.ctid = (select o2.ctid from ripresa.flow_owed as o2 where o2.key_id = p_key_id
                  limit 1 for update skip locked);
  if found or not exists (select 1 from ripresa.flow_keys as k where k.id = p_key_id) then
    return;
  end if;
  insert into ripresa.flow_free (key_id, slot) values (p_key_id, p_slot);
  perform ripresa.flow_admit(p_key_id, 1);
end $$;

-- Frees the slots task p_task_id holds, but with p_suspended those of limits that keep slots.
create function ripresa.flow_free_task(p_task_id uuid, p_suspended boolean) returns void
language plpgsql
as $$
declare
  r record;
begin
  for r in
    delete from ripresa.flow_slots as s
    where s.task_id = p_task_id
      and not (p_suspended and exists (select 1 from ripresa.flow_keys as k
                                       where k.id = s.key_id and k.keep_slots))
    returning s.key_id, s.slot
  loop
    perform ripresa.flow_release(r.key_id, r.slot);
  end loop;
end $$;

-- A task under a concurrency limit changed state or epoch (I7(2)): its attempt's slots are freed in
-- the transaction that ends the attempt, whoever ends it (complete, fail, release, a cancellation,
-- a quarantine, the reaper, a deadline), since this is a trigger. A suspension (a sleep, E06's
-- waits) keeps the slots of limits that keep slots, until the task runs again or ends. A claim
-- (to running) handles its own slots.
create function ripresa.flow_task_updated() returns trigger
language plpgsql
as $$
declare
  v_suspended boolean := false;
begin
  if new.state = 'running' then
    return null;
  end if;
  if new.state in ('scheduled', 'ready', 'waiting', 'held') then
    if old.state <> 'running' then
      -- Between waiting states (woken, promoted, admitted, held): what it kept, it keeps.
      return null;
    end if;
    -- The attempt ended: suspended, or a retry or a lost lease.
    v_suspended := new.state = 'waiting' or exists (
      select 1 from ripresa.attempts as a
      where a.task_id = new.id and a.epoch = old.epoch and a.outcome in ('suspended', 'waiting'));
  end if;
  perform ripresa.flow_free_task(new.id, v_suspended);
  return null;
end $$;

create trigger tasks_flow_updated after update of state, epoch on ripresa.tasks
for each row
when (old.flow_held and (old.state is distinct from new.state or old.epoch is distinct from new.epoch))
execute function ripresa.flow_task_updated();

-- A held or admitted task that leaves for anything else no longer waits for a limit.
create function ripresa.flow_task_unheld() returns trigger
language plpgsql
as $$
begin
  new.held_by := null;
  return new;
end $$;

create trigger tasks_flow_unheld before update of state on ripresa.tasks
for each row
when (old.held_by is not null and new.state not in ('held', 'ready'))
execute function ripresa.flow_task_unheld();

-- The outstanding count follows a counted task into and out of the final states (a resume brings
-- it back).
create function ripresa.flow_task_counted() returns trigger
language plpgsql
as $$
begin
  perform ripresa.flow_count_add(new.queue, case when ripresa.final_state(new.state) then -1 else 1 end);
  return null;
end $$;

create trigger tasks_flow_counted after update of state on ripresa.tasks
for each row
when (old.counted and ripresa.final_state(old.state) <> ripresa.final_state(new.state))
execute function ripresa.flow_task_counted();

-- A task deleted before it finished gives back its slots and its place in the count.
create function ripresa.flow_task_deleted() returns trigger
language plpgsql
as $$
begin
  if old.flow_held then
    perform ripresa.flow_free_task(old.id, false);
  end if;
  if old.counted and not ripresa.final_state(old.state) then
    perform ripresa.flow_count_add(old.queue, -1);
  end if;
  return null;
end $$;

create trigger tasks_flow_deleted after delete on ripresa.tasks
for each row
when (old.flow_held or (old.counted and not ripresa.final_state(old.state)))
execute function ripresa.flow_task_deleted();
