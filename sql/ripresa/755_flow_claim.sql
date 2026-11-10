-- Flow control in claim, enqueue and put_queue (contract: "Flow control (E09)"; 750_flow.sql).

-- A key's limit, created by the first claim of one of its tasks, with the queue's per-key settings:
-- its id; 0 when the queue no longer limits keys; NULL when another transaction is creating it or
-- changing the queue's limits, and the claim leaves the task for later. Never waits: both advisory
-- locks and the queue's row are tried, so only one transaction at a time can be inserting the row,
-- and put_queue, which takes the queue's lock exclusively, waits for creators to finish. Claims
-- creating different keys of one queue share the queue's lock, and under REPEATABLE READ and
-- SERIALIZABLE its row (review B7); under READ COMMITTED they lock no row of the queue's, so a fresh
-- key costs no MultiXact (round 4).
create function ripresa.flow_new_key(p_queue text, p_key text, p_now timestamptz) returns bigint
language plpgsql
as $$
declare
  v_queue ripresa.queues;
  v_id bigint;
begin
  if not pg_try_advisory_xact_lock_shared(ripresa.flow_lock_space(), hashtext(p_queue))
     or not pg_try_advisory_xact_lock(ripresa.flow_lock_space(), hashtext(p_queue || E'\n' || p_key)) then
    return null;
  end if;
  -- The queue's settings after the locks, as committed (contract section 3, "Snapshots"): under
  -- READ COMMITTED this statement sees every put_queue that released the queue's lock, and under
  -- REPEATABLE READ and SERIALIZABLE FOR SHARE raises 40001 if put_queue changed the row since this
  -- snapshot, so the key's limit never takes settings put_queue replaced. Not FOR KEY SHARE, which
  -- would return them, since put_queue's update changes no key. Nor a write, which would make a
  -- queue's key limits one at a time, every other claim of a new key leaving its task for later
  -- (review B7). The other side of the race, a put_queue that must see this limit to change it, is
  -- the advisory protocol: this transaction holds the queue's lock shared until it ends, and
  -- put_queue takes it exclusively before it reads the queue's key limits, at READ COMMITTED only
  -- when it changes them (put_queue, 100_queues.sql). put_queue, the only writer of the row, holds
  -- that lock while it does, so SKIP LOCKED skips only a lock taken by hand, and this never waits.
  -- Under READ COMMITTED the statement's own snapshot, taken after the queue's lock, already has
  -- every put_queue that changed the row (each holds the lock until it commits), so it reads the
  -- row without locking it: concurrent share locks of one row make a MultiXact each, about one a
  -- fresh key. flow_keys has no foreign key to the queue for the same reason (750_flow.sql).
  if current_setting('transaction_isolation') in ('read committed', 'read uncommitted') then
    select * into v_queue from ripresa.queues as q where q.name = p_queue;
  else
    select * into v_queue from ripresa.queues as q where q.name = p_queue for share skip locked;
  end if;
  if not found then
    return null;
  end if;
  if v_queue.max_running_per_key is null then
    return 0;
  end if;
  select k.id into v_id from ripresa.flow_keys as k where k.queue = p_queue and k.key = p_key;
  if found then
    return v_id;
  end if;
  insert into ripresa.flow_keys (queue, key, max_running, keep_slots, created_at, updated_at)
  values (p_queue, p_key, v_queue.max_running_per_key, v_queue.keep_slots_per_key, p_now, p_now)
  on conflict do nothing
  returning id into v_id;
  if v_id is not null then
    perform ripresa.flow_resize(v_id, v_queue.max_running_per_key);
  end if;
  return v_id;
end $$;

-- The claim's slots (T03, T20), for task p_task_id's new epoch p_epoch, under its row lock: one per
-- limit it is under, the queue's own (p_own) and its key's (p_per_key, p_key). A slot it kept
-- through a suspension is re-keyed to the new epoch, and one it kept of a limit it is no longer
-- under (removed since) is dropped; otherwise a free token is taken without waiting. A token
-- beside an owed row pays that debt instead (both go) and the claim looks for another (FlowSlots'
-- ClaimPay): a free that overlapped a lowering couldn't see the owed rows, and a raise of a limit
-- that still owes leaves every new token beside a debt. A transaction pays at most 100 debts this
-- way (counted in ripresa.flow_paid, local to it, as 600_notify.sql keeps its wake marks): past
-- them, a limit that still owes leaves the task not taken, and tick's flow job pays the rest
-- (flow_pay_debts), so a claim's cost doesn't follow the debt (review N3). A limit that owes only
-- rows other transactions hold, frees or claims paying them, which may still roll back, has no
-- token to give either: the slots in use may be at the limit (FlowSlots!NoGrantAtLimit, review
-- N2). Returns 0 when it holds every slot it needs; a limit's id when that limit has no token it
-- can lock, or owes rows it can't lock, and the caller parks the task as held by it (the tokens
-- locked so far stay as they are) for the next free or tick's flow job to admit; -1 when a key's
-- limit is being created or changed, or its transaction paid its 100 debts, and the caller leaves
-- the task ready. A limit it takes a token of, it reads as committed (flow_fresh): under REPEATABLE
-- READ or SERIALIZABLE a change committed since the snapshot raises 40001, and one under way leaves
-- the task ready, so a free in this transaction that missed a lowering never lends its token to a
-- take here (review B1). Every statement is an index probe, with LIMIT only as the constant 1
-- (200_claim.sql).
--
-- Rate limits (contract: "Rate limits"; 780_flow_rates.sql): with every slot found, and before any
-- slot moves, it takes a token of each rate bucket the task is under (flow_rate_claim), with the
-- settings the claim read from the queue's row when it started (p_rate_*). A bucket without a token
-- parks the task on that bucket, o_rate true, and no slot moves and no token is spent (design
-- section 1: slots first, then the buckets, nothing changed until every one said yes). o_park is
-- what the bigint result was: 0, a limit's or a bucket's id, or -1.
create function ripresa.flow_claim(
  p_task_id uuid, p_epoch bigint, p_queue text, p_own boolean, p_per_key boolean, p_key text,
  p_held boolean, p_now timestamptz,
  p_rate_limit int, p_rate_interval_ms int, p_rate_burst int,
  p_rate_limit_key int, p_rate_interval_ms_key int, p_rate_burst_key int,
  out o_park bigint, out o_rate boolean)
language plpgsql
as $$
declare
  v_limits bigint[] := '{}';
  v_slots bigint[] := '{}';
  v_id bigint;
  v_slot bigint;
  v_owed bigint;
  v_debt boolean;
  v_paid int;
  r record;
begin
  o_rate := false;
  if p_own then
    select k.id into v_id from ripresa.flow_keys as k where k.queue = p_queue and k.key is null;
    if found then
      v_limits := v_limits || v_id;
    end if;
  end if;
  if p_per_key and p_key is not null then
    select k.id into v_id from ripresa.flow_keys as k where k.queue = p_queue and k.key = p_key;
    if not found then
      v_id := ripresa.flow_new_key(p_queue, p_key, p_now);
      if v_id is null then
        o_park := -1;
          return;
      end if;
    end if;
    if v_id <> 0 then
      v_limits := v_limits || v_id;
    end if;
  end if;
  for i in 1 .. cardinality(v_limits) loop
    v_slot := null;
    if p_held then
      select s.slot into v_slot from ripresa.flow_slots as s
      where s.key_id = v_limits[i] and s.task_id = p_task_id limit 1;
    end if;
    if v_slot is not null then
      v_slots := v_slots || 0::bigint;
    else
      if not ripresa.flow_fresh(v_limits[i]) then
        o_park := -1;
          return;
      end if;
      loop
        -- Whether the limit owes, rows other transactions hold included.
        v_debt := exists (select 1 from ripresa.flow_owed as o where o.key_id = v_limits[i]);
        -- Its 100 debts paid, the transaction leaves a limit that still owes without locking any
        -- of its rows.
        if v_debt then
          v_paid := coalesce(v_paid, nullif(current_setting('ripresa.flow_paid', true), '')::int, 0);
          if v_paid >= 100 then
            o_park := -1;
            return;
          end if;
        end if;
        select f.slot into v_slot from ripresa.flow_free as f
        where f.key_id = v_limits[i] limit 1 for update skip locked;
        if not found then
          o_park := v_limits[i];
          return;
        end if;
        exit when not v_debt;
        select o.slot into v_owed from ripresa.flow_owed as o
        where o.key_id = v_limits[i] limit 1 for update skip locked;
        if not found then
          o_park := v_limits[i];
          return;
        end if;
        delete from ripresa.flow_free as f where f.key_id = v_limits[i] and f.slot = v_slot;
        delete from ripresa.flow_owed as o where o.key_id = v_limits[i] and o.slot = v_owed;
        v_paid := v_paid + 1;
        perform set_config('ripresa.flow_paid', v_paid::text, true);
      end loop;
      v_slots := v_slots || v_slot;
    end if;
  end loop;
  -- Every slot found: the rate buckets' tokens, spent only if every bucket has one.
  if p_rate_limit is not null or (p_rate_limit_key is not null and p_key is not null) then
    o_park := ripresa.flow_rate_claim(p_queue, p_key, p_rate_limit, p_rate_interval_ms, p_rate_burst,
      p_rate_limit_key, p_rate_interval_ms_key, p_rate_burst_key, p_now, p_task_id);
    if o_park <> 0 then
      o_rate := o_park > 0;
      return;
    end if;
  end if;
  if p_held then
    -- A kept slot of a limit the task is no longer under goes back to that limit (a debt paid or a
    -- token), or to nothing when the limit is gone (flow_release); the others follow the task.
    for r in
      delete from ripresa.flow_slots as s where s.task_id = p_task_id and s.key_id <> all (v_limits)
      returning s.key_id, s.slot
    loop
      perform ripresa.flow_release(r.key_id, r.slot);
    end loop;
    update ripresa.flow_slots as s set epoch = p_epoch where s.task_id = p_task_id;
  end if;
  for i in 1 .. cardinality(v_limits) loop
    if v_slots[i] <> 0 then
      delete from ripresa.flow_free as f where f.key_id = v_limits[i] and f.slot = v_slots[i];
      insert into ripresa.flow_slots (key_id, slot, task_id, epoch, taken_at)
      values (v_limits[i], v_slots[i], p_task_id, p_epoch, p_now);
    end if;
  end loop;
  o_park := 0;
end $$;

-- Enqueue's hold (T01): the limit a new ready task waits for, or NULL. A limit holds it while the
-- limit has held tasks (it doesn't overtake them) or no free token. A key without a limit row yet
-- (its first claim makes it) holds nothing. Then its rate buckets, the queue's before its key's: one
-- whose shard 0 shows held_due set holds tasks, and holds this one too (rate limits, design section
-- 3). A plain read with no lock: a producer's transaction never holds a bucket, which every claim
-- of it would skip while the application's transaction lasts. A producer that holds a task while
-- the flow job clears held_due leaves it held with no due time, which the job's visit finds
-- (760_flow_tick.sql).
create function ripresa.flow_enqueue_hold(p_queue ripresa.queues, p_key text) returns bigint
language plpgsql
as $$
declare
  v_id bigint;
begin
  if p_queue.max_running is not null then
    select k.id into v_id from ripresa.flow_keys as k where k.queue = p_queue.name and k.key is null;
    if found and (exists (select 1 from ripresa.tasks as t where t.state = 'held' and t.held_by = v_id)
                  or not exists (select 1 from ripresa.flow_free as f where f.key_id = v_id)) then
      return v_id;
    end if;
  end if;
  if p_queue.max_running_per_key is not null and p_key is not null then
    select k.id into v_id from ripresa.flow_keys as k where k.queue = p_queue.name and k.key = p_key;
    if found and (exists (select 1 from ripresa.tasks as t where t.state = 'held' and t.held_by = v_id)
                  or not exists (select 1 from ripresa.flow_free as f where f.key_id = v_id)) then
      return v_id;
    end if;
  end if;
  if p_queue.rate_limit is not null then
    select r.id into v_id from ripresa.flow_rates as r
    where r.queue = p_queue.name and r.key = '' and r.shard = 0 and r.held_due is not null;
    if found then
      return v_id;
    end if;
  end if;
  if p_queue.rate_limit_per_key is not null and p_key is not null then
    select r.id into v_id from ripresa.flow_rates as r
    where r.queue = p_queue.name and r.key = p_key and r.shard = 0 and r.held_due is not null;
    if found then
      return v_id;
    end if;
  end if;
  return null;
end $$;

-- Sets limit (p_queue, p_key)'s size and keep_slots, creating it, or with p_max NULL removes it.
-- It touches no holder row, no owed row and no task, so no worker call waits for it, and a free
-- that runs meanwhile still sees what the limit owes (FlowSlots!NoGrantAtLimit). A removed limit's
-- tokens and row go, and it is recorded in flow_removed: its owed rows are paid by frees or swept,
-- and its holders are deleted by their own tasks' transactions or the flow job, which also releases
-- the tasks it held. A raised limit's held tasks are admitted by the flow job. The caller holds the
-- queue's exclusive flow lock.
create function ripresa.flow_set_limit(
  p_queue text, p_key text, p_max int, p_keep boolean, p_now timestamptz)
returns void
language plpgsql
as $$
declare
  v_key ripresa.flow_keys;
begin
  select * into v_key from ripresa.flow_keys as k
  where k.queue = p_queue and k.key is not distinct from p_key
  for no key update;
  if p_max is null then
    if v_key.id is not null then
      delete from ripresa.flow_free as f where f.key_id = v_key.id;
      delete from ripresa.flow_keys as k where k.id = v_key.id;
      insert into ripresa.flow_removed (key_id) values (v_key.id);
    end if;
    return;
  end if;
  if v_key.id is null then
    insert into ripresa.flow_keys (queue, key, max_running, keep_slots, created_at, updated_at)
    values (p_queue, p_key, p_max, p_keep, p_now, p_now)
    returning * into v_key;
    perform ripresa.flow_resize(v_key.id, p_max);
  else
    update ripresa.flow_keys as k set max_running = p_max, keep_slots = p_keep, updated_at = p_now
    where k.id = v_key.id;
    perform ripresa.flow_resize(v_key.id, p_max - v_key.max_running);
  end if;
end $$;

-- put_queue's flow settings, applied to the queue's limits (contract: "Flow control (E09)"): its own
-- limit and every key limit it has made. max_outstanding set on a queue that had none is only
-- recorded: tick's flow job counts the queue's outstanding tasks (765_flow_count.sql), so this marks
-- no task and no worker call waits for it. Waits for claims creating key limits.
create function ripresa.flow_configure(p_old ripresa.queues, p_new ripresa.queues, p_now timestamptz)
returns void
language plpgsql
as $$
declare
  v_key text;
begin
  perform pg_advisory_xact_lock(ripresa.flow_lock_space(), hashtext(p_new.name));
  -- The first flow setting of the installation wakes tick's flow job, which exits at once until
  -- then (760_flow_tick.sql): one write of its row, ever.
  if (p_new.max_running is not null or p_new.max_running_per_key is not null
      or p_new.max_outstanding is not null or p_new.rate_limit is not null or p_new.rate_limit_per_key is not null)
     and not (select s.active from ripresa.flow_sweep as s where s.one) then
    update ripresa.flow_sweep as s set active = true where s.one and not s.active;
  end if;
  -- A removed rate: its buckets are retired by the flow job, which releases their held tasks first
  -- (flow_rate_retire_run, 760_flow_tick.sql). No bucket is touched here, so put_queue never waits
  -- for a claim taking a token. The queue's marker row is written every time, a row it already has
  -- too (Astra's R2-B2): the job reads the settings only after locking the marker SKIP LOCKED, so
  -- this write either commits before that lock (the job sees this removal) or waits for the job's
  -- commit and then writes the marker again (the next call retires what this removal left); under
  -- REPEATABLE READ and SERIALIZABLE a job whose snapshot predates it gets 40001 at the lock.
  if (p_old.rate_limit is not null and p_new.rate_limit is null)
     or (p_old.rate_limit_per_key is not null and p_new.rate_limit_per_key is null) then
    insert into ripresa.flow_rates_retire as x (queue) values (p_new.name)
    on conflict (queue) do update set after_key = '';
  end if;
  if (p_old.max_running, p_old.keep_slots) is distinct from (p_new.max_running, p_new.keep_slots) then
    perform ripresa.flow_set_limit(p_new.name, null, p_new.max_running, p_new.keep_slots, p_now);
  end if;
  if (p_old.max_running_per_key, p_old.keep_slots_per_key)
     is distinct from (p_new.max_running_per_key, p_new.keep_slots_per_key) then
    -- Only under READ COMMITTED (put_queue refuses the change otherwise): this statement, after
    -- the lock, sees every key limit made by a claim the lock waited for.
    for v_key in select k.key from ripresa.flow_keys as k where k.queue = p_new.name and k.key is not null
                 order by k.key loop
      perform ripresa.flow_set_limit(p_new.name, v_key, p_new.max_running_per_key, p_new.keep_slots_per_key, p_now);
    end loop;
  end if;
  if p_old.max_outstanding is null and p_new.max_outstanding is not null then
    insert into ripresa.flow_establish (queue, region, started_at) values (p_new.name, 'ready', p_now)
    on conflict (queue) do update set
      region = 'ready', c_task = null, c_version = null, c_rank = null, c_run_at = null, c_id = null,
      c_limit = null, c_own_done = false, started_at = p_now;
  elsif p_new.max_outstanding is null then
    delete from ripresa.flow_establish as f where f.queue = p_new.name;
  end if;
end $$;
