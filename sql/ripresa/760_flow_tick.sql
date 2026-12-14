-- Job 40, flow (contract section 8 and "Flow control (E09)"): admission's backstop, what removed
-- limits left behind, and the outstanding counts.
--
-- A held task waits for a slot of the limit that holds it. The transaction that frees a slot admits
-- one (T21), but a claim that parked a task while a slot was freeing commits after the freer looked
-- (FlowSlots!NeverStranded), and so does a claim that found no token because another claim had it
-- locked and then rolled back. So the job visits the limits that hold tasks, at most 100 a call,
-- from where it stopped, and admits as many as each has room for (flow_room: free tokens minus
-- owed rows minus the tasks it admitted that no claim has taken yet); the tasks of a limit that no
-- longer exists are all admitted. A visit costs three index probes for a limit without room, and
-- limits without room cost a call no more however many there are: a round of the visit takes a call per 100 of them. Before the visit it
-- pays the debts claims left (flow_pay_debts); after it, it sweeps the rows of removed limits
-- (flow_sweep_removed), takes a step of each establishing pass of an admission count
-- (765_flow_count.sql), and folds each queue's outstanding-count rows into one.

-- Where the visit of the limits stopped: the last limit id done, -1 to start over; where the
-- payment of debts and the sweep of removed limits stopped, likewise; and where the fold of the
-- count rows stopped: the last queue done, '' to start over. active: whether put_queue ever set a
-- flow setting (flow_configure sets it once and nothing clears it); until then the job exits at once.
create table ripresa.flow_sweep (
  one boolean primary key default true check (one),
  active boolean not null default false,
  after_key bigint not null default -1,
  paid_after bigint not null default -1,
  swept_after bigint not null default -1,
  fold_after text not null default '',
  -- Round 10 of the rate build: where the fold's window of a queue's count rows stopped (the queue,
  -- the last id examined; NULL to start from its first), and the establishing passes' round robin
  -- (the last row examined, by flow_establish_started's order).
  fold_row_queue text,
  fold_row_after bigint,
  establish_after_at timestamptz not null default '-infinity',
  establish_after_queue text not null default ''
);
insert into ripresa.flow_sweep default values;

-- Round 10 of the rate build: where a window over a limit's tokens (flow_free) or owed rows
-- (flow_owed) stopped, by its scan: 1 the payment's tokens, 2 the payment's owed rows, 3 the
-- removed limit's tokens, 4 its owed rows. A row is deleted when its window reaches the limit's
-- last row, and with the removed limit when the sweep forgets it.
create table ripresa.flow_windows (
  key_id bigint not null,
  scan smallint not null check (scan between 1 and 4),
  after bigint not null,
  primary key (key_id, scan)
);

-- A charged, resumable window over limit p_key's tokens (scans 1 and 3) or owed rows (2 and 4), in
-- slot order from where the scan's last window stopped (flow_windows): each row read by its primary
-- key entry without a lock, then locked by its key FOR UPDATE SKIP LOCKED, and charged 1 whether
-- taken or held by another transaction (the old `limit n for update skip locked` read past every
-- locked row, uncharged); at most p_want taken, at most p_work - 1 and 500 examined, the position's
-- write or delete 1 (held back). A one-row look-ahead: a window that reaches the last row deletes
-- the position, so the next starts from the first. o_capped: cut by p_work with a row after it.
-- The caller deletes the rows it uses of those returned, locked by this transaction.
create function ripresa.flow_slot_window(p_key bigint, p_scan smallint, p_want int, p_work int,
  out o_slots bigint[], out o_work int, out o_capped boolean)
language plpgsql
as $$
declare
  v_max int := greatest(0, least(500, p_work - 1));
  v_pos bigint;
  v_from bigint;
  v_last bigint;
  v_read int := 0;
  v_more boolean := false;
  v_slot bigint;
  c refcursor;
begin
  o_slots := '{}';
  o_work := 0;
  o_capped := false;
  if p_want <= 0 then
    return;
  end if;
  if v_max = 0 then
    o_capped := true;
    return;
  end if;
  select w.after into v_pos from ripresa.flow_windows as w where w.key_id = p_key and w.scan = p_scan;
  v_from := coalesce(v_pos, -9223372036854775808);
  if p_scan in (1, 3) then
    open c for select f.slot from ripresa.flow_free as f where f.key_id = p_key and f.slot > v_from
               order by f.slot limit v_max + 1;
  else
    open c for select o.slot from ripresa.flow_owed as o where o.key_id = p_key and o.slot > v_from
               order by o.slot limit v_max + 1;
  end if;
  loop
    fetch c into v_slot;
    exit when not found;
    if v_read >= v_max or cardinality(o_slots) >= p_want then
      -- The look-ahead: a row after the last examined.
      v_more := true;
      o_capped := v_read >= v_max and cardinality(o_slots) < p_want;
      exit;
    end if;
    v_read := v_read + 1;
    o_work := o_work + 1;
    v_last := v_slot;
    if p_scan in (1, 3) then
      perform 1 from ripresa.flow_free as f where f.key_id = p_key and f.slot = v_slot for update skip locked;
    else
      perform 1 from ripresa.flow_owed as o where o.key_id = p_key and o.slot = v_slot for update skip locked;
    end if;
    if found then
      o_slots := o_slots || v_slot;
    end if;
  end loop;
  close c;
  if v_more then
    if v_last is distinct from v_pos then
      insert into ripresa.flow_windows as w (key_id, scan, after) values (p_key, p_scan, v_last)
      on conflict (key_id, scan) do update set after = excluded.after;
      o_work := o_work + 1;
    end if;
  elsif v_pos is not null then
    delete from ripresa.flow_windows as w where w.key_id = p_key and w.scan = p_scan;
    o_work := o_work + 1;
  end if;
end $$;

-- flow's set-based statement for one slice: held tasks ready again (T21), their run_at kept (their
-- place in claim order, G1b); those of a limit that no longer exists wait for nothing. p_now is the
-- time they entered ready (entered_at, E18). Each task read by its id, its state in a scalar
-- subquery (rule g, as promote_rows): beside t.id = any (p_ids), a plain t.state = 'held' made
-- tasks_listed and tasks_held candidates, which statistics taken before any hold cost as empty, and
-- a scan of tasks_listed walks every held task's entry (round 9, measured on 17).
create function ripresa.flow_admit_rows(p_ids uuid[], p_now timestamptz) returns int
language plpgsql
as $$
declare
  v_n int;
begin
  update ripresa.tasks as t set
    state = 'ready', entered_by = ripresa.entered_code('admit'), entered_at = p_now,
    held_by = (select k.id from ripresa.flow_keys as k where k.id = t.held_by)
  where t.id = any (p_ids) and (select t.state = 'held');
  get diagnostics v_n = row_count;
  return v_n;
end $$;

-- Deletes rows that removed limits left (flow_removed), without waiting: their tokens and owed rows,
-- SKIP LOCKED, and the holders of tasks that are neither running nor waiting, each after its task's
-- row (SKIP LOCKED too: a holder row is only ever locked under its task's row, so nothing waits for
-- this). A running or waiting task's holder is its own transactions' to delete: the calls that end
-- a running attempt and those that wake a waiting task (a send, a child's end) lock the task's row
-- and wait, so the sweep, which would hold that lock until tick commits, leaves those tasks alone;
-- a claim drops a kept holder of a removed limit, and an end frees it. A removed limit is
-- forgotten once none of its rows remain. A call visits at most 100 removed limits, from where the
-- last one stopped, and reads at most p_max of their rows (the tokens and owed rows it examines,
-- locked or not, through flow_slot_window, round 10: before, `limit n for update skip locked` read
-- past every locked one uncharged; the windows' positions; the holders it looks at), so removed
-- limits whose holders are live are each visited once a round of calls, not every call (review
-- N1); a limit the budget ran out in after deleting some of its rows is visited first next time.
-- Returns the rows deleted.
create function ripresa.flow_sweep_removed(p_max int) returns int
language plpgsql
as $$
declare
  v_after bigint := (select s.swept_after from ripresa.flow_sweep as s where s.one);
  v_key bigint;
  v_left int := p_max;
  v_n int := 0;
  v_k int;
  v_d int;
  v_tasks uuid[];
  v_w record;
  v_capped boolean;
  v_s bigint;
begin
  for i in 1 .. 100 loop
    select r.key_id into v_key from ripresa.flow_removed as r where r.key_id > v_after
    order by r.key_id limit 1;
    if not found then
      v_after := -1;
      exit;
    end if;
    select * into v_w from ripresa.flow_slot_window(v_key, 3::smallint, v_left, v_left);
    v_left := v_left - v_w.o_work;
    v_capped := v_w.o_capped;
    -- Each by its primary key (a `slot = any (...)` delete was planned as a Bitmap Heap Scan over
    -- every row of the limit on PostgreSQL 15 and 16).
    foreach v_s in array coalesce(v_w.o_slots, '{}') loop
      delete from ripresa.flow_free as f where f.key_id = v_key and f.slot = v_s;
    end loop;
    v_d := cardinality(v_w.o_slots);
    select * into v_w from ripresa.flow_slot_window(v_key, 4::smallint, v_left, v_left);
    v_left := v_left - v_w.o_work;
    v_capped := v_capped or v_w.o_capped;
    foreach v_s in array coalesce(v_w.o_slots, '{}') loop
      delete from ripresa.flow_owed as o where o.key_id = v_key and o.slot = v_s;
    end loop;
    v_k := cardinality(v_w.o_slots);
    v_d := v_d + v_k;
    v_tasks := array(select h.task_id from ripresa.flow_slots as h where h.key_id = v_key limit v_left);
    v_left := v_left - cardinality(v_tasks);
    with d as (
      delete from ripresa.flow_slots as s
      where s.key_id = v_key and s.task_id = any (array(
        select t.id from ripresa.tasks as t
        where t.id = any (v_tasks) and t.state not in ('running', 'waiting')
        for no key update skip locked))
      returning 1)
    select count(*) into v_k from d;
    v_d := v_d + v_k;
    v_n := v_n + v_d;
    if not exists (select 1 from ripresa.flow_free as f where f.key_id = v_key)
       and not exists (select 1 from ripresa.flow_owed as o where o.key_id = v_key)
       and not exists (select 1 from ripresa.flow_slots as s where s.key_id = v_key) then
      delete from ripresa.flow_removed as r where r.key_id = v_key;
      delete from ripresa.flow_windows as w where w.key_id = v_key;
    end if;
    if v_left <= 0 or v_capped then
      if v_d = 0 then
        v_after := v_key;
      end if;
      exit;
    end if;
    v_after := v_key;
  end loop;
  -- Written only when it moved, so an idle tick writes nothing here.
  update ripresa.flow_sweep as s set swept_after = v_after where s.one and s.swept_after <> v_after;
  return v_n;
end $$;

-- Pays what limits owe with their tokens, a token and an owed row deleted together, as a claim
-- does (flow_claim): a claim pays at most 100 debts a transaction and leaves the rest here (review
-- N3). Visits at most 100 limits that owe a call, from where the last call stopped, within p_max
-- units: its tokens and then its owed rows, each through a charged, resumable window
-- (flow_slot_window, round 10: before, `limit n for update skip locked` read past every row
-- another transaction held, uncharged), every row examined 1 whether taken or locked, locking no
-- more tokens than it counts debts (at most half what is left), so it waits for nothing and a
-- locked prefix of either never keeps it from the rows behind it. A limit owing with no token
-- costs two index probes; one a window cut is visited first next time. Returns the debts paid.
create function ripresa.flow_pay_debts(p_max int) returns int
language plpgsql
as $$
declare
  v_after bigint := (select s.paid_after from ripresa.flow_sweep as s where s.one);
  v_key bigint;
  v_owed int;
  v_k int;
  v_n int := 0;
  v_left int := p_max;
  v_tok record;
  v_own record;
  v_s bigint;
begin
  for i in 1 .. 100 loop
    exit when v_left < 4;
    select o.key_id into v_key from ripresa.flow_owed as o where o.key_id > v_after
    order by o.key_id limit 1;
    if not found then
      v_after := -1;
      exit;
    end if;
    if exists (select 1 from ripresa.flow_free as f where f.key_id = v_key) then
      select count(*) into v_owed from (
        select 1 from ripresa.flow_owed as o where o.key_id = v_key limit v_left / 2) as x;
      select * into v_tok from ripresa.flow_slot_window(v_key, 1::smallint, v_owed, v_left / 2);
      v_left := v_left - v_tok.o_work;
      select * into v_own from ripresa.flow_slot_window(v_key, 2::smallint, cardinality(v_tok.o_slots), v_left);
      v_left := v_left - v_own.o_work;
      v_k := cardinality(v_own.o_slots);
      -- Each by its primary key (a `slot = any (...)` delete was planned as a Bitmap Heap Scan over
      -- every row of the limit on PostgreSQL 15 and 16).
      foreach v_s in array coalesce(v_own.o_slots, '{}') loop
        delete from ripresa.flow_owed as o where o.key_id = v_key and o.slot = v_s;
      end loop;
      foreach v_s in array coalesce(v_tok.o_slots[1:v_k], '{}') loop
        delete from ripresa.flow_free as f where f.key_id = v_key and f.slot = v_s;
      end loop;
      v_n := v_n + v_k;
      -- A limit a window the budget cut is visited first next time.
      exit when v_tok.o_capped or v_own.o_capped or v_left < 4;
    end if;
    v_after := v_key;
  end loop;
  update ripresa.flow_sweep as s set paid_after = v_after where s.one and s.paid_after <> v_after;
  return v_n;
end $$;

-- Folds the outstanding-count rows of queues with several into one, taking only rows it can lock
-- at once: up to 100 queues a call, from where the last call stopped, and up to 1,000 rows a call
-- (a producer under REPEATABLE READ or SERIALIZABLE adds a row a call: flow_count_add), each read
-- by its primary key entry without a lock, then locked by its key FOR UPDATE SKIP LOCKED and
-- counted toward the 1,000 whether folded or held by another transaction (round 10: before, `limit
-- 1000 for update skip locked` read past every locked row). A call the 1,000 cut (a row after the
-- last examined) leaves its position (flow_sweep.fold_row_queue/_after): the next call starts at
-- that queue after that row, and o_more makes tick due again now (rule e), so the fold keeps up
-- with the producers (review S1 of slice 4), and a locked prefix never keeps it from the rows
-- behind it; the window that reaches the queue's last row starts over from its first next time.
-- Returns the rows removed.
create function ripresa.flow_fold_counts(out o_folded int, out o_more boolean)
language plpgsql
as $$
declare
  v_queue text := (select s.fold_after from ripresa.flow_sweep as s where s.one);
  v_prev text;
  v_resume text;
  v_rq text;
  v_ra bigint;
  v_rq0 text;
  v_ra0 bigint;
  v_from bigint;
  v_last bigint;
  v_cut boolean;
  v_read int := 0;
  v_ids bigint[];
  v_sum bigint;
  v_n bigint;
  t record;
begin
  o_folded := 0;
  o_more := false;
  select s.fold_row_queue, s.fold_row_after into v_rq, v_ra from ripresa.flow_sweep as s where s.one;
  v_rq0 := v_rq;
  v_ra0 := v_ra;
  for i in 1 .. 100 loop
    v_prev := v_queue;
    select c.queue into v_queue from ripresa.flow_counts as c where c.queue > v_queue
    order by c.queue limit 1;
    if not found then
      v_queue := '';
      exit;
    end if;
    if (select count(*) from (select 1 from ripresa.flow_counts as c where c.queue = v_queue limit 2) as x) > 1 then
      v_from := case when v_queue = v_rq then v_ra else -9223372036854775808 end;
      v_ids := '{}';
      v_sum := 0;
      v_cut := false;
      for t in
        select c.id from ripresa.flow_counts as c where c.queue = v_queue and c.id > v_from
        order by c.queue, c.id limit 1000 - v_read + 1
      loop
        if v_read >= 1000 then
          -- The look-ahead: a row after the last examined.
          v_cut := true;
          exit;
        end if;
        v_read := v_read + 1;
        v_last := t.id;
        select c.n into v_n from ripresa.flow_counts as c where c.queue = v_queue and c.id = t.id
        for update skip locked;
        if found then
          v_ids := v_ids || t.id;
          v_sum := v_sum + v_n;
        end if;
      end loop;
      if cardinality(v_ids) > 1 then
        update ripresa.flow_counts as c set n = v_sum where c.queue = v_queue and c.id = v_ids[1];
        delete from ripresa.flow_counts as c where c.queue = v_queue and c.id = any (v_ids[2:]);
        o_folded := o_folded + cardinality(v_ids) - 1;
      end if;
      if v_cut then
        o_more := true;
        v_resume := v_prev;
        v_rq := v_queue;
        v_ra := v_last;
        exit;
      elsif v_rq = v_queue then
        -- A window that went on from the position reached the queue's last row: what it folded is a
        -- row beside the earlier windows' one, so the next call starts over at this queue and folds
        -- them together (o_more: tick due again now).
        v_rq := null;
        v_ra := null;
        o_more := true;
        v_resume := v_prev;
        exit;
      end if;
    end if;
  end loop;
  v_queue := coalesce(v_resume, v_queue);
  if v_rq is distinct from v_rq0 or v_ra is distinct from v_ra0 then
    update ripresa.flow_sweep as s set fold_row_queue = v_rq, fold_row_after = v_ra where s.one;
  end if;
  -- Written only when it moved, so an idle tick writes nothing here.
  update ripresa.flow_sweep as s set fold_after = v_queue where s.one and s.fold_after <> v_queue;
end $$;

-- Rate limits' path 1 (design section 3; 780_flow_rates.sql): the buckets whose held_due has come,
-- up to 100 a call in due order (held_due, id), round robin from the position the previous call
-- reached (flow_sweep.rates_due_after_*), wrapping once to the first: each a single unlocked index
-- entry after the position, then its shard 0 locked by id FOR NO KEY UPDATE SKIP LOCKED (a bucket a
-- claim is taking from waits for the next round), each admitting jointly up to its room, oldest
-- held first, and setting its next held_due (flow_rate_admit_work). Within p_work units of the flow
-- job's work allowance (Astra's R2-B1: tick_flow's batch, which the visit's admissions, moves and
-- releases and the slots' admission share): every task read, bucket used and row written is
-- charged; every bucket examined is charged at least 1, one another transaction holds exactly its
-- probe (Astra R3: never a scan past locked rows); and the position's write, once a call when it
-- moved, 1, held back throughout. So locked due buckets cost each round one unit apiece and never
-- keep path 1 from the buckets after them; a bucket the allowance cuts is due now, behind the
-- position, reached again after those due before it. o_work: what it charged; o_more when it
-- stopped for the allowance with due buckets left, which stay due. The fence time is read after
-- each lock.
create function ripresa.flow_rate_due_run(p_now timestamptz, p_work int,
  out o_admitted int, out o_work int, out o_more boolean)
language plpgsql
as $$
declare
  v_seen bigint[] := '{}';
  v_res record;
  b record;
  -- The position: the start, before every due bucket, is ('-infinity', least bigint).
  v_start_at timestamptz;
  v_start_id bigint;
  v_at timestamptz;
  v_id bigint;
  v_wrapped boolean := false;
  v_head timestamptz;
begin
  o_admitted := 0;
  o_work := 0;
  o_more := false;
  -- Nothing due: flow_rates_due's head, as before the position (the idle call reads nothing more),
  -- in the index's order (an existence test that every row matches may be planned as a sequential
  -- scan: Astra R4's plan guard).
  v_head := (select r.held_due from ripresa.flow_rates as r where r.held_due is not null order by r.held_due limit 1);
  if v_head is null or v_head > p_now then
    return;
  end if;
  select s.rates_due_after_at, s.rates_due_after_id into v_start_at, v_start_id from ripresa.flow_sweep as s where s.one;
  v_at := coalesce(v_start_at, '-infinity');
  v_id := coalesce(v_start_id, -9223372036854775808);
  -- At most 100 buckets examined, each once; a bucket seen again (round the wrap, or due again
  -- after this call cut it) is passed over, uncharged, at most once each.
  for i in 1 .. 201 loop
    exit when cardinality(v_seen) >= 100;
    -- A bucket costs at least its lock, its write and a task; and the position's write held back.
    if p_work - o_work < 4 then
      o_more := exists (select 1 from ripresa.flow_rates as r where r.held_due <= p_now and r.id <> all (v_seen));
      exit;
    end if;
    select r.id, r.queue, r.key, r.held_due into b from ripresa.flow_rates as r
    where r.held_due <= p_now and (r.held_due, r.id) > (v_at, v_id)
    order by r.held_due, r.id limit 1;
    if not found then
      -- The end of the due buckets: once round to the first.
      exit when v_wrapped or v_at = '-infinity';
      v_wrapped := true;
      v_at := '-infinity';
      v_id := -9223372036854775808;
      continue;
    end if;
    -- Wrapped, round to where this call began: the rest were examined this call.
    exit when v_wrapped and v_start_at is not null and (b.held_due, b.id) > (v_start_at, v_start_id);
    v_at := b.held_due;
    v_id := b.id;
    continue when b.id = any (v_seen);
    v_seen := v_seen || b.id;
    -- By its (id, shard) key; the due test as a filter on the version locked, kept from the index
    -- choice (PostgreSQL 18's skip scan otherwise probed flow_rates_due by id, reading more).
    perform 1 from ripresa.flow_rates as r where r.id = b.id and r.shard = 0 and (select r.held_due <= p_now)
    for no key update skip locked;
    if not found then
      -- Another transaction's (or no longer due): its probe.
      o_work := o_work + 1;
      continue;
    end if;
    select * into v_res from ripresa.flow_rate_admit_work(b.queue, b.key, ripresa.fence_now(),
      p_work - o_work - 1, p_work - o_work - 1);
    o_admitted := o_admitted + v_res.o_admitted;
    o_work := o_work + greatest(v_res.o_work, 1);
    if v_res.o_capped then
      o_more := true;
      exit;
    end if;
  end loop;
  -- The position, written only when it moved (NULL: the start), and charged.
  if v_at = '-infinity' then
    v_at := null;
    v_id := null;
  end if;
  if v_at is distinct from v_start_at or v_id is distinct from v_start_id then
    update ripresa.flow_sweep as s set rates_due_after_at = v_at, rates_due_after_id = v_id where s.one;
    o_work := o_work + 1;
  end if;
end $$;

-- The earliest held_due of the rate buckets, one probe of flow_rates_due's head: a rate hold has a
-- due time, which tick's next_due_at folds (design section 3, path 1). PL/pgSQL: flow_rates is
-- created after this file (780_flow_rates.sql).
create function ripresa.flow_rate_next_due() returns timestamptz
language plpgsql stable
as $$
begin
  return (select r.held_due from ripresa.flow_rates as r where r.held_due is not null order by r.held_due limit 1);
end $$;

-- Rate limits' removal (design section 3, "Removing a rate"; 780_flow_rates.sql): the buckets of
-- the queues put_queue removed a rate of (flow_rates_retire), retired by flow_rate_retire, up to 100
-- queues examined a call, round robin from the queue after the last one the previous call examined
-- (flow_sweep.rates_retire_after, Astra6's fairness finding: a queue whose buckets are busy costs
-- its lock probes once a round, never every call ahead of the rest), and 100 key buckets a queue
-- from where that queue's walk stopped, within p_work units
-- of the flow job's work allowance (Astra's R2-B1): a queue's row costs 1 to probe (read without a
-- lock, then locked by its key; one another transaction holds is passed over, charged) and 1 to
-- update or delete, a bucket's retirement its shards locked and deleted, its release's work and its
-- release position's write and delete, and none is begun with less than 19 left (8 shards locked, 8
-- deleted, a task, its position written and deleted); the round robin's cursor, written once a call
-- when it moved, costs 1, held back from the rest (Astra R3: every row written is charged). So
-- markers other transactions hold cost a call one charged probe each, at most 100, and never keep
-- the ones after them waiting (Astra R4: a LIMIT 1 ... SKIP LOCKED scan for the first lockable one
-- read past every locked one, uncharged, every call). Each queue's row is
-- locked FOR UPDATE SKIP LOCKED before the queue's settings are read (Astra's R2-B2): a removal
-- that committed before the lock is in the settings read after it, and one that hasn't committed
-- either holds the row (the job passes it over this call) or writes it only after this job commits
-- (put_queue writes it every time: 755_flow_claim.sql), so a row deleted here never hides a later
-- removal, and under REPEATABLE READ a row written since the snapshot raises 40001 at the lock. A
-- queue is forgotten once no bucket of a removed rate is left (a rate set again keeps its buckets).
-- o_more when the allowance ran out with a queue left that this call didn't examine.
create function ripresa.flow_rate_retire_run(p_work int,
  out o_released int, out o_retired int, out o_work int, out o_more boolean)
language plpgsql
as $$
declare
  v_at timestamptz;
  v_queue ripresa.queues;
  v_start text;
  v_last text;
  v_first text;
  v_wrapped boolean := false;
  v_after text;
  v_cand text;
  v_key text;
  v_n int;
  v_res record;
  m record;
begin
  o_released := 0;
  o_retired := 0;
  o_work := 0;
  o_more := false;
  -- The index's head, in its order: an existence test with every row matching would let the planner
  -- pick a sequential scan (Astra R4's plan guard).
  if (select x.queue from ripresa.flow_rates_retire as x order by x.queue limit 1) is null then
    return;
  end if;
  v_at := ripresa.fence_now();
  v_start := (select s.rates_retire_after from ripresa.flow_sweep as s where s.one);
  v_last := v_start;
  for i in 1 .. 100 loop
    -- A queue's row and its own bucket's retirement, and the cursor's write held back.
    if p_work - o_work < 22 then
      -- A queue this call didn't examine: after the last one, up to where the call started once
      -- wrapped.
      o_more := o_more or case when v_wrapped
        then exists (select 1 from ripresa.flow_rates_retire as x where x.queue > v_last and x.queue <= v_start)
        else exists (select 1 from ripresa.flow_rates_retire as x where x.queue > v_last)
          or exists (select 1 from ripresa.flow_rates_retire as x where x.queue > '' and x.queue <= v_start) end;
      exit;
    end if;
    -- The next queue, read without a lock: one index probe, whoever holds it.
    v_cand := (select x.queue from ripresa.flow_rates_retire as x where x.queue > v_last
               order by x.queue limit 1);
    if v_cand is null then
      -- The end of the table: once round to the start, up to where this call started (the queues
      -- after it were examined before the wrap).
      exit when v_wrapped or v_start = '';
      v_wrapped := true;
      v_last := '';
      v_cand := (select x.queue from ripresa.flow_rates_retire as x where x.queue > ''
                 order by x.queue limit 1);
      exit when v_cand is null;
    end if;
    -- Before round 5 this stopped at the first queue examined after the wrap when none was before
    -- it, so a call that started at the table's end examined one queue.
    exit when v_wrapped and v_cand > v_start;
    v_first := coalesce(v_first, v_cand);
    v_last := v_cand;
    -- Its lock, by key, without waiting: charged whether or not another transaction holds it (then
    -- it is passed over this call, and the cursor goes past it).
    o_work := o_work + 1;
    select x.queue, x.after_key into m from ripresa.flow_rates_retire as x where x.queue = v_cand
    for update skip locked;
    continue when not found;
    -- Its update or delete.
    o_work := o_work + 1;
    -- The settings as committed after the row's lock.
    select * into v_queue from ripresa.queues as q where q.name = m.queue;
    if v_queue.rate_limit is null then
      select * into v_res from ripresa.flow_rate_retire(m.queue, '', v_at, p_work - o_work - 1);
      o_released := o_released + v_res.o_released;
      o_retired := o_retired + (v_res.o_state = 'deleted')::int;
      o_work := o_work + v_res.o_work;
      o_more := o_more or v_res.o_capped;
    end if;
    v_after := m.after_key;
    if v_queue.rate_limit_per_key is null then
      v_n := 0;
      loop
        if p_work - o_work < 20 then
          o_more := o_more or exists (select 1 from ripresa.flow_rates as r
                                      where r.queue = m.queue and r.key > v_after and r.shard = 0);
          exit;
        end if;
        exit when v_n >= 100;
        select r.key into v_key from ripresa.flow_rates as r
        where r.queue = m.queue and r.key > v_after and r.shard = 0 order by r.key limit 1;
        if not found then
          v_after := '';
          exit;
        end if;
        select * into v_res from ripresa.flow_rate_retire(m.queue, v_key, v_at, p_work - o_work - 1);
        o_released := o_released + v_res.o_released;
        o_retired := o_retired + (v_res.o_state = 'deleted')::int;
        o_work := o_work + v_res.o_work;
        o_more := o_more or v_res.o_capped;
        v_after := v_key;
        v_n := v_n + 1;
      end loop;
    end if;
    if (v_queue.rate_limit is null and exists (select 1 from ripresa.flow_rates as r
                                                where r.queue = m.queue and r.key = '' and r.shard = 0))
       or (v_queue.rate_limit_per_key is null and exists (select 1 from ripresa.flow_rates as r
                                                          where r.queue = m.queue and r.key > '' and r.shard = 0)) then
      update ripresa.flow_rates_retire as x set after_key = v_after where x.queue = m.queue and x.after_key <> v_after;
    else
      delete from ripresa.flow_rates_retire as x where x.queue = m.queue;
    end if;
  end loop;
  -- Written only when a queue was examined and it moved, and charged (held back above); the next
  -- call begins after the last queue this one examined, begun or passed over (another
  -- transaction's). A call that examined none, or came round to where it started, writes nothing.
  if v_first is not null and v_last is distinct from v_start then
    update ripresa.flow_sweep as s set rates_retire_after = v_last where s.one;
    o_work := o_work + 1;
  end if;
end $$;

-- Every statement probes by id or an index head, on generic plans (contract section 8, rule g).
create function ripresa.tick_flow(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
set plan_cache_mode = force_generic_plan
as $$
declare
  v_run ripresa.tick_run := ripresa.tick_start(40, 'flow', p_subxacts, true, p_now, '{"admitted": 0}');
  v_items ripresa.tick_item[];
  v_ids uuid[];
  v_after bigint;
  v_key bigint;
  v_room int;
  v_clear boolean := ripresa.tick_deferred_next(40) is null;
  v_pass int := 0;
  v_done boolean := false;
  v_swept int;
  v_count record;
  v_fold record;
  v_visits int := 0;
  v_paid int;
  v_active boolean;
  v_rates record;
  v_bucket record;
  v_rated boolean;
  v_retire record;
  -- The work allowance left in this batch (Astra's R2-B1): 500 units a batch, rule (f)'s bound,
  -- shared by the rate buckets' admissions, moves and releases (paths 1 and 3, charged as
  -- 780_flow_rates.sql's _work functions say) and the held tasks the visit takes for the slots'
  -- admission. The first batch is path 1's and the visit's first pass; each later pass is a new
  -- batch after a check of the time budget, and the retirement of removed rates a batch of its own
  -- while the budget lasts, else what the last batch left. Every pass also holds back 1 for the
  -- visit cursor's write (flow_sweep.after_key, written once a call after the last pass when it
  -- moved), before it selects anything, so the batch that ends the call has it whatever the passes
  -- spent (round 7, bg32's ledger: two late holds' ids in one batch wrote 499 tasks, the window's
  -- position and the cursor, 501).
  -- No path starves another (Astra6's progress finding, contract section 8(d)): in every batch,
  -- however spent the time budget, path 1 gets at most 500 - 100 - v_hold - v_shold - v_dhold,
  -- the visit at least 100 (its cursor's unit among them), the retirement, while a removal waits,
  -- v_hold = 100 held back for it, the sweep of the release positions, while one is left,
  -- v_shold = 4 (round 7), and the deferred rows due again (pass 0), while one is, v_dhold, at
  -- most 50 (up to 250 for the first part of a halving the budget cut short, round 9), which
  -- pass 0 then has with whatever path 1 left beyond the visit's 100 (round 8:
  -- each deferred task costs its transition and its deferral's delete), so each makes
  -- progress every call (the largest single step, a task under two 8-shard buckets, costs 35,
  -- and a removal's first step at most 38). Within each path the order is fair: path 1 takes the
  -- buckets in due order and one its allowance cut is due again at the call's time, behind those
  -- waiting; the visit goes on from its cursor and leaves path 1's buckets to it; the retirement
  -- goes round its queues from its own cursor.
  v_left int;
  v_hold int;
  v_first boolean;
  v_n int;
  v_work record;
  v_win record;
  v_pos record;
  v_shold int;
  v_spent boolean;
  -- Pass 0 (round 8): the deferred rows due, counted up to one more than a batch can take; the
  -- units held back for them from path 1; how many pass 0 asks for; whether it left some due.
  v_due int := 0;
  v_dhold int := 0;
  v_dlim int := 0;
  v_dmore boolean := false;
  v_stale uuid[];
  v_locked uuid[];
  -- Round 9: the job's halving the budget cut short (tick_bisections), and whether pass 0's batch
  -- goes on with it; the slice its work allowance paid for (v_plo..v_phi), the next slice, the
  -- rows a slice is cut to, why the batch stops and the halving's rows it leaves.
  v_kids uuid[];
  v_khalf boolean := false;
  v_plo int;
  v_phi int;
  v_lo int;
  v_hi int;
  v_a int;
  v_stop text;
  v_rest uuid[];
  -- The retirement's allowance (round 8).
  v_rwork int;
begin
  if not ripresa.tick_lock(40) then
    return ripresa.tick_skipped(least(ripresa.tick_deferred_next(40), ripresa.flow_rate_next_due()));
  end if;
  -- Read without a lock: tick_lock(40) serialises the job, and a row lock would take a transaction
  -- id and write WAL on every call, idle or not (review N4). The cursors are written only when
  -- they move.
  select s.after_key, s.active into v_after, v_active from ripresa.flow_sweep as s where s.one;
  -- An installation without flow control: nothing to pay, admit, sweep, count or fold. One that
  -- never had a flow setting is told by the row just read; one whose settings were all removed by
  -- no limit, no removed limit's rows, no admission count or pass, no removed rate's buckets to
  -- retire, no held task and no release position, seven probes of an index head each (limit ids
  -- are positive, every held task has held_by): held tasks of a limit forgotten since keep the job
  -- running, and so does a release position until the sweep of them deletes it (round 7: a
  -- position whose id's last held task left another way stayed, the job idle). Either way with no
  -- deferred row. Rate buckets holding nothing don't keep it running: nothing is due. The count and
  -- pass probes read their primary key's head in order (round 10: the `exists … >= ''` forms were
  -- planned as Seq Scans over 2,000 count rows, though reading one).
  if v_clear and (not v_active or (
         not exists (select 1 from ripresa.flow_keys as k where k.id > -1)
     and not exists (select 1 from ripresa.flow_removed as r where r.key_id > -1)
     and (select x.queue from ripresa.flow_rates_retire as x order by x.queue limit 1) is null
     and (select c.queue from ripresa.flow_counts as c order by c.queue limit 1) is null
     and (select f.queue from ripresa.flow_establish as f order by f.queue limit 1) is null
     and not exists (select 1 from ripresa.tasks as t where t.state = 'held' and t.held_by > -1)
     and (select p.held_by from ripresa.flow_rates_release as p order by p.held_by limit 1) is null)) then
    return ripresa.tick_report(v_run, null, jsonb_build_object('paid', 0, 'swept', 0, 'counted', 0,
      'established', 0, 'counts_folded', 0, 'rates_released', 0, 'rates_retired', 0));
  end if;
  -- Debts first, so the visit doesn't take a token beside one for room.
  -- 1,000 units: each row examined 1, a debt paid 2 (its token and its owed row), so as before at
  -- most 500 debts and 1,000 rows deleted a call (round 10).
  v_paid := ripresa.flow_pay_debts(1000);
  -- The rate buckets due (path 1), before the visit, in the first batch, whose allowance the
  -- visit's first pass then has what is left of, less what is held back for the retirement and the
  -- sweep of the release positions.
  v_hold := case when (select x.queue from ripresa.flow_rates_retire as x order by x.queue limit 1) is not null
    then 100 else 0 end;
  -- While a release position is left (its index's head), 4 held back for its sweep: a position
  -- examined, tested and deleted, and the sweep's cursor (round 7).
  v_shold := case when (select p.held_by from ripresa.flow_rates_release as p order by p.held_by limit 1) is not null
    then 4 else 0 end;
  -- While deferred rows are due again (an index range of at most 251 entries, those of this job,
  -- whose lock serializes every writer of them), what pass 0 needs for one of them and for the
  -- halving's bookkeeping, up to 50, held back from path 1 (round 8), so the deferred rows progress
  -- every call however much is due; nothing while none is due.
  -- While the job has a halving the budget cut short (tick_bisections, one row by its key) whose
  -- rows are all due and held (each deferral and task probed by its key, rule g), pass 0's batch is
  -- that halving alone, all its rows (up to a batch, 499): tick_batch goes on with a halving only
  -- when the batch holds every row of it (rule d; round 8 cut one of 498 to 124, and tick_batch
  -- dropped it). Selecting them writes nothing; what the batch commits is what it runs, charged
  -- slice by slice (below), and it runs its first part first, the left half, so that is what is held
  -- back: 2 a row and the 2 of the bookkeeping, up to 250 (path 1 keeping at least 46, more than its
  -- largest step). A larger first part runs as far as the allowance goes, and the rest stays the
  -- halving (round 9).
  if not v_clear then
    v_due := (select count(*)::int from (select 1 from ripresa.tick_deferrals as d
              where d.job::int = 40 and d.until <= p_now order by d.until limit 251) as x);
    if v_due > 0 then
      v_kids := (select b.ids from ripresa.tick_bisections as b where b.job = 40);
      v_khalf := coalesce(cardinality(v_kids) > 0 and cardinality(v_kids) = (
        select count(*)::int from unnest(v_kids) as k(id)
        where (select d.until from ripresa.tick_deferrals as d where d.job = 40 and d.task_id = k.id) <= p_now
          and (select t.state from ripresa.tasks as t where t.id = k.id) = 'held'), false);
      v_dhold := case when v_khalf then least(250, 2 * ((cardinality(v_kids) + 1) / 2) + 2)
                      else least(50, 2 * v_due + 2) end;
    end if;
  end if;
  select * into v_rates from ripresa.flow_rate_due_run(p_now, 500 - 100 - v_hold - v_shold - v_dhold);
  v_left := 500 - v_hold - v_shold - v_rates.o_work - 1;
  v_run.counts := ripresa.tick_add_counts(v_run.counts, jsonb_build_object('admitted', v_rates.o_admitted));
  loop
    if v_pass = 0 and v_khalf then
      -- The halving's rows, each locked by its id with its state on the version locked (rule g:
      -- beside t.id = any, a filter the planner can match against tasks_listed's or tasks_held's
      -- predicate makes that index a candidate, which statistics taken early cost as empty, and its
      -- scan walks every held task's entry). All of them taken: none is gone (a task this
      -- transaction locks can't be deleted) and none another transaction holds, so nothing is
      -- written here. Else pass 0 takes its deferred rows as below, the halving among them.
      v_ids := v_kids;
      v_items := array(select row(t.run_at, t.id, null)::ripresa.tick_item from ripresa.tasks as t
                       where t.id = any (v_ids) and (select t.state = 'held') order by t.id for no key update skip locked);
      v_khalf := cardinality(v_items) = cardinality(v_ids);
      if v_khalf then
        -- tick_batch's delete of the halving, and the write of what is left of it when the batch stops.
        v_left := v_left - 2;
        v_dmore := v_due > cardinality(v_ids);
        v_plo := 0;
        v_phi := -1;
      end if;
    end if;
    if v_pass = 0 and v_khalf then
      -- The halving's batch, taken above; its slices are paid as they run (below).
      null;
    elsif v_pass = 0 then
      -- The deferred rows due again share the first batch with path 1 and the visit (round 8: they
      -- took 500 tasks and 500 deferrals' deletes beside it, 1,000 writes). Each costs at most 2,
      -- charged before it is chosen: a task gone, its deferral's delete (tick_deferred_due's, which
      -- returns only the others); one taken, its transition or its quarantine, and its deferral's
      -- delete, or a failure's report and its deferral's update; one whose task, read without a
      -- lock, isn't held any more, its deferral's delete (below); one another transaction holds,
      -- its deferral's update (below). And 2 for the halving's bookkeeping (tick_batch deletes the
      -- job's halving, tick_next may write it). Pass 0 has what path 1 left less the visit's 99
      -- (its cursor's unit is held back already), at least v_dhold; asking for v_dlim,
      -- tick_deferred_due reads at most v_dlim deferrals, so v_dlim less what it returns bounds
      -- those of tasks gone.
      v_dlim := least(v_due, 250, greatest((v_left - 99 - 2) / 2, 0));
      v_dmore := v_due > v_dlim;
      v_ids := case when v_dlim > 0 then ripresa.tick_deferred_due(40, p_now, v_dlim) else '{}' end;
      v_items := array(select row(t.run_at, t.id, null)::ripresa.tick_item from ripresa.tasks as t
                       where t.id = any (v_ids) and (select t.state = 'held') order by t.id for no key update skip locked);
      -- One not taken whose task left 'held' another way (a cancellation, a claim's admission, a
      -- deadline) is done with: its deferral, the oldest due, would otherwise come first every call
      -- and keep the deferrals behind it waiting. Each task probed by its id (rule g). One another
      -- transaction holds, still held as committed, is tried again in a second, as tick_failed's
      -- 'locked' outcome: its deferral's update (1), so the rows another transaction holds don't
      -- take pass 0's share every call ahead of the ones behind them.
      v_stale := array(select k.id from unnest(v_ids) as k(id)
                       where k.id <> all (array(select i.id from unnest(v_items) as i))
                         and (select t.state from ripresa.tasks as t where t.id = k.id) is distinct from 'held');
      if cardinality(v_stale) > 0 then
        perform ripresa.tick_undefer(40, v_stale);
      end if;
      v_locked := array(select k.id from unnest(v_ids) as k(id)
                        where k.id <> all (array(select i.id from unnest(v_items) as i))
                          and k.id <> all (v_stale));
      if cardinality(v_locked) > 0 then
        perform ripresa.tick_defer(40, v_locked, p_now, 1000, false, 'locked', '55P03',
          'flow: the held task is locked by another transaction');
        -- Skipped as locked, and counted so (rule c), as tick_failed counts its 'locked' outcome.
        v_run.locked := v_run.locked + cardinality(v_locked);
      end if;
      -- Charged: v_dlim - (taken + stale + locked) + stale + locked + 2 taken + 2 <= 2 v_dlim + 2.
      v_left := v_left - (v_dlim - cardinality(v_ids)) - cardinality(v_stale) - cardinality(v_locked)
        - 2 * cardinality(v_items) - case when cardinality(v_items) > 0 then 2 else 0 end;
    else
      exit when v_done;
      if v_pass > 1 then
        if clock_timestamp() >= p_budget_end then
          v_run.more := true;
          exit;
        end if;
        v_left := 500 - v_hold - v_shold - 1;
      end if;
      -- The next limits that hold tasks, after the cursor, and up to what the allowance has left of
      -- their held tasks that fit: an index probe on tasks_held per limit, past the deferred rows,
      -- without waiting.
      v_items := '{}';
      v_first := true;
      loop
        -- The allowance spent: the next pass goes on from this limit.
        exit when v_left <= 0;
        select t.held_by into v_key from ripresa.tasks as t
        where t.state = 'held' and t.held_by > v_after order by t.held_by limit 1;
        if not found then
          v_after := -1;
          v_done := true;
          exit;
        end if;
        if exists (select 1 from ripresa.flow_keys as k where k.id = v_key) then
          -- Tokens minus owed rows minus admitted tasks: a limit past the payment's bound keeps
          -- its tokens beside its debts, which its next claims pay (review 3's V1).
          v_room := ripresa.flow_room(v_key, 500);
          -- Its held tasks up to the room, by the limit's charged, resumable frontier (round 10,
          -- flow_limit_window: the old `limit room ... skip locked` read past every locked task,
          -- uncharged): every task examined costs 1. Cut by the allowance as the pass's first limit
          -- with nothing taken (all it examined locked or deferred), it is passed over until the
          -- next round, its frontier kept; cut otherwise, the next pass or call goes on from it.
          if v_room > 0 then
            select * into v_win from ripresa.flow_limit_window(v_key, v_room, v_left, v_clear);
            v_left := v_left - v_win.o_work;
            v_items := v_items || v_win.o_items;
            exit when v_win.o_capped and (cardinality(v_win.o_items) > 0 or not v_first);
            if v_win.o_capped then
              v_after := v_key;
            end if;
          end if;
          v_room := 0;
        elsif exists (select 1 from ripresa.flow_rates as r where r.id = v_key and r.shard = 0) then
          -- A rate bucket (path 3, design section 3): its tasks are admitted by its own joint
          -- admission, here when it has no due time (a task held while the job cleared held_due:
          -- enqueue's unlocked hold), which also gives it one; one with a due time is path 1's,
          -- which takes the due buckets in due order (a hot bucket here would hold the cursor and
          -- starve the limits after it: Astra6's progress finding). One probe of flow_rates
          -- otherwise. Within the allowance left: one it cut after admitting has a due time now and
          -- is path 1's; one cut before any work (too little left) is where the next pass or call,
          -- whose first limit it then is, goes on.
          select r.queue, r.key, r.held_due into v_bucket from ripresa.flow_rates as r
          where r.id = v_key and r.shard = 0;
          if v_bucket.held_due is null then
            select * into v_work from ripresa.flow_rate_admit_work(v_bucket.queue, v_bucket.key,
              ripresa.fence_now(), v_left, v_left);
            v_left := v_left - v_work.o_work;
            v_run.counts := ripresa.tick_add_counts(v_run.counts, jsonb_build_object('admitted', v_work.o_admitted));
            if v_work.o_capped then
              if v_work.o_work > 0 then
                v_after := v_key;
              end if;
              exit;
            end if;
          end if;
          v_room := 0;
        else
          -- An id that names neither a limit nor a bucket: a removed limit, or a bucket a removal
          -- retired that a late hold names (enqueue read the old settings: design section 3,
          -- "Late holds"). Its tasks are released: under a queue with a rate by a removal's step 2
          -- (flow_rate_release_work: moved to a bucket still set, else ready), else made ready by
          -- this pass's batch, selected by flow_held_window; both within the allowance left, from
          -- the id's release position, every task examined charged (bg-25: the batch's old
          -- LIMIT ... SKIP LOCKED selection read past every locked task, uncharged): one cut is
          -- visited again by the next pass or call.
          select q.rate_limit is not null or q.rate_limit_per_key is not null into v_rated
          from ripresa.tasks as t join ripresa.queues as q on q.name = t.queue
          where t.state = 'held' and t.held_by = v_key limit 1;
          if v_rated then
            select * into v_work from ripresa.flow_rate_release_work(v_key, ripresa.fence_now(), v_left);
            v_left := v_left - v_work.o_work;
            v_run.counts := ripresa.tick_add_counts(v_run.counts, jsonb_build_object('admitted', v_work.o_released));
            -- Cut with tasks moved, or before it could move one with less than a whole pass's
            -- allowance: the next pass or call goes on from it, as its first limit. Cut with
            -- nothing moved as the first limit of a pass: every task it read is locked by another
            -- transaction, and it is passed over until the next round.
            exit when v_work.o_capped and (v_work.o_released > 0 or not v_first);
            if v_work.o_capped then
              v_after := v_key;
            end if;
            v_room := 0;
          else
            select * into v_win from ripresa.flow_held_window(v_key, v_left, v_clear);
            v_left := v_left - v_win.o_work;
            v_items := v_items || v_win.o_items;
            -- As the release's cut above: with tasks taken, or not the pass's first, the next pass
            -- or call goes on from it; with every task it examined passed over as the pass's first,
            -- passed over (its position kept) until the next round.
            exit when v_win.o_capped and (cardinality(v_win.o_items) > 0 or not v_first);
            if v_win.o_capped then
              v_after := v_key;
            end if;
            v_room := 0;
          end if;
        end if;
        -- A limit that spent what was left is visited again by the next pass.
        exit when v_left <= 0;
        v_after := v_key;
        v_first := false;
        -- At most 100 limits a call besides those that fill a batch, which the budget bounds: the
        -- next call goes on from here (review N1).
        v_visits := v_visits + 1;
        if v_visits >= 100 then
          v_done := true;
          exit;
        end if;
      end loop;
    end if;
    v_pass := v_pass + 1;
    continue when cardinality(v_items) = 0;
    -- An admission touches only the task row.
    v_run := ripresa.tick_batch(v_run, array(select i.id from unnest(v_items) as i),
      (select min(i.due) from unnest(v_items) as i), v_pass = 1);
    loop
      -- The halving's batch (round 9): each slice tick_batch or a cut planned is paid before it
      -- runs, 2 a row (its transition or quarantine and its deferral's delete, or a failure's report
      -- and its deferral's update), from what is left beyond the visit's 99; the halves of one that
      -- raises are paid already. One the allowance can't pay is cut to the rows it can, the rest a
      -- slice of its own. With none left, or no scopes for the next slice (tick_next's test), the
      -- batch stops as tick_next stops on scopes: what is left of the slice that raised last is the
      -- job's halving again when it is known to raise. Its rows keep their deferrals, all due now
      -- (tick_next's 'suspect' write of each would be one more write a row, unpaid), and the next
      -- call's pass 0 goes on with it. A stop on scopes ends the call's batches as tick_next's does;
      -- one on the allowance leaves the batch's rest to the visit.
      if v_khalf and cardinality(v_run.todo) > 0 then
        v_n := cardinality(v_run.todo);
        v_lo := v_run.todo[v_n - 1];
        v_hi := v_run.todo[v_n];
        v_stop := null;
        if v_run.used + (case when v_lo = v_hi and v_run.quarantines then 2 else 1 end) > v_run.budget then
          v_stop := 'scopes';
        elsif v_lo < v_plo or v_hi > v_phi then
          v_a := least(v_hi - v_lo + 1, greatest((v_left - 99) / 2, 0));
          if v_a = 0 then
            v_stop := 'work';
          else
            if v_a < v_hi - v_lo + 1 then
              v_run.todo := v_run.todo[1:v_n - 2] || array[v_lo + v_a, v_hi, v_lo, v_lo + v_a - 1];
            end if;
            v_left := v_left - 2 * v_a;
            v_plo := v_lo;
            v_phi := v_lo + v_a - 1;
          end if;
        end if;
        if v_stop is not null then
          if v_run.bad_lo is not null then
            v_rest := array(
              select v_run.ids[g]
              from generate_series(1, v_n / 2) as s(k)
              cross join lateral generate_series(v_run.todo[2 * s.k - 1], v_run.todo[2 * s.k]) as g
              where v_run.todo[2 * s.k - 1] >= v_run.bad_lo and v_run.todo[2 * s.k] <= v_run.bad_hi);
            v_run.deferred := v_run.deferred + cardinality(v_rest);
            if v_run.bad_known and cardinality(v_rest) > 0 then
              insert into ripresa.tick_bisections as b (job, ids) values (40, v_rest)
              on conflict (job) do update set ids = excluded.ids;
            end if;
          end if;
          v_run.todo := '{}';
          if v_stop = 'scopes' then
            v_run.more := true;
          else
            v_dmore := true;
          end if;
          exit;
        end if;
      end if;
      v_run := ripresa.tick_next(v_run);
      exit when v_run.lo is null;
      begin
        v_run := ripresa.tick_ok(v_run, jsonb_build_object('admitted',
          ripresa.flow_admit_rows(v_run.ids[v_run.lo:v_run.hi], v_run.at)));
      exception
        when serialization_failure or deadlock_detected then raise;
        when others then
          if ripresa.tick_error_kind(sqlstate) = 'fatal' then raise; end if;
          v_run := ripresa.tick_failed(v_run, sqlstate, sqlerrm);
      end;
    end loop;
    v_khalf := false;
    exit when v_run.more;
  end loop;
  -- The unit every pass held back.
  update ripresa.flow_sweep as s set after_key = v_after where s.one and s.after_key <> v_after;
  v_swept := ripresa.flow_sweep_removed(500);
  -- The retirement: a batch of its own while the time budget lasts, less the 4 held back for the
  -- sweep, else what the last batch left and what it held back. Then the sweep of the release
  -- positions whose ids hold no task any more (round 7), at most 100 positions examined and 301
  -- units (780_flow_rates.sql): a batch of its own when the budget still lasts after the
  -- retirement, the time read again between the two (round 8: read once before the retirement, a
  -- retirement that crossed the deadline was followed by a fresh 500), else what the retirement's
  -- batch left and the 4 held back for it, so the batch that ends the call stays within 500
  -- (bg32's ledger), and a position is examined every call however spent the budget.
  v_spent := clock_timestamp() >= p_budget_end;
  v_rwork := case when not v_spent then 500 - v_shold else greatest(v_left, 0) + v_hold end;
  select * into v_retire from ripresa.flow_rate_retire_run(v_rwork);
  v_spent := v_spent or clock_timestamp() >= p_budget_end;
  select * into v_pos from ripresa.flow_rates_release_sweep(
    case when not v_spent then 500 else greatest(v_rwork - v_retire.o_work, 0) + v_shold end);
  select * into v_count from ripresa.flow_establish_run();
  select * into v_fold from ripresa.flow_fold_counts();
  -- A pass left makes tick due again now, so the count reaches the backlog over the next ticks; a
  -- queue with count rows beyond a batch too, so the fold catches up with its producers.
  -- Rate buckets past their batch too, and release positions past the sweep's 100 that it is
  -- deleting.
  v_run.more := v_run.more or v_rates.o_more or v_retire.o_more or v_count.o_more or v_fold.o_more
    or v_pos.o_more or v_dmore;
  return ripresa.tick_report(v_run, least(ripresa.tick_deferred_next(40), ripresa.flow_rate_next_due()),
    jsonb_build_object('paid', v_paid, 'swept', v_swept, 'counted', v_count.o_counted,
                       'established', v_count.o_established, 'counts_folded', v_fold.o_folded,
                       'rates_released', v_retire.o_released, 'rates_retired', v_retire.o_retired));
end $$;
