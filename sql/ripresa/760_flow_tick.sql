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
  fold_after text not null default ''
);
insert into ripresa.flow_sweep default values;

-- flow's set-based statement for one slice: held tasks ready again (T21), at the fence time; those
-- of a limit that no longer exists wait for nothing.
create function ripresa.flow_admit_rows(p_ids uuid[], p_now timestamptz) returns int
language plpgsql
as $$
declare
  v_n int;
begin
  update ripresa.tasks as t set
    state = 'ready', run_at = p_now, entered_by = ripresa.entered_code('admit'), entered_at = p_now,
    held_by = (select k.id from ripresa.flow_keys as k where k.id = t.held_by)
  where t.id = any (p_ids) and t.state = 'held';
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
-- last one stopped, and reads at most p_max of their rows (the tokens and owed rows it deletes, the
-- holders it looks at), so removed limits whose holders are live are each visited once a round of
-- calls, not every call (review N1); a limit the budget ran out in after deleting some of its rows
-- is visited first next time. Returns the rows deleted.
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
begin
  for i in 1 .. 100 loop
    select r.key_id into v_key from ripresa.flow_removed as r where r.key_id > v_after
    order by r.key_id limit 1;
    if not found then
      v_after := -1;
      exit;
    end if;
    with d as (
      delete from ripresa.flow_free as f
      where f.ctid = any (array(select f2.ctid from ripresa.flow_free as f2 where f2.key_id = v_key
                                limit v_left for update skip locked))
      returning 1)
    select count(*) into v_d from d;
    v_left := v_left - v_d;
    with d as (
      delete from ripresa.flow_owed as o
      where o.ctid = any (array(select o2.ctid from ripresa.flow_owed as o2 where o2.key_id = v_key
                                limit v_left for update skip locked))
      returning 1)
    select count(*) into v_k from d;
    v_left := v_left - v_k;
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
    end if;
    if v_left <= 0 then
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
-- N3). Visits at most 100 limits that owe a call, from where the last call stopped, and pays at
-- most p_max debts, locking no more tokens than a limit owes, all SKIP LOCKED, so it waits for
-- nothing. A limit owing with no token costs two index probes. Returns the debts paid.
create function ripresa.flow_pay_debts(p_max int) returns int
language plpgsql
as $$
declare
  v_after bigint := (select s.paid_after from ripresa.flow_sweep as s where s.one);
  v_key bigint;
  v_owed int;
  v_free tid[];
  v_k int;
  v_n int := 0;
begin
  for i in 1 .. 100 loop
    select o.key_id into v_key from ripresa.flow_owed as o where o.key_id > v_after
    order by o.key_id limit 1;
    if not found then
      v_after := -1;
      exit;
    end if;
    if exists (select 1 from ripresa.flow_free as f where f.key_id = v_key) then
      select count(*) into v_owed from (
        select 1 from ripresa.flow_owed as o where o.key_id = v_key limit p_max - v_n) as x;
      v_free := array(select f.ctid from ripresa.flow_free as f where f.key_id = v_key
                      limit v_owed for update skip locked);
      with d as (
        delete from ripresa.flow_owed as o
        where o.ctid = any (array(select o2.ctid from ripresa.flow_owed as o2 where o2.key_id = v_key
                                  limit cardinality(v_free) for update skip locked))
        returning 1)
      select count(*) into v_k from d;
      delete from ripresa.flow_free as f where f.ctid = any (v_free[1:v_k]);
      v_n := v_n + v_k;
      -- A limit the budget ran out in is visited first next time.
      exit when v_n >= p_max;
    end if;
    v_after := v_key;
  end loop;
  update ripresa.flow_sweep as s set paid_after = v_after where s.one and s.paid_after <> v_after;
  return v_n;
end $$;

-- Folds the outstanding-count rows of queues with several into one, taking only rows it can lock
-- at once: up to 100 queues a call, from where the last call stopped, and up to 1,000 rows a queue
-- (a producer under REPEATABLE READ or SERIALIZABLE adds a row a call: flow_count_add). A queue
-- whose batch was full may have more (review S1 of slice 4: producers can add rows faster than one
-- batch a tick): the next call starts at the first such queue, and o_more makes tick due again now
-- (rule e), so the fold keeps up with the producers and the rows admission sums stay about one
-- batch a queue. Returns the rows removed.
create function ripresa.flow_fold_counts(out o_folded int, out o_more boolean)
language plpgsql
as $$
declare
  v_queue text := (select s.fold_after from ripresa.flow_sweep as s where s.one);
  v_prev text;
  v_resume text;
  v_rows tid[];
  v_sum bigint;
begin
  o_folded := 0;
  o_more := false;
  for i in 1 .. 100 loop
    v_prev := v_queue;
    select c.queue into v_queue from ripresa.flow_counts as c where c.queue > v_queue
    order by c.queue limit 1;
    if not found then
      v_queue := '';
      exit;
    end if;
    if (select count(*) from (select 1 from ripresa.flow_counts as c where c.queue = v_queue limit 2) as x) > 1 then
      select array_agg(x.ctid), sum(x.n) into v_rows, v_sum from (
        select c.ctid, c.n from ripresa.flow_counts as c where c.queue = v_queue
        order by c.queue, c.id limit 1000 for update skip locked) as x;
      if cardinality(v_rows) > 1 then
        update ripresa.flow_counts as c set n = v_sum where c.ctid = v_rows[1];
        delete from ripresa.flow_counts as c where c.ctid = any (v_rows[2:]);
        o_folded := o_folded + cardinality(v_rows) - 1;
      end if;
      if cardinality(v_rows) >= 1000 and not o_more then
        o_more := true;
        v_resume := v_prev;
      end if;
    end if;
  end loop;
  v_queue := coalesce(v_resume, v_queue);
  -- Written only when it moved, so an idle tick writes nothing here.
  update ripresa.flow_sweep as s set fold_after = v_queue where s.one and s.fold_after <> v_queue;
end $$;

-- Rate limits' path 1 (design section 3; 780_flow_rates.sql): the buckets whose held_due has come,
-- up to 100 a call in due order, each shard 0 locked FOR NO KEY UPDATE SKIP LOCKED (a bucket a
-- claim is taking from waits for the next call), each admitting jointly up to its room, oldest
-- held first, and setting its next held_due (flow_rate_admit). At most p_max admissions a call, the
-- batch the slots' admission has too: o_more when it ran out with due buckets left, which stay due.
-- The fence time is read after the locks.
create function ripresa.flow_rate_due_run(p_now timestamptz, p_max int, out o_admitted int, out o_more boolean)
language plpgsql
as $$
declare
  v_ids bigint[];
  v_at timestamptz;
  b record;
begin
  o_admitted := 0;
  o_more := false;
  v_ids := array(select r.id from ripresa.flow_rates as r where r.held_due <= p_now
                 order by r.held_due limit 100 for no key update skip locked);
  if cardinality(v_ids) = 0 then
    return;
  end if;
  v_at := ripresa.fence_now();
  for i in 1 .. cardinality(v_ids) loop
    if o_admitted >= p_max then
      o_more := true;
      exit;
    end if;
    select r.queue, r.key into b from ripresa.flow_rates as r where r.id = v_ids[i] and r.shard = 0;
    o_admitted := o_admitted + ripresa.flow_rate_admit(b.queue, b.key, v_at, p_max - o_admitted);
  end loop;
  o_more := o_more or o_admitted >= p_max;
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
-- queues a call and 100 key buckets a queue from where the last call stopped, and up to p_max held
-- tasks released a call. A queue is forgotten once no bucket of a removed rate is left (a rate set
-- again keeps its buckets). o_more when the budget ran out.
create function ripresa.flow_rate_retire_run(p_max int, out o_released int, out o_retired int, out o_more boolean)
language plpgsql
as $$
declare
  v_at timestamptz;
  v_queue ripresa.queues;
  v_after text;
  v_key text;
  v_n int;
  v_res record;
  m record;
begin
  o_released := 0;
  o_retired := 0;
  o_more := false;
  if not exists (select 1 from ripresa.flow_rates_retire as x where x.queue >= '') then
    return;
  end if;
  v_at := ripresa.fence_now();
  for m in select x.queue, x.after_key from ripresa.flow_rates_retire as x order by x.queue limit 100 loop
    if o_released >= p_max then
      o_more := true;
      exit;
    end if;
    select * into v_queue from ripresa.queues as q where q.name = m.queue;
    if v_queue.rate_limit is null then
      select * into v_res from ripresa.flow_rate_retire(m.queue, '', v_at, p_max - o_released);
      o_released := o_released + v_res.o_released;
      o_retired := o_retired + (v_res.o_state = 'deleted')::int;
    end if;
    v_after := m.after_key;
    if v_queue.rate_limit_per_key is null then
      v_n := 0;
      loop
        if o_released >= p_max then
          o_more := true;
          exit;
        end if;
        exit when v_n >= 100;
        select r.key into v_key from ripresa.flow_rates as r
        where r.queue = m.queue and r.key > v_after and r.shard = 0 order by r.key limit 1;
        if not found then
          v_after := '';
          exit;
        end if;
        select * into v_res from ripresa.flow_rate_retire(m.queue, v_key, v_at, p_max - o_released);
        o_released := o_released + v_res.o_released;
        o_retired := o_retired + (v_res.o_state = 'deleted')::int;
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
  o_more := o_more or o_released >= p_max;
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
  -- retire and no held task, six probes of an index head each (limit ids are positive, every held
  -- task has held_by): held tasks of a limit forgotten since keep the job running. Either way with
  -- no deferred row. Rate buckets holding nothing don't keep it running: nothing is due.
  if v_clear and (not v_active or (
         not exists (select 1 from ripresa.flow_keys as k where k.id > -1)
     and not exists (select 1 from ripresa.flow_removed as r where r.key_id > -1)
     and not exists (select 1 from ripresa.flow_rates_retire as x where x.queue >= '')
     and not exists (select 1 from ripresa.flow_counts as c where c.queue >= '')
     and not exists (select 1 from ripresa.flow_establish as f where f.queue >= '')
     and not exists (select 1 from ripresa.tasks as t where t.state = 'held' and t.held_by > -1))) then
    return ripresa.tick_report(v_run, null, jsonb_build_object('paid', 0, 'swept', 0, 'counted', 0,
      'established', 0, 'counts_folded', 0, 'rates_released', 0, 'rates_retired', 0));
  end if;
  -- Debts first, so the visit doesn't take a token beside one for room.
  v_paid := ripresa.flow_pay_debts(500);
  -- The rate buckets due (path 1), before the visit.
  select * into v_rates from ripresa.flow_rate_due_run(p_now, 500);
  v_run.counts := ripresa.tick_add_counts(v_run.counts, jsonb_build_object('admitted', v_rates.o_admitted));
  loop
    if v_pass = 0 then
      v_ids := case when v_clear then '{}' else ripresa.tick_deferred_due(40, p_now, 500) end;
      v_items := array(select row(t.run_at, t.id, null)::ripresa.tick_item from ripresa.tasks as t
                       where t.id = any (v_ids) and t.state = 'held' order by t.id for no key update skip locked);
    else
      exit when v_done;
      if v_pass > 1 and clock_timestamp() >= p_budget_end then
        v_run.more := true;
        exit;
      end if;
      -- The next limits that hold tasks, after the cursor, and up to 500 of their held tasks that
      -- fit: an index probe on tasks_held per limit, past the deferred rows, without waiting.
      v_items := '{}';
      loop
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
        elsif exists (select 1 from ripresa.flow_rates as r where r.id = v_key and r.shard = 0) then
          -- A rate bucket (path 3, design section 3): its tasks are admitted by its own joint
          -- admission, here when it is due or has no due time (a task held while the job cleared
          -- held_due: enqueue's unlocked hold), which also gives it one; one due later waits for
          -- path 1. One probe of flow_rates otherwise.
          select r.queue, r.key, r.held_due into v_bucket from ripresa.flow_rates as r
          where r.id = v_key and r.shard = 0;
          if v_bucket.held_due is null or v_bucket.held_due <= p_now then
            v_run.counts := ripresa.tick_add_counts(v_run.counts, jsonb_build_object('admitted',
              ripresa.flow_rate_admit(v_bucket.queue, v_bucket.key, ripresa.fence_now(), 500)));
          end if;
          v_room := 0;
        else
          -- An id that names neither a limit nor a bucket: a removed limit, or a bucket a removal
          -- retired that a late hold names (enqueue read the old settings: design section 3,
          -- "Late holds"). Its tasks are released: under a queue with a rate by a removal's step 2
          -- (flow_rate_release: moved to a bucket still set, else ready), else all ready here.
          select q.rate_limit is not null or q.rate_limit_per_key is not null into v_rated
          from ripresa.tasks as t join ripresa.queues as q on q.name = t.queue
          where t.state = 'held' and t.held_by = v_key limit 1;
          if v_rated then
            v_run.counts := ripresa.tick_add_counts(v_run.counts, jsonb_build_object('admitted',
              ripresa.flow_rate_release(v_key, ripresa.fence_now(), 500)));
            v_room := 0;
          else
            v_room := 500;
          end if;
        end if;
        v_room := least(v_room, 500 - cardinality(v_items));
        if v_room > 0 then
          v_items := v_items || array(
            select row(h.run_at, h.id, null)::ripresa.tick_item from ripresa.tasks as h
            where h.state = 'held' and h.held_by = v_key
              and (v_clear or (select d.task_id from ripresa.tick_deferrals as d
                               where d.job = 40 and d.task_id = h.id) is null)
            order by h.claim_rank, h.run_at, h.id
            limit v_room
            for no key update skip locked);
        end if;
        exit when cardinality(v_items) >= 500;
        v_after := v_key;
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
    exit when v_run.more;
  end loop;
  update ripresa.flow_sweep as s set after_key = v_after where s.one and s.after_key <> v_after;
  v_swept := ripresa.flow_sweep_removed(500);
  select * into v_retire from ripresa.flow_rate_retire_run(500);
  select * into v_count from ripresa.flow_establish_run();
  select * into v_fold from ripresa.flow_fold_counts();
  -- A pass left makes tick due again now, so the count reaches the backlog over the next ticks; a
  -- queue with count rows beyond a batch too, so the fold catches up with its producers.
  -- Rate buckets past their batch too.
  v_run.more := v_run.more or v_rates.o_more or v_retire.o_more or v_count.o_more or v_fold.o_more;
  return ripresa.tick_report(v_run, least(ripresa.tick_deferred_next(40), ripresa.flow_rate_next_due()),
    jsonb_build_object('paid', v_paid, 'swept', v_swept, 'counted', v_count.o_counted,
                       'established', v_count.o_established, 'counts_folded', v_fold.o_folded,
                       'rates_released', v_retire.o_released, 'rates_retired', v_retire.o_retired));
end $$;
