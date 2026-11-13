-- tick jobs for E06 (contract section 8, and section "Waits, mailboxes and child workflows
-- (E06)"): job 10, waits, times out due waits; job 11, cascade, cancels what a final parent leaves
-- open and what a timed-out wait or continue_as_new abandoned. Both run on the hot path's runner
-- (400_tick.sql has the rules, 401_tick_run.sql the runner, 405_tick_promote.sql the template),
-- and tick (490_tick_api.sql) runs them after deadlines and before retention, each with the scopes
-- the jobs before it left:
-- (a) the runner charges every exception scope before it opens: one per slice, two for a single
--     row the job may quarantine; nothing else here opens one (maintenance_error is a plain insert);
-- (b) every handler re-raises 40001 and 40P01 and whatever tick_error_kind calls fatal;
-- (c) every row a statement writes is taken SKIP LOCKED first, the parent a cancelled child's
--     trigger writes included (child before parent), and the waits a transition deletes, its own
--     and its parent's (tick_lock_waits, 400_tick.sql), which another transaction can hold alone;
--     what can't be taken is passed over and stays due; a row is qualified by the version its lock
--     returns, never by another read of it in the statement, which keeps the statement's snapshot
--     where a lock at READ COMMITTED follows a committed update;
-- (d) the rows a job set aside (tick_deferrals, job 10 or 11) are passed over by its selectors and
--     taken first once due again; the cascade examines at most 33 queue entries and 25 abandoned
--     rows a batch, held or not, and its cursor (cascade_cursor) resumes past them, so held tasks
--     and owners never starve the rest;
-- (e) each reports when its next item falls due, deferred, held and skipped work included;
-- (f) a batch writes at most 300 rows, counting what the triggers write (a cancelled child's
--     parent, its wait and checkpoint, a parent wait the cancellation resolves, the slots it frees,
--     and its move to the finished tables, E17: tick_prefix, 400_tick.sql) and the job's
--     bookkeeping: the deferrals it deletes, a final parent's side row and flag (two rows), and the
--     cascade's cursor.
-- The one exception to (f) is a cancellation that resolves its parent's child wait: the child's
-- final transition and the resolution its trigger performs are one unit, which records up to 1,000
-- rows (a wait covers at most 1,000 tasks) and writes at most 1,022 in all (1,015 and the child's
-- move with its history kept pending: tick_prefix, 400_tick.sql); it runs alone in its
-- batch, which writes nothing else, the job's cursor and its deferral included (contract section
-- "Waits, mailboxes and child workflows (E06)"). A row that fails is no exception: the runner
-- halves its batch down to the row, whose handling runs alone and writes at most 4 rows (a running
-- task's quarantine: its attempt, lease and row, then a child's deferral; or an error row and a
-- deferral), never inside a batch's 300. Nor does an insert wait on another transaction's uncommitted insert or delete of the same key: every unique
-- key they write is a fresh uuidv7 (abandoned, maintenance_errors) or belongs to a task whose row
-- the batch holds, and every other writer of that key holds that row until it commits (a
-- checkpoint or a wait's records: the waiting task's row; a cancel_queue entry: the queued task's
-- parent, the owner of the abandoned row it comes from).
-- (g) Every statement reaches a set of rows by their keys on PostgreSQL 15 to 18, whatever the
--     statistics say: it reads them in key order (ORDER BY the key, an order no other index gives
--     without the sort tick disables), or it probes each key from unnest() through a lateral
--     subquery the planner can't flatten (OFFSET 0, or LIMIT 1 to ask whether a row exists), with
--     every other filter outside the probe; whether a row is set aside is a scalar subquery on
--     tick_deferrals' key, which the planner never hashes. Left to the planner, = any (array), a
--     join or an EXISTS can read a whole small partial index (tasks_cascade), a range of another
--     (waits_deadline), all of a job's deferrals, or a whole table through a merge join: 15 and 16
--     cost a btree scan with = any (array) per element, 17 and 18 match the array against a later
--     column of an index, and 18 hashes an EXISTS it can't turn into a join over a sequential scan,
--     since a disabled scan no longer costs more there.

-- Times out the due waits of tasks the caller holds, set-based: {"outcome": "timeout"} as the
-- checkpoint, the task woken (T11), and a child wait's unfinished children handed to the cascade
-- as one abandoned row unless it asked to keep them. p_now is the fence time read after the
-- batch's locks. A new statement, so it sees each wait as it is now: one a send resolved before the
-- lock was granted is gone. A row's outcome depends on that row alone. Returns how many it resolved.
create function ripresa.time_out_waits(p_ids uuid[], p_now timestamptz) returns int
language plpgsql
as $$
declare
  v_count int;
begin
  -- Each wait probed by its task (rule g), its deadline checked outside the probe: waits_deadline's
  -- range would read every due wait.
  with resolved as (
    delete from ripresa.waits as w
    where w.task_id = any (array(
      select k.id from unnest(p_ids) as k(id)
      cross join lateral (select w.deadline_at, t.state from ripresa.waits as w
                          join ripresa.tasks as t on t.id = w.task_id
                          where w.task_id = k.id offset 0) as d
      where d.state = 'waiting' and d.deadline_at <= p_now))
    returning w.*
  ), stored as (
    insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at, written_by)
    select r.task_id, r.seq, r.kind, r.name, '{"outcome": "timeout"}', r.epoch, p_now, 'resolver'
    from resolved as r
  ), abandoned as (
    insert into ripresa.abandoned (id, owner_id, children, queued_at)
    select ripresa.uuidv7(), r.task_id, r.children, p_now
    from resolved as r
    where r.kind = 'wait' and r.cancel_on_timeout
  )
  update ripresa.tasks as t set state = 'ready', run_at = p_now,
    entered_by = ripresa.entered_code('wake'), entered_at = p_now
  from resolved as r
  where t.id = r.task_id;
  get diagnostics v_count = row_count;
  -- A wait whose task left waiting without it (none should exist) is dropped.
  delete from ripresa.waits as w
  where w.task_id = any (array(
    select k.id from unnest(p_ids) as k(id)
    cross join lateral (select t.state from ripresa.tasks as t where t.id = k.id offset 0) as t
    where t.state <> 'waiting'));
  return v_count;
end $$;

-- When the waits job's next item falls due: the head of waits_deadline past the rows it deferred,
-- or the earliest of those.
create function ripresa.waits_next_due(p_now timestamptz, p_clear boolean default false) returns timestamptz
language plpgsql stable
as $$
begin
  return least(
    (select w.deadline_at from ripresa.waits as w
     where w.deadline_at is not null
       and (p_clear or (select d.task_id from ripresa.tick_deferrals as d where d.job = 10 and d.task_id = w.task_id) is null)
     order by w.deadline_at, w.task_id limit 1),
    case when not p_clear then ripresa.tick_deferred_next(10) end);
end $$;

-- Job 10, waits (405_tick_promote.sql is the template). Due waits come from waits_deadline in
-- deadline order, locked through their task rows (the lock protocol of 500_waits.sql), at most 100
-- a batch, admitted by the rows they'll write, 300 at most: three a timeout (the wait, its task,
-- its checkpoint), a fourth for a child wait's abandoned row, which the cascade expands later
-- however many children it names, and in the batch of rows it deferred one more each, its
-- deferral's delete (rule f). Waking a task never finishes it, so no parent is written: the one
-- related row to take is the wait itself, which a lock on its task doesn't cover (rule c).
create function ripresa.tick_waits(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
-- Every statement probes by key or an index head (rule g): generic plans, so an idle call doesn't
-- plan its statements afresh (E09 round 4).
set plan_cache_mode = force_generic_plan
as $$
declare
  v_run ripresa.tick_run := ripresa.tick_start(10, 'waits', p_subxacts, true, p_now, '{"resolved": 0}');
  v_items ripresa.tick_item[];
  v_ids uuid[];
  v_after_due timestamptz := '-infinity';
  v_after_id uuid := '00000000-0000-0000-0000-000000000000';
  v_clear boolean := ripresa.tick_deferred_next(10) is null;
  v_pass int := 0;
  v_next timestamptz;
  v_item ripresa.tick_item;
  v_held uuid[];
  v_sel int;
  v_rows int;
  v_n int;
begin
  if not ripresa.tick_lock(10) then
    return ripresa.tick_skipped(ripresa.waits_next_due(p_now));
  end if;
  -- Nothing due and nothing set aside: the probe is the report (an idle tick stays cheap).
  if v_clear then
    v_next := ripresa.waits_next_due(p_now, true);
    if v_next is null or v_next > p_now then
      return ripresa.tick_report(v_run, v_next, null);
    end if;
  end if;
  loop
    if v_pass = 0 then
      -- First, the rows it deferred that are due again (rule d).
      v_ids := case when v_clear then '{}' else ripresa.tick_deferred_due(10, p_now, 100) end;
      v_items := array(select row(coalesce(w.deadline_at, p_now), t.id,
                                  case when w.kind = 'wait' and w.cancel_on_timeout then '4' else '3' end)::ripresa.tick_item
                       from ripresa.tasks as t
                       left join lateral (select w.deadline_at, w.kind, w.cancel_on_timeout from ripresa.waits as w
                                          where w.task_id = t.id offset 0) as w on true
                       where t.id = any (v_ids) order by t.id for no key update of t skip locked);
    else
      if v_pass > 1 and clock_timestamp() >= p_budget_end then
        v_run.more := true;
        exit;
      end if;
      v_items := array(
        select row(w.deadline_at, w.task_id,
                   case when w.kind = 'wait' and w.cancel_on_timeout then '4' else '3' end)::ripresa.tick_item
        from ripresa.waits as w join ripresa.tasks as t on t.id = w.task_id
        where w.deadline_at <= p_now
          and (w.deadline_at, w.task_id) > (v_after_due, v_after_id)
          and (v_clear or (select d.task_id from ripresa.tick_deferrals as d
                           where d.job = 10 and d.task_id = w.task_id) is null)
        order by w.deadline_at, w.task_id
        limit 100
        for no key update of t skip locked);
      exit when cardinality(v_items) = 0;
    end if;
    -- Their waits too, without waiting (rule c): one another transaction holds stays due, passed
    -- over until the next tick. Then what each held one's timeout writes, from its wait as held: the
    -- selector read the waits from its snapshot, and at READ COMMITTED its lock on a task follows a
    -- committed update, after which the task may wait on another wait (a child wait handing its
    -- children to the cascade writes a row more). Each wait probed by its task (rule g).
    v_sel := cardinality(v_items);
    v_held := ripresa.tick_lock_waits(array(select i.id from unnest(v_items) as i), false);
    v_items := array(select row(i.due, i.id, case when i.id = any (v_held) and w.task_id is not null
                                                    then case when w.kind = 'wait' and w.cancel_on_timeout then '4' else '3' end
                                                    else i.key end)::ripresa.tick_item
                     from unnest(v_items) with ordinality as i(due, id, key, n)
                     left join lateral (select w.task_id, w.kind, w.cancel_on_timeout from ripresa.waits as w
                                        where w.task_id = i.id offset 0) as w on true
                     order by i.n);
    -- The prefix within 300 rows, by what each timeout writes (its key) and, for a row it deferred,
    -- its deferral's delete; the rest, which this transaction holds now, starts the next batch.
    v_rows := 0;
    v_n := 0;
    foreach v_item in array v_items loop
      exit when v_rows + v_item.key::int + case when v_pass = 0 then 1 else 0 end > 300;
      v_rows := v_rows + v_item.key::int + case when v_pass = 0 then 1 else 0 end;
      v_n := v_n + 1;
    end loop;
    v_items := v_items[1:v_n];
    if v_pass > 0 and v_n > 0 then
      v_after_due := (v_items[v_n]).due;
      v_after_id := (v_items[v_n]).id;
    end if;
    v_pass := v_pass + 1;
    continue when cardinality(v_items) = 0;
    v_run := ripresa.tick_batch(v_run, array(select i.id from unnest(v_items) with ordinality as i(due, id, key, n)
                                             where i.id = any (v_held) order by i.n),
      (select min(i.due) from unnest(v_items) as i), v_pass = 1);
    v_run.locked := v_run.locked + cardinality(v_items) - cardinality(v_run.ids);
    loop
      v_run := ripresa.tick_next(v_run);
      exit when v_run.lo is null;
      begin
        v_run := ripresa.tick_ok(v_run, jsonb_build_object('resolved',
          ripresa.time_out_waits(v_run.ids[v_run.lo:v_run.hi], v_run.at)));
      exception
        when serialization_failure or deadlock_detected then raise;
        when others then
          if ripresa.tick_error_kind(sqlstate) = 'fatal' then raise; end if;
          v_run := ripresa.tick_failed(v_run, sqlstate, sqlerrm);
      end;
    end loop;
    exit when v_run.more or (v_pass > 1 and v_sel < 100 and v_n = v_sel);
  end loop;
  return ripresa.tick_report(v_run, ripresa.waits_next_due(p_now, v_clear and v_run.deferred + v_run.locked = 0), null);
end $$;

-- Where the cascade's sweeps of cancel_queue (task id order) and abandoned ((queued_at, id) order)
-- resume: past every row they examined since they last started over. One row, written only by the
-- cascade under its advisory lock.
create table ripresa.cascade_cursor (
  one boolean primary key default true check (one),
  queue_after uuid not null default '00000000-0000-0000-0000-000000000000',
  abandoned_at timestamptz not null default '-infinity',
  abandoned_id uuid not null default '00000000-0000-0000-0000-000000000000'
);
insert into ripresa.cascade_cursor (one) values (true);

-- Cancels the tasks in p_ids, which the caller holds with their parents (rule c); p_reasons[i] is
-- the reason for p_ids[i]. A running one is asked to cancel through request_cancel (contract
-- section 8: the only writer of a request), with p_now, the fence time read after the locks: its
-- lease holder stops at its next renewal, and tick enforces it one lease later. The others that
-- aren't final are cancelled at once (T14), with the error {"type": "cancelled", "reason",
-- "message"} and no request, which nothing reads on a final task. A waiting one's wait resolves as
-- cancelled, and each final transition writes the task's parent (the trigger in 500_waits.sql). A
-- row's outcome depends on that row alone. Returns {cancelled, cancel_requested}.
create function ripresa.cancel_tasks(p_ids uuid[], p_reasons text[], p_now timestamptz) returns jsonb
language plpgsql
as $$
declare
  v_requested int;
  v_cancelled int;
begin
  perform ripresa.request_cancel(t.id, p_now)
  from ripresa.tasks as t
  where t.id = any (p_ids) and t.state = 'running' and not t.cancel_requested;
  get diagnostics v_requested = row_count;
  -- Probes by id, whatever the planner thinks of a join with the arrays.
  update ripresa.tasks as t set
    state = 'cancelled', finished_at = p_now, entered_by = ripresa.entered_code('cancel'), entered_at = p_now,
    rate_admitted = false,
    expire_at = ripresa.add_ms(p_now, (select q.retention_ms from ripresa.queues as q where q.name = t.queue)),
    error = jsonb_build_object('type', 'cancelled', 'reason', p_reasons[array_position(p_ids, t.id)], 'message',
      case p_reasons[array_position(p_ids, t.id)] when 'parent_finished' then 'the task''s parent finished first'
                                                  else 'the task that started it stopped waiting for it' end)
  where t.id = any (p_ids) and t.state not in ('running', 'succeeded', 'failed', 'cancelled');
  get diagnostics v_cancelled = row_count;
  return jsonb_build_object('cancelled', v_cancelled, 'cancel_requested', v_requested);
end $$;

-- Entries of cancel_queue to handle now: those of the tasks in p_ids (the job's deferred rows due
-- again), or the next 33 after p_after in task id order, examined whether or not they can be taken
-- (rule f bounds what a batch examines), past the tasks the job set aside. Each is taken only once
-- its entry, its task and its task's parent (when they exist) are all held SKIP LOCKED (rule c);
-- the others are passed over and stay due. Then the longest prefix within p_budget rows, a row
-- more each for the dequeue (tick_prefix, 400_tick.sql, alone if it doesn't fit: the batch's
-- first unit).
-- o_items: the entries taken, in task id order (key 'abandoned', the reason); o_rows: what they
-- write; o_moves: what each one's move may write of its history, in o_items' order (tick_prefix);
-- o_last: the cursor, past every examined entry before the first one it could take and didn't;
-- o_end: the sweep reached the queue's end.
create function ripresa.cascade_queue(p_after uuid, p_ids uuid[], p_clear boolean, p_budget int,
  out o_items ripresa.tick_item[], out o_rows int, out o_last uuid, out o_end boolean,
  out o_examined int, out o_locked int, out o_moves int[])
language plpgsql
as $$
declare
  v_keys uuid[];
  v_ids uuid[];
  v_gone uuid[];
  v_held uuid[];
  v_prefix record;
  v_key uuid;
begin
  if p_ids is not null then
    v_keys := array(select q.task_id from ripresa.cancel_queue as q where q.task_id = any (p_ids) order by q.task_id);
  else
    v_keys := array(select q.task_id from ripresa.cancel_queue as q where q.task_id > p_after
                    order by q.task_id limit 33);
  end if;
  o_examined := cardinality(v_keys);
  o_end := p_ids is null and o_examined < 33;
  v_ids := array(select k.id from unnest(v_keys) as k(id)
                 where p_ids is not null or p_clear
                    or (select d.task_id from ripresa.tick_deferrals as d where d.job = 11 and d.task_id = k.id) is null);
  o_locked := cardinality(v_ids);
  o_items := '{}';
  o_rows := 0;
  o_moves := '{}';
  o_last := p_after;
  if o_locked = 0 then
    o_last := coalesce(v_keys[cardinality(v_keys)], p_after);
    return;
  end if;
  -- The entries, their tasks, then the tasks' parents, without waiting. An entry whose task is gone
  -- is just dequeued.
  v_ids := array(select q.task_id from ripresa.cancel_queue as q where q.task_id = any (v_ids)
                 order by q.task_id for update skip locked);
  v_gone := array(select k.id from unnest(v_ids) as k(id)
                  left join lateral (select t.id from ripresa.tasks as t where t.id = k.id offset 0) as t on true
                  where t.id is null);
  v_ids := array(select t.id from ripresa.tasks as t where t.id = any (v_ids) order by t.id for no key update skip locked);
  -- The parents, as tick_lock_related takes them; each probed (rule g) rather than its NOT EXISTS
  -- under an OR, which the planner may hash over all of ripresa.tasks, and no parent_id filter that
  -- would make tasks_children a candidate for a full scan (a null never matches).
  v_held := array(select p.id from ripresa.tasks as p
                  where p.id = any (array(select t.parent_id from ripresa.tasks as t where t.id = any (v_ids)))
                  order by p.id for no key update skip locked);
  -- Then the waits their cancellations delete, each task's own and its parent's (tick_lock_waits).
  v_ids := ripresa.tick_lock_waits(array(
             select t.id from ripresa.tasks as t
             left join lateral (select p.id from ripresa.tasks as p where p.id = t.parent_id offset 0) as p on true
             where t.id = any (v_ids) and (p.id is null or p.id = any (v_held))), true)
           || v_gone;
  o_locked := o_locked - cardinality(v_ids);
  v_ids := array(select k.id from unnest(v_keys) with ordinality as k(id, n) where k.id = any (v_ids) order by k.n);
  v_prefix := ripresa.tick_prefix(v_ids, 'cancel', p_budget, 1, true);
  o_rows := v_prefix.o_rows;
  o_items := array(select row(q.queued_at, q.task_id, 'abandoned')::ripresa.tick_item
                   from ripresa.cancel_queue as q where q.task_id = any (v_prefix.o_ids) order by q.task_id);
  o_moves := array(select v_prefix.o_moves[array_position(v_prefix.o_ids, i.id)]
                   from unnest(o_items) with ordinality as i(due, id, key, n) order by i.n);
  o_last := p_after;
  foreach v_key in array v_keys loop
    exit when v_key = any (v_ids) and not v_key = any (v_prefix.o_ids);
    o_last := v_key;
  end loop;
  if o_last is distinct from v_keys[cardinality(v_keys)] then
    o_end := false;
  end if;
end $$;

-- Children to cancel because their parent is final and still has cascade_pending, at most 50, each
-- taken SKIP LOCKED with its parent (child before parent), the parent qualified by the version its
-- lock returns (rule c), before the limit counts it: cancelling a child writes its parent
-- (500_waits.sql), which must not wait. p_ids: those among the job's
-- deferred rows due again. p_parents: the previous batch's frontier, the children it cancelled that
-- have children of their own, final parents in turn, which this transaction holds already;
-- following it takes a deep tree one level per batch without going back to the index, never by
-- recursion. Neither: the oldest final parents in final_parents_due's order, past the parents the
-- job set aside, until 50 children are taken or 1,000 parents examined. A family another
-- transaction holds is passed over, so it never starves the others; so are the children the job set
-- aside. A parent held by another transaction, its children taken first (rule c's lock order), is
-- returned in o_held: the job counts it as locked and sets it aside for a second (rule d), so the
-- next tick's selector passes over it rather than taking it first again. Running children already
-- asked to cancel are left to their lease holder or to the running job. Every child and parent is
-- probed by its key (rule g): a child through its parent's entry in tasks_open_children, a parent
-- by its id. Key: the reason.
-- A final parent is in the finished tables (E17, L2): it is found, and taken, by its row in
-- ripresa.final_parents, which its final transition wrote while it had cascade_pending and which
-- goes when its cascade is done or it resumes (resume deletes it, so it waits for the lock here).
create function ripresa.cascade_victims(p_parents uuid[], p_ids uuid[], p_clear boolean,
  out o_items ripresa.tick_item[], out o_held uuid[])
language plpgsql
as $$
declare
  r record;
  v_p record;
  v_kids uuid[];
begin
  o_held := '{}';
  if p_ids is not null then
    -- In p_ids' order: each child taken, then its parent taken, and the child kept when the parent
    -- is final with its flag as the lateral that locks it returns it: at READ COMMITTED a lock that
    -- follows a concurrent committed update returns the version it locked, which a read of the row
    -- beside the lock doesn't (a parent resumed after the statement's snapshot keeps its children).
    -- The finish time comes from that version too. Its filters stay outside the probe (rule g).
    o_items := array(
      select row(p.finished_at, c.id, 'parent_finished')::ripresa.tick_item
      from unnest(p_ids) with ordinality as k(id, n)
      cross join lateral (select c.id, c.parent_id from ripresa.tasks as c
                          where c.id = k.id
                            and c.state not in ('succeeded', 'failed', 'cancelled') and not (c.state = 'running' and c.cancel_requested)
                          offset 0 for no key update skip locked) as c
      cross join lateral (select p.finished_at from ripresa.final_parents as p
                          where p.task_id = c.parent_id offset 0 for no key update skip locked) as p
      order by k.n);
    return;
  elsif p_parents is not null then
    o_items := array(
      select row(p.finished_at, c.id, 'parent_finished')::ripresa.tick_item
      from unnest(p_parents) as k(id)
      cross join lateral (select p.finished_at from ripresa.final_parents as p where p.task_id = k.id offset 0) as p
      cross join lateral (select c.id from ripresa.tasks as c
                          where c.parent_id = k.id
                            and c.state not in ('succeeded', 'failed', 'cancelled') and not (c.state = 'running' and c.cancel_requested)
                            and (p_clear or (select d.task_id from ripresa.tick_deferrals as d where d.job = 11 and d.task_id = c.id) is null)
                          offset 0 for no key update skip locked) as c
      limit 50);
    return;
  end if;
  -- The parents in final_parents_due's order, read without a lock; each one's children taken
  -- first, then the parent's final_parents row, which only a final parent with cascade_pending has.
  o_items := '{}';
  for r in
    select p.task_id as id from ripresa.final_parents as p
    where (p_clear or (select d.task_id from ripresa.tick_deferrals as d where d.job = 11 and d.task_id = p.task_id) is null)
    order by p.finished_at, p.task_id
    -- At most 1,000 parents examined a call, whose families others hold or the job set aside, before
    -- the 50 children taken: a held prefix never starves the families behind it.
    limit 1000
  loop
    v_kids := array(select c.id from ripresa.tasks as c
                    where c.parent_id = r.id
                      and c.state not in ('succeeded', 'failed', 'cancelled') and not (c.state = 'running' and c.cancel_requested)
                      and (p_clear or (select d.task_id from ripresa.tick_deferrals as d where d.job = 11 and d.task_id = c.id) is null)
                    limit 50 - cardinality(o_items)
                    for no key update skip locked);
    continue when cardinality(v_kids) = 0;
    select p.task_id, p.finished_at into v_p
    from ripresa.final_parents as p where p.task_id = r.id for no key update skip locked;
    if v_p.task_id is null then
      -- Held by another transaction, or gone since the read (its cascade done, or it resumed): a
      -- second probe of the key tells them apart, only in this case.
      if exists (select from ripresa.final_parents as p where p.task_id = r.id) then
        o_held := o_held || r.id;
      end if;
      continue;
    end if;
    o_items := o_items || array(select row(v_p.finished_at, k.id, 'parent_finished')::ripresa.tick_item
                                from unnest(v_kids) as k(id));
    exit when cardinality(o_items) >= 50;
  end loop;
end $$;

-- Up to 25 final parents with cascade_pending and no child left to cancel (running children
-- already asked to cancel don't count), taken SKIP LOCKED: their flag can be cleared, two rows each
-- (E17: the side row's delete and the flag on the finished row, cascade_clear_rows).
-- Among p_parents (the frontier, or the job's deferred rows due again) when given, else the oldest
-- in tasks_cascade past the parents the job set aside. Whether a parent has a child left is a probe
-- of its entries in tasks_open_children (rule g).
create function ripresa.cascade_done(p_parents uuid[], p_clear boolean) returns ripresa.tick_item[]
language plpgsql
as $$
begin
  if p_parents is not null then
    return array(
      select row(p.finished_at, p.task_id, null)::ripresa.tick_item from ripresa.final_parents as p
      left join lateral (select 1 as open from ripresa.tasks as c
                         where c.parent_id = p.task_id and c.state not in ('succeeded', 'failed', 'cancelled')
                           and not (c.state = 'running' and c.cancel_requested)
                         limit 1) as c on true
      where p.task_id = any (p_parents) and c.open is null
      order by p.task_id
      limit 25
      for no key update of p skip locked);
  end if;
  return array(
    select row(p.finished_at, p.task_id, null)::ripresa.tick_item from ripresa.final_parents as p
    left join lateral (select 1 as open from ripresa.tasks as c
                       where c.parent_id = p.task_id and c.state not in ('succeeded', 'failed', 'cancelled')
                         and not (c.state = 'running' and c.cancel_requested)
                       limit 1) as c on true
    where c.open is null
      and (p_clear or (select d.task_id from ripresa.tick_deferrals as d where d.job = 11 and d.task_id = p.task_id) is null)
    order by p.finished_at, p.task_id
    limit 25
    for no key update of p skip locked);
end $$;

-- Abandoned rows to queue now: those of the owners in p_owners (the job's deferred rows due again),
-- or the next 25 after (p_after_at, p_after_id) in (queued_at, id) order, examined whether or not
-- they can be taken (rule f). Each row is taken SKIP LOCKED, then its owner's row, SKIP LOCKED too
-- (the queue's order: the job's own row, then the task's): the children are the owner's, and every
-- other transaction that inserts or deletes their entries holds the owner's row until it commits
-- (continue_as_new, through its lease; the cascade's dequeue, which takes each queued task's
-- parent), so once it's held here the insert can't wait on an uncommitted entry for the same task.
-- A row whose owner another transaction holds is passed over whole, its next_idx unchanged, and
-- stays due, as is one whose owner the job set aside; an owner that's gone leaves nobody else to
-- queue its children. At most one row per owner and p_room rows written a batch: each child queued
-- and each row's update or delete. Returns the plan, by owner (the runner's ids, which a failure defers):
-- the row and how many of its children each takes, the cursor (o_last_at, o_last_id) and whether
-- the sweep reached the end.
create function ripresa.cascade_abandoned(
  p_after_at timestamptz, p_after_id uuid, p_owners uuid[], p_clear boolean, p_room int,
  out o_owners uuid[], out o_rows uuid[], out o_takes int[], out o_due timestamptz,
  out o_examined int, out o_locked int, out o_last_at timestamptz, out o_last_id uuid, out o_end boolean)
language plpgsql
as $$
declare
  v_items ripresa.tick_item[];
  v_item ripresa.tick_item;
  v_held uuid[];
  v_owners uuid[];
  v_owner uuid;
  v_todo int;
  v_take int;
  v_children uuid[];
  v_next int;
  v_open int;
  v_planned int := 0;
begin
  o_owners := '{}';
  o_rows := '{}';
  o_takes := '{}';
  o_locked := 0;
  o_last_at := p_after_at;
  o_last_id := p_after_id;
  if p_owners is not null then
    v_items := array(select row(a.queued_at, a.id, a.owner_id::text)::ripresa.tick_item
                     from ripresa.abandoned as a where a.owner_id = any (p_owners) limit 25);
  else
    v_items := array(select row(a.queued_at, a.id, a.owner_id::text)::ripresa.tick_item
                     from ripresa.abandoned as a
                     where (a.queued_at, a.id) > (p_after_at, p_after_id)
                     order by a.queued_at, a.id
                     limit 25);
  end if;
  o_examined := cardinality(v_items);
  o_end := p_owners is null and o_examined < 25;
  v_held := array(select a.id from ripresa.abandoned as a
                  where a.id = any (array(select i.id from unnest(v_items) as i))
                  order by a.id for update skip locked);
  v_owners := array(select t.id from ripresa.tasks as t
                    where t.id = any (array(select i.key::uuid from unnest(v_items) as i where i.id = any (v_held)))
                    order by t.id for no key update skip locked);
  foreach v_item in array v_items loop
    v_owner := v_item.key::uuid;
    if not v_item.id = any (v_held) then
      -- Held by another transaction, or gone.
      o_locked := o_locked + 1;
    elsif p_owners is null and not p_clear
          and exists (select 1 from ripresa.tick_deferrals as d where d.job = 11 and d.task_id = v_owner) then
      -- Its owner is set aside until it's due again.
      null;
    elsif not v_owner = any (v_owners) and exists (select 1 from ripresa.tasks as t where t.id = v_owner) then
      -- Its owner is held.
      o_locked := o_locked + 1;
    else
      -- One row per owner, within the batch's p_room rows; a row stopped at starts the next batch,
      -- as does one partly queued.
      exit when v_owner = any (o_owners) or v_planned >= p_room - 1;
      select a.children, a.next_idx into v_children, v_next from ripresa.abandoned as a where a.id = v_item.id;
      v_todo := greatest(cardinality(v_children) - v_next, 0);
      -- Admitted by the rows it will write (rule f): an entry for each next child still open, none
      -- for one that's final or gone, and the row's update or delete. The chunk ends before the
      -- open child that wouldn't fit.
      select c.n - 1 into v_take
      from unnest(v_children[v_next + 1 : cardinality(v_children)]) with ordinality as c(id, n)
      cross join lateral (select 1 from ripresa.tasks as t
                          where t.id = c.id and t.state not in ('succeeded', 'failed', 'cancelled') offset 0) as t
      order by c.n
      offset p_room - 1 - v_planned limit 1;
      v_take := coalesce(v_take, v_todo);
      select count(*)::int into v_open
      from unnest(v_children[v_next + 1 : v_next + v_take]) as c(id)
      cross join lateral (select 1 from ripresa.tasks as t
                          where t.id = c.id and t.state not in ('succeeded', 'failed', 'cancelled') offset 0) as t;
      o_owners := o_owners || v_owner;
      o_rows := o_rows || v_item.id;
      o_takes := o_takes || v_take;
      o_due := least(o_due, v_item.due);
      v_planned := v_planned + v_open + 1;
      exit when v_take < v_todo;
    end if;
    o_last_at := v_item.due;
    o_last_id := v_item.id;
  end loop;
  if o_last_id is distinct from (v_items[cardinality(v_items)]).id then
    o_end := false;
  end if;
end $$;

-- The cascade's bookkeeping for one slice, whose rows the caller holds: drops the queue entries of
-- the p_ids marked in p_dequeue (the entries (A) handled, whose dequeue (A) charged) whose task is
-- cancelled, asked to cancel, quarantined or gone, and clears the flag of the final parents among
-- the p_ids marked in p_parents (cascade_done's, two rows each charged in (B)) with no child left to
-- cancel. A queue entry that is itself a final parent keeps its flag until cascade_done takes it:
-- clearing it here would write two rows no part of the batch charged (rule f). A row's outcome
-- depends on that row alone. Returns {dequeued, parents_done}.
create function ripresa.cascade_clear_rows(p_ids uuid[], p_dequeue boolean[], p_parents boolean[]) returns jsonb
language plpgsql
as $$
declare
  v_dequeued int;
  v_done int;
begin
  -- Each row probed by its id, its filters outside the probe, then written by id (rule g).
  delete from ripresa.cancel_queue as q
  where q.task_id = any (array(
    select k.id from unnest(p_ids, p_dequeue) as k(id, dequeue)
    left join lateral (select t.state, t.cancel_requested from ripresa.tasks as t where t.id = k.id offset 0) as t on true
    where k.dequeue
      and (t.state is null or t.state in ('succeeded', 'failed', 'cancelled', 'quarantined')
           or (t.state = 'running' and t.cancel_requested))));
  get diagnostics v_dequeued = row_count;
  -- A final parent's side row goes, and its flag on its finished row (E17, L2) is cleared.
  with done as (
    delete from ripresa.final_parents as p
    where p.task_id = any (array(
      select k.id from unnest(p_ids, p_parents) as k(id, parent)
      cross join lateral (select p.task_id from ripresa.final_parents as p where p.task_id = k.id offset 0) as p
      left join lateral (select 1 as open from ripresa.tasks as c
                         where c.parent_id = k.id and c.state not in ('succeeded', 'failed', 'cancelled')
                           and not (c.state = 'running' and c.cancel_requested)
                         limit 1) as c on true
      where k.parent and c.open is null))
    returning p.task_id
  ), bucketed as (
    update ripresa.finished as f set cascade_pending = false
    where f.id = any (array(select d.task_id from done as d)) and f.cascade_pending
  ), overflowed as (
    update ripresa.finished_overflow as f set cascade_pending = false
    where f.id = any (array(select d.task_id from done as d)) and f.cascade_pending
  )
  select count(*)::int into v_done from done;
  return jsonb_build_object('dequeued', v_dequeued, 'parents_done', v_done);
end $$;

-- Queues the planned chunks of the abandoned rows p_rows (p_takes[i] children of p_rows[i], from
-- its next_idx), whose rows and owners the caller holds: each open child gets a cancel_queue entry
-- at p_now, the fence time read after the locks, and each row moves its next_idx or goes when it's
-- done. A row's outcome depends on that row alone. Returns {queued}.
create function ripresa.cascade_expand_rows(p_rows uuid[], p_takes int[], p_now timestamptz) returns jsonb
language plpgsql
as $$
declare
  v_queued int;
begin
  -- Each row and each child probed by its id (rule g).
  with plan as (
    select a.id, a.owner_id, a.children, a.next_idx, k.take
    from unnest(p_rows, p_takes) as k(id, take)
    cross join lateral (select a.* from ripresa.abandoned as a where a.id = k.id offset 0) as a
  ), queued as (
    insert into ripresa.cancel_queue (task_id, reason, owner_id, queued_at)
    select t.id, 'abandoned', plan.owner_id, p_now
    from plan
    cross join lateral unnest(plan.children[plan.next_idx + 1 : plan.next_idx + plan.take]) as c(id)
    cross join lateral (select t.id from ripresa.tasks as t
                        where t.id = c.id and t.state not in ('succeeded', 'failed', 'cancelled') offset 0) as t
    on conflict (task_id) do nothing
    returning 1
  ), moved as (
    update ripresa.abandoned as a set next_idx = a.next_idx + p_takes[array_position(p_rows, a.id)]
    where a.id = any (p_rows) and a.next_idx + p_takes[array_position(p_rows, a.id)] < cardinality(a.children)
  ), gone as (
    delete from ripresa.abandoned as a
    where a.id = any (p_rows) and a.next_idx + p_takes[array_position(p_rows, a.id)] >= cardinality(a.children)
  )
  select count(*)::int into v_queued from queued;
  return jsonb_build_object('queued', v_queued);
end $$;

-- When the cascade's next item falls due: the oldest of its work not set aside, a queue entry, an
-- abandoned row, or a final parent with cascade_pending that has a child to cancel or, with none
-- left, its flag to clear (each due since it was queued or finished, so the job is due now), and
-- the earliest of the rows it set aside. Work another transaction holds counts: it stays due. The
-- parents are two probes from tasks_cascade's head, one per kind of work, each asking about a
-- parent's children through a lateral probe (rule g): an EXISTS under an OR can't become a join,
-- and 18 hashes it over a sequential scan of ripresa.tasks.
create function ripresa.cascade_next_due(p_now timestamptz) returns timestamptz
language plpgsql stable
as $$
begin
  return least(
    (select q.queued_at from ripresa.cancel_queue as q
     where (select d.task_id from ripresa.tick_deferrals as d where d.job = 11 and d.task_id = q.task_id) is null
     order by q.queued_at limit 1),
    (select a.queued_at from ripresa.abandoned as a
     where (select d.task_id from ripresa.tick_deferrals as d where d.job = 11 and d.task_id = a.owner_id) is null
     order by a.queued_at, a.id limit 1),
    (select p.finished_at from ripresa.final_parents as p
     cross join lateral (select 1 from ripresa.tasks as c
                         where c.parent_id = p.task_id and c.state not in ('succeeded', 'failed', 'cancelled')
                           and not (c.state = 'running' and c.cancel_requested)
                           and (select d.task_id from ripresa.tick_deferrals as d where d.job = 11 and d.task_id = c.id) is null
                         limit 1) as c
     order by p.finished_at, p.task_id limit 1),
    (select p.finished_at from ripresa.final_parents as p
     left join lateral (select 1 as open from ripresa.tasks as c
                        where c.parent_id = p.task_id and c.state not in ('succeeded', 'failed', 'cancelled')
                          and not (c.state = 'running' and c.cancel_requested)
                        limit 1) as c on true
     where c.open is null
       and (select d.task_id from ripresa.tick_deferrals as d where d.job = 11 and d.task_id = p.task_id) is null
     order by p.finished_at, p.task_id limit 1),
    ripresa.tick_deferred_next(11));
end $$;

-- Job 11, cascade (ownership; 405_tick_promote.sql is the template). A final task with children
-- (cascade_pending) has its open children cancelled; they become final parents in turn, so each
-- batch takes the next level and a tree of any depth is cancelled iteratively, never by recursion.
-- It also expands abandoned children into cancel_queue and drains it. Each batch, within 300 rows,
-- its bookkeeping included (rule f):
-- (A) cancellations, one statement a slice, quarantining a task that can't be cancelled: queue
--     entries first (at most 33), so that one whose cancellation resolves a wait over the bound
--     starts its batch and runs alone, then children of final parents within what's left of 200,
--     less, in a batch of the rows it deferred, one row per deferral it took: whichever part
--     handles a row deletes its deferral, and the end of the batch those of the rest;
-- (B) bookkeeping, reported and deferred when it fails, never quarantined: the entries (A) handled
--     are dequeued (counted in (A)), and up to 25 parents with nothing left to cancel lose their
--     flag, two rows each (its row in final_parents and the flag on its finished row);
-- (C) up to 49 rows of abandoned children queued, reported and deferred by owner when it fails;
-- and the cursor's row, which the job writes after its last batch.
-- A child the job quarantined stays open, so its handling, which runs alone, sets it aside for a
-- minute rather than letting every batch try it.
create function ripresa.tick_cascade(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
-- Generic plans, as tick_waits (rule g).
set plan_cache_mode = force_generic_plan
as $$
declare
  v_run ripresa.tick_run := ripresa.tick_start(11, 'cascade', p_subxacts, true, p_now,
    '{"cancelled": 0, "cancel_requested": 0}');
  -- Whether the job had no deferred rows at its start. Its selectors start again from the head of
  -- their index each batch, so they skip the deferral checks only while it has set nothing aside
  -- since either (v_clear and deferred + locked = 0).
  v_clear boolean := ripresa.tick_deferred_next(11) is null;
  v_cursor ripresa.cascade_cursor;
  v_q_after uuid;
  v_q_before uuid;
  v_q_done boolean := false;
  v_a_at timestamptz;
  v_a_id uuid;
  v_a_before ripresa.tick_item;
  v_a_done boolean := false;
  v_pass int := 0;
  v_deferred boolean;
  v_due uuid[];
  v_frontier uuid[];
  v_queue record;
  v_victims ripresa.tick_item[];
  v_prefix record;
  v_kids uuid[];
  v_ids uuid[];
  v_reasons text[];
  v_alone boolean := false;
  v_held uuid[];
  v_set_aside int;
  v_cv record;
  v_waits_aside int;
  v_parents ripresa.tick_item[];
  v_dequeue boolean[];
  v_clears boolean[];
  v_done_ids uuid[];
  v_ab record;
  v_ab_examined int;
  v_queued int;
  v_quarantined int;
  v_room int;
  v_rows uuid[];
  v_takes int[];
  v_res jsonb;
begin
  if not ripresa.tick_lock(11) then
    return ripresa.tick_skipped(ripresa.cascade_next_due(p_now));
  end if;
  -- No work and nothing set aside: the probe is the report (an idle tick stays cheap). With no
  -- deferred row (v_clear's probe), three empty index heads say so at once: no queue entry, no
  -- abandoned row and no final parent with cascade_pending (its row in final_parents, E17), of which
  -- cascade_next_due's two probes and its deferral probe each find a subset. Otherwise the full
  -- probe decides.
  if v_clear
     and (select 1 from ripresa.cancel_queue as q order by q.queued_at limit 1) is null
     and (select 1 from ripresa.abandoned as a order by a.queued_at, a.id limit 1) is null
     and (select 1 from ripresa.final_parents as p order by p.finished_at, p.task_id limit 1) is null then
    return ripresa.tick_report(v_run, null, '{"parents_done": 0, "queued": 0, "dequeued": 0}');
  end if;
  if ripresa.cascade_next_due(p_now) is null then
    return ripresa.tick_report(v_run, null, '{"parents_done": 0, "queued": 0, "dequeued": 0}');
  end if;
  select * into v_cursor from ripresa.cascade_cursor as c where c.one;
  v_q_after := v_cursor.queue_after;
  v_a_at := v_cursor.abandoned_at;
  v_a_id := v_cursor.abandoned_id;
  loop
    if v_pass = 0 then
      -- First, the rows it deferred that are due again (rule d).
      v_due := case when v_clear then '{}' else ripresa.tick_deferred_due(11, p_now, 50) end;
    elsif v_pass > 1 and clock_timestamp() >= p_budget_end then
      v_run.more := true;
      exit;
    end if;
    v_deferred := v_pass = 0;
    v_pass := v_pass + 1;
    continue when v_deferred and cardinality(v_due) = 0;

    -- (A) Cancellations, within 200 rows less the deferrals a batch of deferred rows deletes.
    v_room := 200 - case when v_deferred then cardinality(v_due) else 0 end;
    v_q_before := v_q_after;
    if v_deferred then
      v_queue := ripresa.cascade_queue(null, v_due, true, v_room);
    elsif not v_q_done then
      v_queue := ripresa.cascade_queue(v_q_after, null, v_clear and v_run.deferred + v_run.locked = 0, v_room);
      v_q_done := v_queue.o_end;
      v_q_after := case when v_queue.o_end then '00000000-0000-0000-0000-000000000000' else v_queue.o_last end;
    else
      v_queue := ripresa.cascade_queue(null, '{}', true, v_room);
    end if;
    v_run.locked := v_run.locked + v_queue.o_locked;
    v_alone := v_queue.o_rows > v_room;
    v_victims := '{}';
    v_set_aside := 0;
    if not v_alone then
      select * into v_cv from ripresa.cascade_victims(case when not v_deferred then v_frontier end,
                                                      case when v_deferred then v_due end,
                                                      v_clear and v_run.deferred + v_run.locked = 0);
      v_victims := v_cv.o_items;
      -- A parent another transaction holds: counted as locked and set aside for a second (rule d),
      -- its deferral one of (A)'s rows, so the next tick's selector passes over it.
      if cardinality(v_cv.o_held) > 0 then
        v_set_aside := ripresa.tick_defer(11, v_cv.o_held, p_now, 1000, false, 'locked', null, 'parent held');
        v_run.locked := v_run.locked + v_set_aside;
      end if;
    end if;
    -- A task both queued and a child of a final parent is cancelled once, as a queue entry.
    v_victims := array(select i from unnest(v_victims) as i
                       where i.id <> all (array(select q.id from unnest(v_queue.o_items) as q)));
    -- The waits their cancellations delete, each child's own and its parent's, taken without
    -- waiting too (rule c): a child whose wait another transaction holds is set aside for a
    -- second, its deferral one of (A)'s rows, so that the selectors pass over it.
    v_held := ripresa.tick_lock_waits(array(select i.id from unnest(v_victims) as i), true);
    if cardinality(v_held) < cardinality(v_victims) then
      v_waits_aside := ripresa.tick_defer(11, array(select i.id from unnest(v_victims) as i where i.id <> all (v_held)),
        p_now, 1000, false, 'locked', null, 'wait held');
      v_set_aside := v_set_aside + v_waits_aside;
      v_run.locked := v_run.locked + v_waits_aside;
      v_victims := array(select i from unnest(v_victims) as i where i.id = any (v_held));
    end if;
    v_prefix := ripresa.tick_prefix(array(select i.id from unnest(v_victims) as i), 'cancel',
      v_room - v_queue.o_rows - v_set_aside, 0, false);
    v_kids := v_prefix.o_ids;
    v_ids := array(select i.id from unnest(v_queue.o_items) as i) || v_kids;
    v_reasons := array_fill('abandoned'::text, array[cardinality(v_queue.o_items)])
                 || array_fill('parent_finished'::text, array[cardinality(v_kids)]);
    if cardinality(v_ids) > 0 then
      -- Never a deferred batch to the runner: a queue entry is done with only once (B) dequeues
      -- it, and a child's deferral, due, goes at the end of the pass.
      v_run := ripresa.tick_batch(v_run, v_ids,
        least((select min(i.due) from unnest(v_queue.o_items) as i),
              (select min(i.due) from unnest(v_victims) as i where i.id = any (v_kids))),
        false);
      -- What each cancellation's move may write of its history (rule f; history_move_out).
      v_run.moves := v_queue.o_moves || v_prefix.o_moves;
      loop
        v_run := ripresa.tick_next(v_run);
        exit when v_run.lo is null;
        begin
          v_run := ripresa.tick_ok(v_run,
            ripresa.cancel_tasks(v_run.ids[v_run.lo:v_run.hi], v_reasons[v_run.lo:v_run.hi], v_run.at));
        exception
          when serialization_failure or deadlock_detected then raise;
          when others then
            if ripresa.tick_error_kind(sqlstate) = 'fatal' then raise; end if;
            v_quarantined := v_run.quarantined;
            v_run := ripresa.tick_failed(v_run, sqlstate, sqlerrm);
            -- A child it quarantined (its row alone, the batch halved down to it) stays open: its
            -- handling sets it aside for a minute, after its quarantine.
            if v_run.quarantined > v_quarantined and v_reasons[v_run.lo] = 'parent_finished' then
              v_run.deferred := v_run.deferred + ripresa.tick_defer(11, array[v_run.ids[v_run.lo]],
                p_now, 60000, false, 'quarantined', null, null);
            end if;
        end;
      end loop;
      if v_run.more then
        v_q_after := v_q_before;
        exit;
      end if;
    end if;

    -- (B) Bookkeeping: the entries (A) handled, unless it set them aside, and the parents done.
    v_parents := case when v_alone then '{}'
                      else ripresa.cascade_done(case when v_deferred then v_due else v_frontier end,
                                                v_clear and v_run.deferred + v_run.locked = 0) end;
    -- Each id with its roles: a queue entry (A) handled is dequeued, a parent of cascade_done's
    -- loses its flag; an id that is both does both, each charged once.
    -- Array operations only, no sort (rule g): the entries first, then the parents not among them.
    v_ids := array(select i.id from unnest(v_queue.o_items) as i
                   where (select d.task_id from ripresa.tick_deferrals as d
                          where d.job = 11 and d.task_id = i.id and d.until > p_now) is null);
    v_dequeue := array_fill(true, array[cardinality(v_ids)]);
    v_done_ids := array(select p.id from unnest(v_parents) as p);
    v_ids := v_ids || array(select k from unnest(v_done_ids) as k where k <> all (v_ids));
    v_dequeue := v_dequeue || array_fill(false, array[cardinality(v_ids) - cardinality(v_dequeue)]);
    v_clears := array(select k = any (v_done_ids) from unnest(v_ids) as k);
    if cardinality(v_ids) > 0 then
      v_run.quarantines := false;
      -- A unit that ran alone keeps its deferral, which a later batch deletes: it writes nothing else.
      v_run := ripresa.tick_batch(v_run, v_ids, (select min(p.due) from unnest(v_parents) as p), v_deferred and not v_alone);
      loop
        v_run := ripresa.tick_next(v_run);
        exit when v_run.lo is null;
        begin
          v_res := ripresa.cascade_clear_rows(v_run.ids[v_run.lo:v_run.hi], v_dequeue[v_run.lo:v_run.hi],
            v_clears[v_run.lo:v_run.hi]);
          v_run := ripresa.tick_ok(v_run, '{}');
          v_run.extra := ripresa.tick_add_counts(v_run.extra, v_res);
        exception
          when serialization_failure or deadlock_detected then raise;
          when others then
            if ripresa.tick_error_kind(sqlstate) = 'fatal' then raise; end if;
            v_run := ripresa.tick_failed(v_run, sqlstate, sqlerrm);
        end;
      end loop;
      v_run.quarantines := true;
      if v_run.more then
        v_q_after := v_q_before;
        exit;
      end if;
    end if;

    -- (C) Abandoned children into the queue; never in a batch that ran a unit alone.
    v_ab_examined := 0;
    if not v_alone then
      v_a_before := row(v_a_at, v_a_id, null);
      if v_deferred then
        v_ab := ripresa.cascade_abandoned(null, null, v_due, true, 49);
      elsif not v_a_done then
        v_ab := ripresa.cascade_abandoned(v_a_at, v_a_id, null, v_clear and v_run.deferred + v_run.locked = 0, 49);
        v_a_done := v_ab.o_end;
        v_a_at := case when v_ab.o_end then '-infinity' else v_ab.o_last_at end;
        v_a_id := case when v_ab.o_end then '00000000-0000-0000-0000-000000000000'::uuid else v_ab.o_last_id end;
      else
        v_ab := ripresa.cascade_abandoned(null, null, '{}', true, 49);
      end if;
      v_ab_examined := v_ab.o_examined;
      v_run.locked := v_run.locked + v_ab.o_locked;
      if cardinality(v_ab.o_owners) > 0 then
        v_rows := v_ab.o_rows;
        v_takes := v_ab.o_takes;
        v_queued := coalesce((v_run.extra ->> 'queued')::int, 0);
        v_run.quarantines := false;
        v_run := ripresa.tick_batch(v_run, v_ab.o_owners, v_ab.o_due, v_deferred);
        loop
          v_run := ripresa.tick_next(v_run);
          exit when v_run.lo is null;
          begin
            v_res := ripresa.cascade_expand_rows(v_rows[v_run.lo:v_run.hi], v_takes[v_run.lo:v_run.hi], v_run.at);
            v_run := ripresa.tick_ok(v_run, '{}');
            v_run.extra := ripresa.tick_add_counts(v_run.extra, v_res);
          exception
            when serialization_failure or deadlock_detected then raise;
            when others then
              if ripresa.tick_error_kind(sqlstate) = 'fatal' then raise; end if;
              v_run := ripresa.tick_failed(v_run, sqlstate, sqlerrm);
          end;
        end loop;
        v_run.quarantines := true;
        if v_run.more then
          v_a_at := v_a_before.due;
          v_a_id := v_a_before.id;
          exit;
        end if;
        -- Entries it queued may sort before the queue's cursor: its sweep goes on.
        if coalesce((v_run.extra ->> 'queued')::int, 0) > v_queued then
          v_q_done := false;
        end if;
      end if;
    end if;

    -- Follow the level just cancelled; back to the index when it has no children. Each child probed
    -- by its id (rule g). A child just cancelled has moved (E17, P1): ripresa.final_parents holds
    -- every final parent whose flag is set, so it is the one probed, by its key.
    v_frontier := nullif(array(select k.id from unnest(v_kids) as k(id)
                               cross join lateral (select p.task_id from ripresa.final_parents as p
                                                   where p.task_id = k.id offset 0) as p), '{}');
    if v_deferred and not v_alone then
      -- Deferred rows due again that no part took (gone from its work, or held) are done with: the
      -- selectors find them again while they still have work. (A) kept a row for each. Each is
      -- probed by its key, then deleted by its row (rule g): tick_deferrals_due's range would read
      -- every due deferral, and d.job = 11 and d.task_id = any (...) the job's whole range of the
      -- primary key on 15 and 16 (tick_undefer, 400_tick.sql).
      delete from ripresa.tick_deferrals as d
      where d.ctid = any (array(
        select d.ctid from unnest(v_due) as k(id)
        cross join lateral (select d.ctid, d.until from ripresa.tick_deferrals as d
                            where d.job = 11 and d.task_id = k.id offset 0) as d
        where d.until <= p_now));
    end if;
    exit when not v_deferred and v_frontier is null and v_queue.o_examined = 0
      and cardinality(v_victims) = 0 and cardinality(v_parents) = 0 and v_ab_examined = 0;
  end loop;
  -- The cursor moves on, except after a unit that ran alone, whose batch writes nothing else.
  if not v_alone and (v_q_after, v_a_at, v_a_id)
      is distinct from (v_cursor.queue_after, v_cursor.abandoned_at, v_cursor.abandoned_id) then
    update ripresa.cascade_cursor as c set queue_after = v_q_after, abandoned_at = v_a_at, abandoned_id = v_a_id
    where c.one;
  end if;
  return ripresa.tick_report(v_run, ripresa.cascade_next_due(p_now),
    jsonb_build_object('parents_done', coalesce((v_run.extra ->> 'parents_done')::int, 0),
      'queued', coalesce((v_run.extra ->> 'queued')::int, 0),
      'dequeued', coalesce((v_run.extra ->> 'dequeued')::int, 0)));
end $$;
