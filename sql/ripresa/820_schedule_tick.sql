-- Schedules (E10), part 4: firing, as tick's `schedules` job. Each due schedule is locked, its
-- occurrences are created as ordinary tasks keyed by schedule and fire time, and the schedule is
-- advanced, in one transaction, so racing tick callers create each occurrence once.
-- Contract: docs/design/core-contract.md, "Schedules (E10)", and E05's rules for tick jobs.

-- What a pass does to one schedule (ripresa.plan_schedule).
create type ripresa.schedule_plan as (
  name text,
  -- Occurrences to create now, oldest first.
  fires timestamptz[],
  -- Due occurrences not created because an earlier one is unfinished (overlap skip or queue_one).
  overlapped int,
  -- The latest occurrence the missed-run policy dropped, if it dropped any.
  missed_through timestamptz,
  next_fire_at timestamptz,
  pending_fire_at timestamptz,
  pending_since timestamptz,
  due_at timestamptz,
  last_fire_at timestamptz,
  -- The schedule's watermark after this pass: the latest occurrence created, dropped or set waiting.
  handled_through timestamptz,
  -- What firing it did (ripresa.fire_schedules): the latest task created or found, and how many
  -- occurrences it created, found and dropped.
  task uuid,
  created int,
  existed int,
  dropped int
);

-- The latest fire time before p_before and at or after p_from, where p_from is a fire time; NULL
-- when p_from isn't before p_before. It uses only the forward search (fire_after, the first fire
-- after an instant), so it is right wherever that is (fire-times.e2e.ts holds it to croner): a
-- window, first p_hint long, doubles back from p_before until it holds a fire, a few steps go
-- forward from the first fire in it, then bisection to the microsecond finds the last. So its
-- calls follow the logarithm of the distance back to that fire, never how many fires lie between
-- (design rule 4: a schedule firing every second of January, ticked in July, makes about 70 calls,
-- not millions). Each step keeps v_cand a fire and no fire in [v_hi, p_before).
create function ripresa.fire_before(p_s ripresa.schedules, p_from timestamptz, p_before timestamptz, p_hint interval)
returns timestamptz
language plpgsql stable
as $$
declare
  v_window interval := greatest(p_hint, interval '1 microsecond');
  v_cand timestamptz;
  v_hi timestamptz := p_before;
  v_t timestamptz;
  v_f timestamptz;
begin
  if p_from >= p_before then
    return null;
  end if;
  loop
    if v_window >= p_before - p_from then
      v_cand := p_from;
      exit;
    end if;
    v_t := p_before - v_window;
    v_f := ripresa.fire_after(p_s.cron, p_s.every_ms, p_s.anchor, p_s.time_zone, v_t);
    if v_f < p_before then
      v_cand := v_f;
      exit;
    end if;
    -- None in (v_t, p_before).
    v_hi := v_t + interval '1 microsecond';
    v_window := v_window * 2;
  end loop;
  -- The window's fires are rarely many: a few steps forward usually reach the last.
  for i in 1 .. 3 loop
    v_f := ripresa.fire_after(p_s.cron, p_s.every_ms, p_s.anchor, p_s.time_zone, v_cand);
    if v_f is null or v_f >= v_hi then
      return v_cand;
    end if;
    v_cand := v_f;
  end loop;
  -- Bisection over the microseconds strictly between v_cand and v_hi: a fire after the middle one
  -- moves v_cand past it, none moves v_hi down to it; either halves them.
  while v_hi - v_cand > interval '1 microsecond' loop
    v_t := v_cand + floor((extract(epoch from v_hi - v_cand) * 1000000 - 1) / 2)::bigint * interval '1 microsecond';
    v_f := ripresa.fire_after(p_s.cron, p_s.every_ms, p_s.anchor, p_s.time_zone, v_t);
    if v_f < v_hi then
      v_cand := v_f;
    else
      v_hi := v_t + interval '1 microsecond';
    end if;
  end loop;
  return v_cand;
end $$;

-- The last p_n fire times in [p_from, p_before), oldest first, where p_from is a fire time: one
-- fire_before each, so the cost follows p_n (the fires the missed-run policy keeps, and the one
-- before them it records as dropped), never the gap or the fires in it it drops. Each search
-- starts from the spacing of the two fires found before it: two calls a fire on a regular
-- schedule.
create function ripresa.last_fires(p_s ripresa.schedules, p_from timestamptz, p_before timestamptz, p_n int)
returns timestamptz[]
language plpgsql stable
as $$
declare
  v_fires timestamptz[] := '{}';
  v_before timestamptz := p_before;
  v_hint interval := interval '1 second';
  v_f timestamptz;
begin
  while cardinality(v_fires) < p_n loop
    v_f := ripresa.fire_before(p_s, p_from, v_before, v_hint);
    exit when v_f is null;
    if cardinality(v_fires) > 0 then
      -- In microseconds alone: a day in an interval would be a calendar day in the session's zone.
      v_hint := (extract(epoch from v_before - v_f) * 1000000 + 1)::bigint * interval '1 microsecond';
    end if;
    v_fires := v_f || v_fires;
    v_before := v_f;
  end loop;
  return v_fires;
end $$;

-- The occurrences one pass creates for a schedule at most: 10, or fewer if the rows they touch
-- with the schedule's own (its row and parking record, then a task and a key per occurrence) could
-- exceed one batch's bound (E05's rule f, tick_batch_size), so every schedule fits in a batch on its
-- own and none is ever stuck.
create function ripresa.schedule_pass_cap() returns int
language sql immutable
as $$ select least(10, (ripresa.tick_batch_size() - 2) / 2) $$;

-- Plans one schedule's pass at p_now: which due occurrences to create (at most
-- ripresa.schedule_pass_cap() a pass), and the schedule's next state. p_prev_done tells whether its
-- latest occurrence has finished (or is gone). Pure: it writes nothing.
create function ripresa.plan_schedule(p_s ripresa.schedules, p_prev_done boolean, p_now timestamptz)
returns ripresa.schedule_plan
language plpgsql stable
as $$
declare
  v_cap int := ripresa.schedule_pass_cap();
  v_plan ripresa.schedule_plan;
  v_on_time timestamptz := ripresa.add_ms(p_now, -p_s.grace_ms);
  v_f timestamptz := p_s.next_fire_at;
  v_first timestamptz;
  v_keep int;
  v_kept timestamptz[];
  v_due timestamptz[] := '{}';
  v_queue timestamptz[];
begin
  v_plan.name := p_s.name;
  v_plan.fires := '{}';
  v_plan.overlapped := 0;
  v_plan.next_fire_at := p_s.next_fire_at;
  v_plan.last_fire_at := p_s.last_fire_at;

  if v_f is not null and v_f <= p_now then
    if v_f < v_on_time then
      -- Missed: due more than grace_ms ago. skip keeps none, latest keeps the latest unless one is
      -- on time, catch_up keeps the latest catch_up_max.
      v_first := ripresa.fire_after(p_s.cron, p_s.every_ms, p_s.anchor, p_s.time_zone,
        v_on_time - interval '1 microsecond');
      v_keep := case p_s.missed when 'skip' then 0
                                when 'latest' then case when v_first <= p_now then 0 else 1 end
                                else p_s.catch_up_max end;
      v_kept := ripresa.last_fires(p_s, v_f, v_on_time, v_keep + 1);
      if cardinality(v_kept) > v_keep then
        v_plan.missed_through := v_kept[1];
        v_kept := v_kept[2:];
      end if;
      v_due := v_kept;
      v_f := v_first;
    end if;
    -- On time: every occurrence up to now.
    while v_f is not null and v_f <= p_now and cardinality(v_due) < v_cap loop
      v_due := v_due || v_f;
      v_f := ripresa.fire_after(p_s.cron, p_s.every_ms, p_s.anchor, p_s.time_zone, v_f);
    end loop;
    -- At most the cap a pass: the rest stay due for the next one.
    if cardinality(v_due) > v_cap then
      v_f := v_due[v_cap + 1];
      v_due := v_due[1:v_cap];
    end if;
    v_plan.next_fire_at := v_f;
    if cardinality(v_due) > 0 then
      v_plan.last_fire_at := v_due[cardinality(v_due)];
    end if;
  end if;

  -- Overlap: an unfinished previous occurrence holds the next ones back. A waiting occurrence
  -- (queue_one) comes first.
  v_queue := case when p_s.pending_fire_at is not null then array[p_s.pending_fire_at] else '{}' end || v_due;
  if p_s.overlap = 'allow' then
    v_plan.fires := v_queue;
  elsif p_prev_done and cardinality(v_queue) > 0 then
    v_plan.fires := v_queue[1:1];
    v_queue := v_queue[2:];
  end if;
  if p_s.overlap = 'skip' then
    v_plan.overlapped := cardinality(v_queue);
  elsif p_s.overlap = 'queue_one' and cardinality(v_queue) > 0 then
    -- At most one waits, the latest.
    v_plan.overlapped := cardinality(v_queue) - 1;
    v_plan.pending_fire_at := v_queue[cardinality(v_queue)];
    v_plan.pending_since := case when p_s.pending_fire_at is not null and cardinality(v_plan.fires) = 0
                                 then p_s.pending_since else p_now end;
  end if;

  -- Every occurrence up to the latest this pass created, dropped or set waiting is handled.
  v_plan.handled_through := greatest(p_s.handled_through, v_due[cardinality(v_due)], v_plan.missed_through);

  -- Recheck a waiting occurrence every tenth of the time it has waited, from 1 to 10 seconds,
  -- saturated at the profile's last instant (ripresa.add_ms): waiting work at the end of time stays
  -- due then, and next_fire_at is NULL when no fire time is left.
  v_plan.due_at := v_plan.next_fire_at;
  if v_plan.pending_fire_at is not null then
    v_plan.due_at := least(v_plan.due_at, ripresa.add_ms(p_now,
      least(greatest(ripresa.ms_between(v_plan.pending_since, p_now) / 10, 1000), 10000)));
  end if;
  -- Capped, with occurrences still due: it keeps its place in the due order, at or before the
  -- pass's cursor, so the pass doesn't meet it again in a later batch (the cap holds per pass), and
  -- the next pass starts with it. Its next_fire_at says what is due.
  if v_plan.next_fire_at <= p_now then
    v_plan.due_at := p_s.due_at;
  end if;
  return v_plan;
end $$;

-- Creates one occurrence, by the engine's own route: an ordinary task, due at its fire time, keyed
-- ripresa:schedule:<name>@<fire time> in its queue, with the headers ripresa-schedule and
-- ripresa-fire-at. Producers can't use that key or those headers (check_enqueue refuses the
-- prefixes): this route validates the stored definition with check_enqueue as any enqueue is
-- validated, then adds them, so a definition damaged by hand is refused (and the schedule
-- quarantined) rather than enqueued. The key's reservation is locked NOWAIT: one another
-- transaction holds (retention, a task's resume) raises 55P03, and the caller leaves the
-- occurrence due. A missing reservation is made here: only this route makes such keys, and the
-- job's lock runs it one transaction at a time, but a writer inserting the key by hand would make
-- that insert wait on the key's unique index, and other locks may be held by hand too. So the
-- function runs under a 10 ms lock_timeout, long enough for a writer that is committing, whose
-- 55P03 also leaves the occurrence due. It bounds each wait, not the call: a batch halved down to
-- a held schedule waits about eight times, and the job checks its time budget only between
-- batches, so such a call runs past that budget by its waits. Status:
--   created;
--   existed: the key belongs to this occurrence (its task's headers name this schedule and fire
--     time), or its reservation outlives a task retention deleted;
--   dropped: another task holds the key (made before the prefix was reserved, or by hand), so the
--     occurrence is dropped and the conflict recorded in ripresa.maintenance_errors.
create function ripresa.create_occurrence(
  p_s ripresa.schedules, p_fire_at timestamptz, p_now timestamptz,
  out o_task_id uuid, out o_status text)
language plpgsql
set lock_timeout = '10ms'
as $$
declare
  v_fire text := ripresa.iso(p_fire_at);
  v_key text := format('ripresa:schedule:%s@%s', p_s.name, v_fire);
  v_holder uuid;
  v_expires timestamptz;
  v_headers jsonb;
  v_id uuid;
  r ripresa.enqueue_request;
  v_result record;
begin
  -- Validated in full before anything is locked or written.
  r := ripresa.check_enqueue('', p_s.queue, p_s.task, p_s.payload,
    p_s.options || jsonb_build_object('run_at', v_fire), p_now);
  r.idempotency_key := v_key;
  r.headers := ripresa.check_headers('options.headers',
    r.headers || jsonb_build_object('ripresa-schedule', p_s.name, 'ripresa-fire-at', v_fire));

  select k.task_id, k.expires_at into v_holder, v_expires
  from ripresa.idempotency_keys as k
  where k.queue = p_s.queue and k.key = v_key
  for update nowait;
  if found then
    -- The holder live or finished (E17, P1: one statement over both places, live first).
    select h.headers into v_headers
    from (select t.headers from ripresa.tasks as t where t.id = v_holder
          union all
          select f.headers from ripresa.finished as f where f.id = v_holder
          union all
          select o.headers from ripresa.finished_overflow as o where o.id = v_holder
          limit 1) as h;
    if found then
      if v_headers ->> 'ripresa-schedule' is not distinct from p_s.name
         and v_headers ->> 'ripresa-fire-at' is not distinct from v_fire then
        o_task_id := v_holder;
        o_status := 'existed';
        return;
      end if;
      insert into ripresa.maintenance_errors (id, at, job, task_id, sqlstate, message)
      values (ripresa.uuidv7(), p_now, 'schedules', v_holder, '23505', format(
        'schedule %s: the key of its occurrence at %s is held by task %s, which is not that occurrence; the occurrence is dropped',
        p_s.name, v_fire, v_holder));
      o_status := 'dropped';
      return;
    end if;
    if v_expires > p_now then
      o_task_id := v_holder;
      o_status := 'existed';
      return;
    end if;
    -- Run out: enqueue_checked takes it over, under the lock held here.
  else
    -- The reservation, made once: it points to the task enqueue_checked inserts with that id, under
    -- this transaction's own lock (no placeholder that it would take over: one row version a key).
    v_id := ripresa.uuidv7();
    insert into ripresa.idempotency_keys (queue, key, task_id, created_at)
    values (p_s.queue, v_key, v_id, p_now)
    on conflict (queue, key) do nothing;
    if not found then
      raise exception 'ripresa: the key of occurrence % of schedule % was reserved meanwhile', v_fire, p_s.name
        using errcode = 'lock_not_available';
    end if;
  end if;
  v_result := ripresa.enqueue_checked(r, p_now, v_id);
  o_task_id := v_result.o_task_id;
  o_status := case when v_result.o_created then 'created' else 'existed' end;
end $$;

-- Sums two reports' counts.
create function ripresa.add_counts(p_a jsonb, p_b jsonb) returns jsonb
language sql immutable
as $$
  select coalesce(jsonb_object_agg(k.key, coalesce((p_a ->> k.key)::bigint, 0) + coalesce((p_b ->> k.key)::bigint, 0)), '{}')
  from (select jsonb_object_keys(p_a) union select jsonb_object_keys(p_b)) as k (key)
$$;

-- Fires a batch of schedules the caller has locked, p_names in the job's due order: one statement
-- reads and plans them; they are admitted in that order while the rows their plans touch fit in one
-- batch's bound (E05's rule f, tick_batch_size): a schedule's own row and parking record, and a task
-- and a key for each occurrence it creates. The first always fits (schedule_pass_cap); from the
-- first that doesn't, they stay due, untouched, for the caller's next batch. Each occurrence is
-- created, oldest first within its schedule, and one statement advances the admitted schedules.
-- Every statement reaches the schedules table through the batch's names, so the cost follows the
-- batch, however many schedules are defined (design rule 4). Returns the counts, with admitted, how
-- many of p_names from the first it handled, and rows, the rows the admitted plans touch.
create function ripresa.fire_schedules(p_names text[], p_now timestamptz) returns jsonb
language plpgsql
as $$
declare
  v_rows ripresa.schedules[];
  v_plans ripresa.schedule_plan[];
  v_places int[];
  v_plan ripresa.schedule_plan;
  v_fire timestamptz;
  v_occ record;
  v_n int := 0;
  v_cost int;
  v_used int := 0;
begin
  -- Ordered aggregates of one input, in p_names's order, each sorting its own input (no Sort node
  -- reads a table): the rows, their plans and their places in p_names pair up by position. Each
  -- schedule, and its last task, probed by its key through a lateral subquery the planner can't
  -- flatten (rule g): left to it, a join reads the whole primary key in a merge join when the
  -- statistics are older than the table.
  select coalesce(array_agg(x.s order by n.i), '{}'),
         coalesce(array_agg(ripresa.plan_schedule(x.s,
           l.id is null or l.state in ('succeeded', 'failed', 'cancelled'), p_now) order by n.i), '{}'),
         coalesce(array_agg(n.i order by n.i), '{}')
  into v_rows, v_plans, v_places
  from unnest(p_names) with ordinality as n (name, i)
  cross join lateral (select s from ripresa.schedules as s where s.name = n.name offset 0) as x
  left join lateral (select t.id, t.state from ripresa.tasks as t where t.id = (x.s).last_task_id offset 0) as l on true
  where (x.s).state = 'active';

  -- Admitted while their rows fit.
  for i in 1 .. cardinality(v_plans) loop
    v_cost := 2 + 2 * cardinality(v_plans[i].fires);
    exit when i > 1 and v_used + v_cost > ripresa.tick_batch_size();
    v_used := v_used + v_cost;
    v_n := i;
  end loop;
  v_rows := v_rows[1:v_n];
  v_plans := v_plans[1:v_n];

  for i in 1 .. v_n loop
    v_plan := v_plans[i];
    v_plan.created := 0;
    v_plan.existed := 0;
    v_plan.dropped := 0;
    foreach v_fire in array v_plan.fires loop
      v_occ := ripresa.create_occurrence(v_rows[i], v_fire, p_now);
      case v_occ.o_status
        when 'created' then
          v_plan.created := v_plan.created + 1;
          v_plan.task := v_occ.o_task_id;
        when 'existed' then
          v_plan.existed := v_plan.existed + 1;
          v_plan.task := v_occ.o_task_id;
        else
          v_plan.dropped := v_plan.dropped + 1;
      end case;
    end loop;
    v_plans[i] := v_plan;
  end loop;

  update ripresa.schedules as s set
    next_fire_at = p.next_fire_at,
    pending_fire_at = p.pending_fire_at,
    pending_since = p.pending_since,
    due_at = p.due_at,
    last_fire_at = p.last_fire_at,
    handled_through = p.handled_through,
    last_task_id = coalesce(p.task, s.last_task_id),
    fired = s.fired + p.created,
    overlapped = s.overlapped + p.overlapped,
    dropped = s.dropped + p.dropped,
    missed_through = coalesce(p.missed_through, s.missed_through)
  from unnest(v_plans) as p
  where s.name = p.name and s.name = any (p_names);
  -- Fired: no longer parked. The job took the batch's parking records before firing it; one
  -- written since and held by another transaction is left, not waited for (E05's rule c).
  delete from ripresa.schedule_parked as k
  where k.name = any (array(select p.name from ripresa.schedule_parked as p
                            where p.name = any (array(select x.name from unnest(v_plans) as x))
                            order by p.name for update skip locked));

  return (
    select jsonb_build_object(
      'processed', count(*),
      'fired', coalesce(sum(p.created), 0),
      'existed', coalesce(sum(p.existed), 0),
      'dropped', coalesce(sum(p.dropped), 0),
      'overlapped', coalesce(sum(p.overlapped), 0),
      'missed', count(*) filter (where p.missed_through is not null),
      'admitted', case when v_n = cardinality(v_places) then cardinality(p_names) else v_places[v_n] end,
      'rows', v_used)
    from unnest(v_plans) as p);
end $$;

-- Handles a schedule that tick couldn't fire. A full queue (RP001) or a key another transaction
-- holds (55P03) isn't the schedule's fault: it stays active with its occurrence due, rechecked
-- after a tenth of the time the occurrence has been due, 1 to 10 seconds: 'backpressure' or
-- 'contended'. Anything else quarantines the schedule, recording the error: 'quarantined' (a
-- time zone the time-zone data no longer has gets an error saying so). When its row can't even
-- be updated, it is parked
-- (ripresa.schedule_parked: passed over until a backoff of 1 s, doubling to an hour, runs out) and
-- the error recorded in ripresa.maintenance_errors: 'parked'; failing that too, 'error'. Opens at
-- most two exception blocks: the second only when the first fails. 40001 and 40P01 propagate, and
-- so does any error ripresa.tick_error_kind calls 'fatal' (E05's rule b).
-- It doesn't wait for the schedule's parking record: the job took it before firing, if there was
-- one, and one written since and held by another transaction is left. A record another
-- transaction is inserting can't be taken beforehand, and parking's insert waits on the unique
-- index for it, so the function runs under a 10 ms lock_timeout: that wait ends in 'error'.
create function ripresa.schedule_failed(p_name text, p_sqlstate text, p_message text, p_now timestamptz)
returns text
language plpgsql
set lock_timeout = '10ms'
as $$
begin
  begin
    delete from ripresa.schedule_parked as k
    where k.name = any (array(select p.name from ripresa.schedule_parked as p where p.name = p_name for update skip locked));
    if p_sqlstate = '22023' and not ripresa.zone_resolves((select s.time_zone from ripresa.schedules as s where s.name = p_name)) then
      p_message := format('time_zone %s no longer resolves in PostgreSQL''s time-zone data (%s): give the schedule a zone that does, '
        || 'after ripresa.refresh_time_zones() if the data changed', quote_literal(
          (select s.time_zone from ripresa.schedules as s where s.name = p_name)), p_message);
    end if;
    if p_sqlstate in ('RP001', '55P03') then
      update ripresa.schedules as s set
        due_at = ripresa.add_ms(p_now, least(greatest(ripresa.ms_between(
          coalesce(least(s.next_fire_at, s.pending_fire_at), p_now), p_now) / 10, 1000), 10000))
      where s.name = p_name;
      return case p_sqlstate when 'RP001' then 'backpressure' else 'contended' end;
    end if;
    update ripresa.schedules as s set
      state = 'quarantined', updated_at = p_now,
      error = jsonb_build_object('type', 'maintenance_error', 'message', left(coalesce(p_message, ''), 4000),
        'job', 'schedules', 'sqlstate', p_sqlstate)
    where s.name = p_name;
    raise warning 'ripresa: tick job schedules quarantined schedule %: % (%)', p_name, p_message, p_sqlstate;
    return 'quarantined';
  exception
    when serialization_failure or deadlock_detected then
      raise;
    when others then
    if ripresa.tick_error_kind(sqlstate) = 'fatal' then
      raise;
    end if;
    begin
      insert into ripresa.schedule_parked as k (name, until, failures, sqlstate, message)
      values (p_name, ripresa.add_ms(p_now, 1000), 1, p_sqlstate, left(p_message, 4000))
      on conflict (name) do update set
        failures = k.failures + 1, sqlstate = excluded.sqlstate, message = excluded.message,
        until = ripresa.add_ms(p_now, least(1000 * power(2, least(k.failures, 12)), 3600000)::bigint);
      insert into ripresa.maintenance_errors (id, at, job, task_id, sqlstate, message)
      values (ripresa.uuidv7(), p_now, 'schedules', null, p_sqlstate,
              format('schedule %s: %s', p_name, p_message));
      raise warning 'ripresa: tick job schedules could not fire or quarantine schedule %, parked: % (%)',
        p_name, p_message, p_sqlstate;
      return 'parked';
    exception
      when serialization_failure or deadlock_detected then
        raise;
      when others then
        if ripresa.tick_error_kind(sqlstate) = 'fatal' then
          raise;
        end if;
        raise warning 'ripresa: tick job schedules could not fire, quarantine or park schedule %: % (%)',
          p_name, p_message, p_sqlstate;
        return 'error';
    end;
  end;
end $$;

-- When the schedules job's next item falls due: the head of schedules_due past the schedules parked
-- until later, or the earliest end of a parking. The head includes the schedules left due because
-- they were locked (their row or parking record held), backed off (a key held, a full queue) or
-- capped. The job reports it, also when another caller holds its lock (E05's rule e).
create function ripresa.schedules_next_due(p_now timestamptz) returns timestamptz
language plpgsql stable
as $$
begin
  return least(
    (select s.due_at from ripresa.schedules as s
     where s.state = 'active' and s.due_at is not null
       and not exists (select 1 from ripresa.schedule_parked as k where k.name = s.name and k.until > p_now)
     order by s.due_at, s.name
     limit 1),
    (select k.until from ripresa.schedule_parked as k where k.until > p_now order by k.until limit 1));
end $$;

-- tick's schedules job, job number 50, in the shape E05 gives every job (contract, "Adding a
-- job"): under its advisory lock, an index probe finds at most 100 due schedules after the
-- previous batch's key, locked FOR NO KEY UPDATE SKIP LOCKED, then their run-out parking records,
-- FOR UPDATE SKIP LOCKED, before anything is written. A schedule whose parking record another
-- transaction holds is passed over at no scope, counted in locked, and stays due, so it never
-- holds back the others (E05's rules c and d). One set-based statement fires the batch in one
-- subtransaction, as many of its schedules, in due order, as the rows they touch allow (E05's rule
-- f: at most tick_batch_size, a schedule's row and parking record and a task and a key for each
-- occurrence; fire_schedules); the rest stay due and are the next batch, after a check of the time
-- budget. Only when a batch's statement raises are its halves retried, down to the bad
-- schedule, which is quarantined, so every other schedule keeps firing (design rule 3); one that
-- can't even be quarantined is parked, so the next calls serve the schedules after it. A part is
-- smaller than half when the scopes left couldn't take a half down to a single schedule and its
-- handling, so a call with four scopes or more always fires a schedule or reaches one's handling,
-- which quarantines or parks it unless even parking fails. It stops between batches on the
-- wall-clock budget, and before any exception block that could take it over p_subxacts (E05's
-- one budget for the whole tick: the caller passes what is left), counting every block it opens,
-- reporting more. Its report has E05's keys (deferred: the schedules it parked) and its own
-- counters; skipped, it reports when its next item falls due.
create function ripresa.tick_schedules(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
set timezone_abbreviations = 'Default'
-- Every statement probes by key or an index head (rule g): generic plans, so an idle call doesn't
-- plan its statements afresh (E09 round 4).
set plan_cache_mode = force_generic_plan
as $$
declare
  v_started timestamptz := clock_timestamp();
  v_names text[];
  v_dues timestamptz[];
  v_n int;
  v_after_due timestamptz := '-infinity';
  v_after_name text := '';
  v_oldest timestamptz;
  v_next timestamptz;
  v_todo int[];
  v_lo int;
  v_hi int;
  v_left int;
  v_counts jsonb := '{"processed": 0, "fired": 0, "existed": 0, "overlapped": 0, "dropped": 0, "missed": 0}';
  v_outcome text;
  v_quarantined int := 0;
  v_contended int := 0;
  v_backpressure int := 0;
  v_parked int := 0;
  v_errors int := 0;
  v_batches int := 0;
  v_split int := 0;
  v_subxacts int := 0;
  v_more boolean := false;
  v_held text[];
  v_skip text[];
  v_prev uuid[];
  v_m int;
  v_locked int := 0;
  v_result jsonb;
  v_admitted int;
  -- The ranges run as batches of their own, lo * 1000 + hi, rather than as halves of one.
  v_tops int[];
  -- The most rows one batch touched (E05's rule f).
  v_batch_rows int := 0;
begin
  if not ripresa.tick_lock(50) then
    return ripresa.tick_skipped(ripresa.schedules_next_due(p_now));
  end if;
  loop
    -- The next batch: an index probe on schedules_due, after the previous batch's key. The
    -- aggregates read the bounded subquery in the index's order, so nothing sorts.
    select coalesce(array_agg(d.name), '{}'), coalesce(array_agg(d.due_at), '{}')
    into v_names, v_dues
    from (
      select s.name, s.due_at from ripresa.schedules as s
      where s.state = 'active' and s.due_at <= p_now and (s.due_at, s.name) > (v_after_due, v_after_name)
        and not exists (select 1 from ripresa.schedule_parked as k where k.name = s.name and k.until > p_now)
      order by s.due_at, s.name
      limit 100
      for no key update of s skip locked) as d;
    v_n := cardinality(v_names);
    exit when v_n = 0;
    v_oldest := coalesce(v_oldest, v_dues[1]);
    v_after_due := v_dues[v_n];
    v_after_name := v_names[v_n];

    -- Then the parking records firing or handling the batch may touch, before anything is written
    -- (E05's rule c): the run-out ones, FOR UPDATE SKIP LOCKED. A schedule with a parking record
    -- this call doesn't hold now (another transaction holds it, or wrote it since the probe) is
    -- passed over, counted in locked, and stays due: no scope is spent on it, and the statements
    -- that write parking records never wait for it.
    v_held := array(select k.name from ripresa.schedule_parked as k
                    where k.name = any (v_names) and k.until <= p_now
                    order by k.name
                    for update skip locked);
    v_skip := array(select k.name from ripresa.schedule_parked as k
                    where k.name = any (v_names) and k.name <> all (v_held));
    if cardinality(v_skip) > 0 then
      v_names := array(select d.name from unnest(v_names) with ordinality as d (name, i)
                       where d.name <> all (v_skip) order by d.i);
      v_locked := v_locked + cardinality(v_skip);
    end if;
    -- Then each schedule's previous occurrence, whose state its overlap decision reads
    -- (fire_schedules; allow reads none). It's another row than the schedule, which a resume or a
    -- finish changes alone, so the schedule's lock doesn't guard it: it's taken FOR SHARE, so that
    -- a snapshot older than a change committed to it since raises 40001 (rule b) instead of
    -- deciding on a state it no longer has, and SKIP LOCKED, so that one another transaction holds
    -- now (a worker finishing it, an administrator resuming it) passes its schedule over, counted
    -- in locked and still due. The lock is taken in a scope rolled back at once, which releases
    -- it: a decision on the state committed when it was taken is right, a change committed later
    -- following the tick, and holding it to commit would make the occurrence's worker wait for the
    -- tick. One scope a batch, charged first (rule a).
    if (select s.name from ripresa.schedules as s
        where s.name = any (v_names) and s.overlap <> 'allow' and s.last_task_id is not null limit 1) is not null then
      if v_subxacts + 1 > p_subxacts then
        v_more := true;
        exit;
      end if;
      v_subxacts := v_subxacts + 1;
      -- Over both places (E17, P1): a finished occurrence is in its bucket or the overflow table,
      -- and a resume moves it back by deleting that row, so its finished row is the one locked: a
      -- snapshot older than the resume raises 40001 on it, and a resume in progress holds it.
      begin
        v_prev := array(select t.id from ripresa.tasks as t
                        where t.id = any (array(select s.last_task_id from ripresa.schedules as s
                                                where s.name = any (v_names) and s.overlap <> 'allow'))
                        order by t.id for share skip locked)
               || array(select f.id from ripresa.finished as f
                        where f.id = any (array(select s.last_task_id from ripresa.schedules as s
                                                where s.name = any (v_names) and s.overlap <> 'allow'))
                        order by f.id for share skip locked)
               || array(select f.id from ripresa.finished_overflow as f
                        where f.id = any (array(select s.last_task_id from ripresa.schedules as s
                                                where s.name = any (v_names) and s.overlap <> 'allow'))
                        order by f.id for share skip locked);
        raise exception using errcode = 'RP9SG', message = 'ripresa: releasing the previous occurrences';
      exception
        when sqlstate 'RP9SG' then
          null;
      end;
      v_skip := array(select s.name from ripresa.schedules as s
                      where s.name = any (v_names) and s.overlap <> 'allow' and s.last_task_id <> all (v_prev)
                        and ((select t.id from ripresa.tasks as t where t.id = s.last_task_id) is not null
                             or (select f.id from ripresa.finished as f where f.id = s.last_task_id) is not null
                             or (select f.id from ripresa.finished_overflow as f where f.id = s.last_task_id) is not null));
      if cardinality(v_skip) > 0 then
        v_names := array(select d.name from unnest(v_names) with ordinality as d (name, i)
                         where d.name <> all (v_skip) order by d.i);
        v_locked := v_locked + cardinality(v_skip);
      end if;
    end if;
    v_m := cardinality(v_names);

    -- One statement for the whole batch; halves, down to single schedules, only when it raises.
    v_todo := case when v_m > 0 then array[1, v_m] else '{}' end;
    v_tops := array[1000 + v_m];
    while cardinality(v_todo) > 0 loop
      v_lo := v_todo[cardinality(v_todo) - 1];
      v_hi := v_todo[cardinality(v_todo)];
      -- The worst case, reserved before entering: one block for a range; for a single schedule,
      -- three (firing it, then handling its failure, then parking it).
      if v_subxacts + (case when v_lo = v_hi then 3 else 1 end) > p_subxacts then
        v_more := true;
        exit;
      end if;
      v_todo := v_todo[1:cardinality(v_todo) - 2];
      v_subxacts := v_subxacts + 1;
      v_batches := v_batches + 1;
      begin
        v_result := ripresa.fire_schedules(v_names[v_lo:v_hi], p_now);
        v_counts := ripresa.add_counts(v_counts, v_result - 'admitted' - 'rows');
        v_batch_rows := greatest(v_batch_rows, (v_result ->> 'rows')::int);
        v_admitted := (v_result ->> 'admitted')::int;
        if v_lo + v_admitted <= v_hi then
          -- The rest of the range didn't fit the batch's bound: it stays due and is the next batch,
          -- unless the time budget is spent.
          v_todo := v_todo || array[v_lo + v_admitted, v_hi];
          v_tops := v_tops || ((v_lo + v_admitted) * 1000 + v_hi);
          if clock_timestamp() >= p_budget_end then
            v_more := true;
            exit;
          end if;
        end if;
      exception
        -- Never caught by a job: the caller runs tick again.
        when serialization_failure or deadlock_detected then
          raise;
        when others then
        -- E05's rule (b): only a schedule's own error, a held row or a full queue (RP001,
        -- backpressure) is handled here, and a drained version (RP004, E11), which quarantines
        -- the schedule. Anything else (resource, connection or configuration
        -- errors) aborts the tick, which the caller runs again.
        if ripresa.tick_error_kind(sqlstate) = 'fatal' and sqlstate not in ('RP001', 'RP004') then
          raise;
        end if;
        if v_lo = v_hi then
          v_outcome := ripresa.schedule_failed(v_names[v_lo], sqlstate, sqlerrm, p_now);
          -- Its blocks: one, and a second when the first failed.
          v_subxacts := v_subxacts + case when v_outcome in ('parked', 'error') then 2 else 1 end;
          case v_outcome
            when 'quarantined' then v_quarantined := v_quarantined + 1;
            when 'contended' then v_contended := v_contended + 1;
            when 'backpressure' then v_backpressure := v_backpressure + 1;
            when 'parked' then v_parked := v_parked + 1; v_errors := v_errors + 1;
            else v_errors := v_errors + 1;
          end case;
        else
          if v_lo * 1000 + v_hi = any (v_tops) then
            v_split := v_split + 1;
          end if;
          -- The left part is processed first: half the range, or at most 2^(scopes left - 3)
          -- schedules, so that halving it further reaches a single schedule with the three scopes
          -- its handling may take. Plain halving would spend four scopes on a poisoned head (100,
          -- 50, 25, 13), park nothing and leave the next call the same work.
          v_left := (v_hi - v_lo + 2) / 2;
          if p_subxacts - v_subxacts >= 3 then
            v_left := least(v_left, 1 << least(p_subxacts - v_subxacts - 3, 20));
          end if;
          v_todo := v_todo || array[v_lo + v_left, v_hi, v_lo, v_lo + v_left - 1];
        end if;
      end;
    end loop;
    exit when v_more or v_n < 100;
    if clock_timestamp() >= p_budget_end then
      v_more := true;
      exit;
    end if;
  end loop;

  v_next := ripresa.schedules_next_due(p_now);
  return jsonb_build_object(
      'processed', (v_counts ->> 'processed')::int, 'quarantined', v_quarantined, 'errors', v_errors,
      'contended', v_contended, 'backpressure', v_backpressure, 'parked', v_parked, 'locked', v_locked,
      'deferred', v_parked,
      'lag_ms', case when v_oldest is not null then greatest(0, ripresa.ms_between(v_oldest, p_now)) end,
      'next_due_at', ripresa.iso(v_next), 'more', v_more, 'batches', v_batches, 'split', v_split,
      'subxacts', v_subxacts, 'batch_rows', v_batch_rows,
      -- The job's own wall-clock time, for the report only.
      'duration_ms', round(extract(epoch from (clock_timestamp() - v_started)) * 1000, 3))
    || (v_counts - 'processed');
end $$;
