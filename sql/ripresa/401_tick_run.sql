-- A job's run through its batches (400_tick.sql has the rules). A job holds one ripresa.tick_run
-- and drives each batch with the same loop (405_tick_promote.sql):
--   v_run := ripresa.tick_batch(v_run, <ids it holds>, <oldest due>, <from its deferrals>);
--   loop
--     v_run := ripresa.tick_next(v_run);           -- a slice, with its scopes charged, or none
--     exit when v_run.lo is null;
--     begin
--       v_run := ripresa.tick_ok(v_run, <its statement on v_run.ids[v_run.lo:v_run.hi]>);
--     exception
--       when serialization_failure or deadlock_detected then raise;
--       when others then
--         if ripresa.tick_error_kind(sqlstate) = 'fatal' then raise; end if;
--         v_run := ripresa.tick_failed(v_run, sqlstate, sqlerrm);
--     end;
--   end loop;
-- A clean batch costs one scope. A batch that raises is retried in halves, down to the bad row,
-- which is quarantined, or reported and deferred: one bad row in 500 costs about twenty scopes.
-- When the budget runs out first, the halving goes on in the next tick where it stopped
-- (tick_bisections, 400_tick.sql), so it costs about the same split over several ticks.

create type ripresa.tick_run as (
  job int,                 -- the job's number, its advisory-lock key
  name text,               -- its name in the report
  budget int,              -- the exception scopes it may open (rule a)
  used int,                -- the scopes it opened
  quarantines boolean,     -- whether a row it can't process is quarantined, or only reported
  now timestamptz,         -- the tick's now
  started timestamptz,     -- the wall clock at its start, for duration_ms
  at timestamptz,          -- the fence time of the current batch, read after its locks
  ids uuid[],              -- the current batch
  todo int[],              -- its slices still to run, as (lo, hi) pairs; the last pair is next
  lo int,                  -- the slice being run, or null
  hi int,
  bad_lo int,              -- the last slice that raised
  bad_hi int,
  bad_known boolean,       -- whether what's left of it is known to raise: none of its rows raised alone
  deferred_batch boolean,  -- whether the batch is the job's deferred rows
  counts jsonb,            -- the job's own counters of rows processed
  extra jsonb,             -- its other counters
  quarantined int,
  errors int,
  locked int,
  deferred int,
  batches int,
  split int,
  oldest timestamptz,      -- the due time of the oldest due item found
  more boolean,            -- stopped on a budget with work left
  -- What the job reserved for the move of each of the batch's ids, should its transition end it
  -- final (rule f; tick_prefix, 400_tick.sql): n >= 0, n rows to move its history; n < 0, its
  -- history kept pending, -n - 1 rows (history_move_out, 070_history.sql). Null: none, so a move
  -- in the batch keeps all its history pending.
  moves int[]
);

create function ripresa.tick_start(
  p_job int, p_name text, p_budget int, p_quarantines boolean, p_now timestamptz, p_counts jsonb)
returns ripresa.tick_run
language plpgsql volatile
as $$
declare
  v_run ripresa.tick_run;
begin
  v_run := row(p_job, p_name, greatest(coalesce(p_budget, 0), 0), 0, p_quarantines, p_now,
    clock_timestamp(), null, '{}', '{}', null, null, null, null, false, false, p_counts, '{}', 0, 0, 0,
    0, 0, 0, null, false, null);
  return v_run;
end $$;

-- Starts a batch: p_ids, whose rows the job holds, related rows included; p_due, the oldest due
-- time among them. Reads the fence clock, after the locks. A deferred batch that holds every row
-- of the halving the budget cut short (tick_bisections) goes on with it: those rows, known to
-- raise, are halved at once (counted in split) and run first, then the rows before and after them,
-- each a slice; when the batch's order scatters them, the whole batch is halved at once.
create function ripresa.tick_batch(
  p_run ripresa.tick_run, p_ids uuid[], p_due timestamptz, p_deferred boolean)
returns ripresa.tick_run
language plpgsql
as $$
declare
  v_n int := cardinality(coalesce(p_ids, '{}'));
  v_known uuid[];
  v_lo int;
  v_hi int;
  v_found int;
begin
  p_run.ids := coalesce(p_ids, '{}');
  -- The caller sets the batch's reservations after this (tick_prefix's o_moves), when it has any.
  p_run.moves := null;
  p_run.todo := case when v_n > 0 then array[1, v_n] else '{}' end;
  p_run.bad_lo := null;
  p_run.bad_hi := null;
  p_run.bad_known := false;
  p_run.deferred_batch := p_deferred;
  p_run.oldest := least(p_run.oldest, p_due);
  if p_deferred then
    delete from ripresa.tick_bisections as b where b.job = p_run.job returning b.ids into v_known;
  end if;
  if v_known is not null then
    select min(i.o), max(i.o), count(*) into v_lo, v_hi, v_found
    from unnest(p_run.ids) with ordinality as i(id, o) where i.id = any (v_known);
    if v_found > 0 and v_found = cardinality(v_known) then
      if v_hi - v_lo + 1 > v_found then
        v_lo := 1;
        v_hi := v_n;
      end if;
      -- The last pair runs first: the left half, as in tick_failed.
      p_run.todo := case when v_hi < v_n then array[v_hi + 1, v_n] else '{}' end
        || case when v_lo > 1 then array[1, v_lo - 1] else '{}' end
        || case when v_lo < v_hi then array[(v_lo + v_hi) / 2 + 1, v_hi, v_lo, (v_lo + v_hi) / 2]
                else array[v_lo, v_lo] end;
      p_run.bad_lo := v_lo;
      p_run.bad_hi := v_hi;
      p_run.bad_known := true;
      if v_lo < v_hi then
        p_run.split := p_run.split + 1;
      end if;
    end if;
  end if;
  p_run.at := ripresa.fence_now();
  return p_run;
end $$;

-- The next slice to run, in lo and hi, with its scope charged, and for a single row a second one
-- kept for its quarantine, which tick_failed charges once the quarantine opens it. lo is null when
-- the batch is done, or when the budget can't cover the slice: then the job stops with more =
-- true, and what's left of the last slice that raised is deferred, due at once, so the next tick
-- starts there instead of halving the same batch again; when it's known to raise, also as the
-- job's halving to go on with (tick_bisections), which the next tick's first batch halves at once.
create function ripresa.tick_next(p_run ripresa.tick_run) returns ripresa.tick_run
language plpgsql
as $$
declare
  v_n int := cardinality(p_run.todo);
  v_lo int;
  v_hi int;
  v_left uuid[];
begin
  p_run.lo := null;
  p_run.hi := null;
  if v_n = 0 then
    return p_run;
  end if;
  v_lo := p_run.todo[v_n - 1];
  v_hi := p_run.todo[v_n];
  if p_run.used + (case when v_lo = v_hi and p_run.quarantines then 2 else 1 end) > p_run.budget then
    p_run.more := true;
    if p_run.bad_lo is not null then
      v_left := array(
        select p_run.ids[g]
        from generate_series(1, v_n / 2) as s(k)
        cross join lateral generate_series(p_run.todo[2 * s.k - 1], p_run.todo[2 * s.k]) as g
        where p_run.todo[2 * s.k - 1] >= p_run.bad_lo and p_run.todo[2 * s.k] <= p_run.bad_hi);
      p_run.deferred := p_run.deferred + ripresa.tick_defer(p_run.job, v_left, p_run.now, 0, false, 'suspect', null, null);
      if p_run.bad_known and cardinality(v_left) > 0 then
        insert into ripresa.tick_bisections as b (job, ids) values (p_run.job, v_left)
        on conflict (job) do update set ids = excluded.ids;
      else
        delete from ripresa.tick_bisections as b where b.job = p_run.job;
      end if;
    end if;
    p_run.todo := '{}';
    return p_run;
  end if;
  p_run.todo := p_run.todo[1:v_n - 2];
  p_run.lo := v_lo;
  p_run.hi := v_hi;
  -- The moves the slice's statement may make write no more than the job reserved for its rows
  -- (rule f; history_move_out, 070_history.sql). Set outside the slice's scope, so a slice that
  -- raises and is halved starts each half with that half's reservation again.
  perform set_config('ripresa.move_allowance', coalesce((
    select sum(case when p_run.moves[g] >= 0 then p_run.moves[g] else -p_run.moves[g] - 1 end)
    from generate_series(v_lo, v_hi) as g), 0)::text, true);
  perform set_config('ripresa.move_hold', coalesce((
    select string_agg(p_run.ids[g]::text, ',') from generate_series(v_lo, v_hi) as g
    where p_run.moves[g] < 0), ''), true);
  p_run.used := p_run.used + 1;
  p_run.batches := p_run.batches + 1;
  return p_run;
end $$;

-- After a slice's statement ran: its counters; a deferred row it processed is done with (each
-- deferral found by its key, tick_undefer).
create function ripresa.tick_ok(p_run ripresa.tick_run, p_counts jsonb) returns ripresa.tick_run
language plpgsql
as $$
begin
  p_run.counts := ripresa.tick_add_counts(p_run.counts, p_counts);
  if p_run.deferred_batch then
    perform ripresa.tick_undefer(p_run.job, p_run.ids[p_run.lo:p_run.hi]);
  end if;
  return p_run;
end $$;

-- After a slice's statement raised a row's own error ('data' or 'locked'; the job re-raised any
-- other): halves the slice, or deals with its single row. A row whose related row is held is
-- skipped and tried again in a second; a bad row is quarantined when the job quarantines and that
-- works, else reported in maintenance_errors and deferred with a backoff (rule d).
create function ripresa.tick_failed(p_run ripresa.tick_run, p_sqlstate text, p_message text)
returns ripresa.tick_run
language plpgsql
as $$
declare
  v_id uuid;
  v_mid int;
  v_outcome text := 'failed';
begin
  if p_run.lo < p_run.hi then
    if p_run.lo = 1 and p_run.hi = cardinality(p_run.ids) then
      p_run.split := p_run.split + 1;
    end if;
    v_mid := (p_run.lo + p_run.hi) / 2;
    -- The left half runs first.
    p_run.todo := p_run.todo || array[v_mid + 1, p_run.hi, p_run.lo, v_mid];
    p_run.bad_lo := p_run.lo;
    p_run.bad_hi := p_run.hi;
    -- A row's own error raises again; a held row may not.
    p_run.bad_known := ripresa.tick_error_kind(p_sqlstate) = 'data';
    return p_run;
  end if;
  -- The row that raised is dealt with here: what's left of the slice may be clean.
  p_run.bad_known := false;
  v_id := p_run.ids[p_run.lo];
  if ripresa.tick_error_kind(p_sqlstate) = 'locked' then
    v_outcome := 'locked';
  elsif p_run.quarantines then
    -- tick_next kept this scope with the row's own. Every outcome but 'held' opened it, a 55P03
    -- caught inside it ('locked') included.
    v_outcome := ripresa.quarantine_row(v_id, p_run.name, p_sqlstate, p_message, p_run.at);
    if v_outcome = 'held' then
      v_outcome := 'locked';
    else
      p_run.used := p_run.used + 1;
    end if;
  end if;
  case v_outcome
    when 'quarantined' then
      p_run.quarantined := p_run.quarantined + 1;
      delete from ripresa.tick_deferrals as d where d.job = p_run.job and d.task_id = v_id;
    when 'locked' then
      p_run.locked := p_run.locked + 1;
      perform ripresa.tick_defer(p_run.job, array[v_id], p_run.now, 1000, false, 'locked', p_sqlstate, p_message);
    else
      p_run.errors := p_run.errors + 1;
      p_run.deferred := p_run.deferred + 1;
      perform ripresa.maintenance_error(p_run.name, v_id, p_sqlstate, p_message, p_run.now);
      perform ripresa.tick_defer(p_run.job, array[v_id], p_run.now, 1000, true, 'failed', p_sqlstate, p_message);
  end case;
  return p_run;
end $$;

-- A job's report (contract section 8): the standard keys, then the job's own counters and p_extra.
-- next_due_at is p_next, the job's own probe, which folds its deferred rows.
create function ripresa.tick_report(p_run ripresa.tick_run, p_next timestamptz, p_extra jsonb)
returns jsonb
language plpgsql volatile
as $$
begin
  -- The job's slices are over: a final transition later in the transaction moves under its bound alone.
  perform set_config('ripresa.move_allowance', '', true);
  perform set_config('ripresa.move_hold', '', true);
  return jsonb_build_object(
    'processed', (select coalesce(sum(c.value::int), 0) from jsonb_each_text(p_run.counts) as c),
    'quarantined', p_run.quarantined, 'errors', p_run.errors, 'locked', p_run.locked,
    'deferred', p_run.deferred,
    'lag_ms', case when p_run.oldest is not null then greatest(0, ripresa.ms_between(p_run.oldest, p_run.now)) end,
    'next_due_at', ripresa.iso(p_next),
    'more', p_run.more, 'batches', p_run.batches, 'split', p_run.split, 'subxacts', p_run.used,
    -- The job's own wall-clock time: the one other use of the wall clock, for the report only.
    'duration_ms', round(extract(epoch from (clock_timestamp() - p_run.started)) * 1000, 3)
  ) || p_run.counts || p_run.extra || coalesce(p_extra, '{}');
end $$;
