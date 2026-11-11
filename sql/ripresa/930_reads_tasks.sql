-- Reads for the CLI and the web UI (E19), part 1: tasks. The contract's "Operator reads (E19)"
-- states their rules; docs/cli.md shows them through the CLI.
--
-- Every list is a keyset page over an index and every count is bounded, so nothing here reads a
-- whole backlog. A call reads at most ripresa.cli_scan_rows() index entries whatever its filters,
-- one budget shared by everything it lists and counts (plus the entry that tells a count it has
-- more, and a lookup or two): when the budget stops a page before it has p_limit rows, it returns
-- what it found, says capped and gives a cursor to go on from; a count stops at its cap or its
-- share of the budget and says so (capped), until E18's incremental metrics exist. Like tick's
-- (contract section 8), the planner settings keep every statement on its index whatever the
-- statistics say; incremental sorts are off too, or a partial index on fewer columns would be read
-- and sorted. Observers and administrators call these (960_roles.sql). Every budgeted read keeps
-- one generic plan a statement (plan_cache_mode, CLI slice 8, item 1): a plan made for the values
-- in hand has the planner read an index's actual end wherever a value lies past the statistics'
-- histogram (get_actual_variable_range), entries the call reads but its charge doesn't count; with
-- statistics taken at 1,000 of 5,001 queues, find_tasks_by_key's first page read 10,006.

-- The states operators list by queue that have no queue-led index of their own (tasks_ready,
-- tasks_finished and the running set serve the others). No ready or running task is in it, so
-- claims, renewals and immediate enqueues never touch it; a delayed enqueue, a retry, a wait, a
-- quarantine and a final failure or cancellation each add one entry.
create index tasks_listed on ripresa.tasks (state, queue, id)
  where state in ('scheduled', 'waiting', 'held', 'quarantined', 'failed', 'cancelled');

-- Index entries one call may read, matching its filters or not: one budget shared by everything
-- the call lists and counts.
create function ripresa.cli_scan_rows() returns int
language sql immutable
as $$ select 10000 $$;

-- How many tasks are in each state, in one queue or in all, within p_budget index entries. Each
-- state in turn may read an equal share of what the states before it left (so each gets at least
-- p_budget / 9, and one behind small states gets what they didn't need), the bounded states first
-- and ready last, so the backlog gets what's left. A count stops at p_cap or at its share, and
-- capped says it stopped: one more entry than the count tells, which is on top of the budget, as
-- the contract's rule has it, so what a state leaves the others is the budget less what the
-- states before it counted (CLI review 2, N6: taking that entry out of the later shares left seven
-- of nine states over the cap 1,110 each). No index leads the running set by
-- queue, so a queue's running tasks are counted among the running set's first entries, as many as
-- the share: capped when there are more. read is the entries a count read, that one included.
-- Without p_running, running isn't counted (list_queues reads the running set once a page) and
-- has no row. Rows come in the order task_counts documents. The callers' planner settings are
-- repeated here, since a cached plan doesn't see who calls.
create function ripresa.cli_counts(p_queue text, p_cap int, p_budget int, p_running boolean default true)
returns table (state text, count int, capped boolean, read int)
language plpgsql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
#variable_conflict use_column
declare
  v_states text[] := array['ready', 'scheduled', 'running', 'waiting', 'held', 'quarantined',
                           'failed', 'cancelled', 'finished'];
  -- The counting order, as positions in v_states.
  v_order int[] := array[3, 6, 5, 4, 7, 8, 2, 9, 1];
  v_counts int[] := array_fill(0, array[9]);
  v_capped boolean[] := array_fill(false, array[9]);
  v_read int[] := array_fill(0, array[9]);
  v_left int := greatest(p_budget, 0);
  v_todo int := case when p_running then 9 else 8 end;
  v_state text;
  v_share int;
  v_limit int;
  v_n int;
  v_scan int;
  i int;
  j int;
  v_final boolean := false;
  v_failed int;
  v_cancelled int;
begin
  for i in 1 .. 9 loop
    j := v_order[i];
    v_state := v_states[j];
    continue when v_state = 'running' and not p_running;
    -- Final tasks over both places (E17, P1; L2-B2r, item 2), all three counts in one pass, when
    -- failed's turn comes, on their three shares: the live ones by tasks_finished first (a final
    -- task leaves ripresa.tasks in its final transaction, so they are few), then the finished
    -- tables by id, newest first, whose only indexes are id and parent_id (B, "Partitions and
    -- reads"), so each row's state and queue are checked as it is read and every entry read counts
    -- against the shares, once for all three, as the running set's do against its share.
    continue when v_state in ('cancelled', 'finished') and v_final;
    if v_state = 'failed' then
      v_share := v_left / v_todo * 3;
      v_todo := v_todo - 3;
      v_final := true;
      if p_queue is null then
        select count(*), count(*), count(*) filter (where x.state = 'failed'), count(*) filter (where x.state = 'cancelled')
        into v_scan, v_n, v_failed, v_cancelled from (
          (select t.state from ripresa.tasks as t where t.state in ('succeeded', 'failed', 'cancelled'))
          union all (select t.state from ripresa.cli_finished_rows as t order by t.id desc)
          limit least(v_share, 2147483646) + 1) as x;
      else
        select count(*), count(*) filter (where x.queue = p_queue),
               count(*) filter (where x.queue = p_queue and x.state = 'failed'),
               count(*) filter (where x.queue = p_queue and x.state = 'cancelled')
        into v_scan, v_n, v_failed, v_cancelled from (
          (select t.state, t.queue from ripresa.tasks as t
           where t.state in ('succeeded', 'failed', 'cancelled') and t.queue = p_queue)
          union all (select t.state, t.queue from ripresa.cli_finished_rows as t order by t.id desc)
          limit least(v_share, 2147483646) + 1) as x;
      end if;
      v_counts[7] := least(v_failed, p_cap);
      v_capped[7] := v_failed > p_cap or v_scan > v_share;
      v_counts[8] := least(v_cancelled, p_cap);
      v_capped[8] := v_cancelled > p_cap or v_scan > v_share;
      -- The pass's entries are finished's read (failed and cancelled read none of their own).
      v_counts[9] := least(v_n, p_cap, v_share);
      v_capped[9] := v_n > p_cap or v_scan > v_share;
      v_read[9] := v_scan;
      v_left := greatest(v_left - least(v_scan, v_share), 0);
      continue;
    end if;
    v_share := v_left / v_todo;
    v_limit := least(p_cap, v_share) + 1;
    v_todo := v_todo - 1;
    v_scan := null;
    -- No OR on p_queue anywhere: a generic plan of one couldn't use the queue as an index condition.
    if v_state = 'ready' and p_queue is null then
      select count(*) into v_n from (
        select 1 from ripresa.tasks as t where t.state = 'ready' limit v_limit) as x;
    elsif v_state = 'ready' then
      select count(*) into v_n from (
        select 1 from ripresa.tasks as t where t.state = 'ready' and t.queue = p_queue limit v_limit) as x;
    elsif v_state = 'running' and p_queue is null then
      -- The running set, which worker concurrency bounds.
      select count(*) into v_n from (
        select 1 from ripresa.tasks as t where t.state = 'running' limit v_limit) as x;
    elsif v_state = 'running' then
      select count(*) filter (where x.queue = p_queue), count(*) into v_n, v_scan from (
        select t.queue from ripresa.tasks as t where t.state = 'running' limit least(v_share, 2147483646) + 1) as x;
    elsif p_queue is null then
      -- The literal list proves tasks_listed's predicate whatever v_state is, so a generic plan
      -- uses the index too.
      select count(*) into v_n from (
        select 1 from ripresa.tasks as t
        where t.state = v_state
          and t.state in ('scheduled', 'waiting', 'held', 'quarantined', 'failed', 'cancelled')
        limit v_limit) as x;
    else
      select count(*) into v_n from (
        select 1 from ripresa.tasks as t
        where t.state = v_state and t.queue = p_queue
          and t.state in ('scheduled', 'waiting', 'held', 'quarantined', 'failed', 'cancelled')
        limit v_limit) as x;
    end if;
    if v_scan is null then
      v_counts[j] := least(v_n, v_limit - 1);
      v_capped[j] := v_n >= v_limit;
      v_read[j] := v_n;
    else
      v_counts[j] := least(v_n, p_cap);
      v_capped[j] := v_n > p_cap or v_scan > v_share;
      v_read[j] := v_scan;
    end if;
    -- Less the entry past the share or the cap, which only told the count it has more.
    v_left := greatest(v_left - least(v_read[j], case when v_scan is null then v_limit - 1 else v_share end), 0);
  end loop;
  for j in 1 .. 9 loop
    continue when j = 3 and not p_running;
    state := v_states[j];
    count := v_counts[j];
    capped := v_capped[j];
    read := v_read[j];
    return next;
  end loop;
end $$;

-- How many tasks are in each state, in one queue or in all, counting at most p_cap (1 to 10,000)
-- of each, within the call's budget (ripresa.cli_counts shares it: every live state is counted to
-- at least 1,111, plus the entry that tells it has more); capped is true when the count stopped and
-- there are more. finished counts succeeded, failed and cancelled tasks together, over both places
-- (E17), in one pass on the three final states' shares (at least 3,333 entries; a queue's rows
-- checked as they are read, as the running set's are); failed and cancelled are what that pass found
-- of each: exact when it isn't capped, otherwise capped with no minimum of their own (L2-B2r; the
-- coordinator's decision 2, B3 brief).
create function ripresa_v1.task_counts(p_queue text default null, p_cap int default 10000)
returns table (state text, count int, capped boolean)
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
#variable_conflict use_column
begin
  perform ripresa.check_int('cap', p_cap, 1, 10000);
  if p_queue is not null then
    perform ripresa.check_name('queue', p_queue);
  end if;
  return query select c.state, c.count, c.capped from ripresa.cli_counts(p_queue, p_cap, ripresa.cli_scan_rows()) as c;
end $$;

-- A page's cursor, checked: an object naming the listing it continues (state, queue and task, as
-- the call passes them) and its key, an array of p_len values. Returns the key.
create function ripresa.cli_after(p_after jsonb, p_listing jsonb, p_len int) returns jsonb
language plpgsql stable
as $$
declare
  v_key jsonb;
begin
  if jsonb_typeof(p_after) is distinct from 'object' or (p_after - 'key') <> p_listing then
    perform ripresa.invalid('after', 'must be the cursor of a page of this listing (same state, queue and task)');
  end if;
  v_key := p_after -> 'key';
  if jsonb_typeof(v_key) is distinct from 'array' or jsonb_array_length(v_key) <> p_len then
    perform ripresa.invalid('after', 'must be the cursor of a page of this listing (same state, queue and task)');
  end if;
  return v_key;
end $$;
