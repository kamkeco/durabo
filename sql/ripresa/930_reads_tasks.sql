-- Reads for the CLI and the web UI (E19), part 1: tasks. Documented in docs/cli.md.
--
-- Every list is a keyset page over an index and every count is bounded, so nothing here reads a
-- whole backlog. A page reads at most ripresa.cli_scan_rows() index entries whatever its filters:
-- when that bound stops it before it has p_limit rows, it returns what it found and a cursor to go
-- on from. A count stops at its cap and says so (capped), until E18's incremental metrics exist.
-- Like tick's (contract section 8), the planner settings keep every statement on its index
-- whatever the statistics say; incremental sorts are off too, or a partial index on fewer columns
-- would be read and sorted. Observers and administrators call these (960_roles.sql).

-- The states operators list by queue that have no queue-led index of their own (tasks_ready,
-- tasks_finished and the running set serve the others). No ready or running task is in it, so
-- claims, renewals and immediate enqueues never touch it; a delayed enqueue, a retry, a wait, a
-- quarantine and a final failure or cancellation each add one entry.
create index tasks_listed on ripresa.tasks (state, queue, id)
  where state in ('scheduled', 'waiting', 'held', 'quarantined', 'failed', 'cancelled');

-- Index entries one page may read, matching its filters or not.
create function ripresa.cli_scan_rows() returns int
language sql immutable
as $$ select 10000 $$;

-- How many tasks are in each state, in one queue or in all, counting at most p_cap (1 to 10,000)
-- of each; capped is true when there are more. finished counts succeeded, failed and cancelled
-- tasks together, as tasks_finished holds them; failed and cancelled are also counted alone.
create function ripresa_v1.task_counts(p_queue text default null, p_cap int default 10000)
returns table (state text, count int, capped boolean)
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
as $$
#variable_conflict use_column
declare
  v_state text;
  v_n int;
begin
  perform ripresa.check_int('cap', p_cap, 1, 10000);
  if p_queue is not null then
    perform ripresa.check_name('queue', p_queue);
  end if;
  -- No OR on p_queue anywhere: a generic plan of one couldn't use the queue as an index condition.
  foreach v_state in array array['ready', 'scheduled', 'running', 'waiting', 'held', 'quarantined',
                                 'failed', 'cancelled', 'finished'] loop
    if v_state = 'ready' and p_queue is null then
      select count(*) into v_n from (
        select 1 from ripresa.tasks as t where t.state = 'ready' limit p_cap + 1) as x;
    elsif v_state = 'ready' then
      select count(*) into v_n from (
        select 1 from ripresa.tasks as t where t.state = 'ready' and t.queue = p_queue limit p_cap + 1) as x;
    elsif v_state = 'running' and p_queue is null then
      -- The running set, which worker concurrency bounds.
      select count(*) into v_n from (
        select 1 from ripresa.tasks as t where t.state = 'running' limit p_cap + 1) as x;
    elsif v_state = 'running' then
      select count(*) into v_n from (
        select 1 from ripresa.tasks as t where t.state = 'running' and t.queue = p_queue limit p_cap + 1) as x;
    elsif v_state = 'finished' and p_queue is null then
      select count(*) into v_n from (
        select 1 from ripresa.tasks as t
        where t.state in ('succeeded', 'failed', 'cancelled') limit p_cap + 1) as x;
    elsif v_state = 'finished' then
      select count(*) into v_n from (
        select 1 from ripresa.tasks as t
        where t.state in ('succeeded', 'failed', 'cancelled') and t.queue = p_queue limit p_cap + 1) as x;
    elsif p_queue is null then
      -- The literal list proves tasks_listed's predicate whatever v_state is, so a generic plan
      -- uses the index too.
      select count(*) into v_n from (
        select 1 from ripresa.tasks as t
        where t.state = v_state
          and t.state in ('scheduled', 'waiting', 'held', 'quarantined', 'failed', 'cancelled')
        limit p_cap + 1) as x;
    else
      select count(*) into v_n from (
        select 1 from ripresa.tasks as t
        where t.state = v_state and t.queue = p_queue
          and t.state in ('scheduled', 'waiting', 'held', 'quarantined', 'failed', 'cancelled')
        limit p_cap + 1) as x;
    end if;
    state := v_state;
    count := least(v_n, p_cap);
    capped := v_n > p_cap;
    return next;
  end loop;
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
