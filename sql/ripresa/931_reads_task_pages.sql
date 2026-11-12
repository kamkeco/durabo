-- Reads for the CLI and the web UI (E19), part 2: pages of tasks (930_reads_tasks.sql explains
-- the bounds).

-- A task as a page shows it: no payload, headers, result or error beyond the error's type; moved
-- says it is a finished table's (E17, P1).
create view ripresa.cli_task_rows as
  select t.id, t.queue, t.task, t.state, t.handler_version, t.priority, t.run_at, t.claim_rank,
         t.enqueued_at, t.started_at, t.finished_at, t.epoch, t.failures, t.max_attempts,
         t.cancel_requested, t.parent_id, t.error ->> 'type' as error_type, t.worker_id, t.losses, false as moved
  from ripresa.tasks as t;

-- Finished tasks as a page shows them, over both finished tables (E17, P1; L2-B2r, item 2). The
-- finished tables have only their id and parent_id indexes (B, "Partitions and reads"), so a
-- listing reads them by id, newest enqueued first, a merge of every partition's index, and checks
-- state, queue and task row by row, within the budget.
create view ripresa.cli_finished_rows as
  select t.id, t.queue, t.task, t.state, t.handler_version, t.priority, t.run_at, t.claim_rank,
         t.enqueued_at, t.started_at, t.finished_at, t.epoch, t.failures, t.max_attempts,
         t.cancel_requested, t.parent_id, t.error ->> 'type' as error_type, t.worker_id, t.losses, true as moved
  from ripresa.finished as t
  union all
  select t.id, t.queue, t.task, t.state, t.handler_version, t.priority, t.run_at, t.claim_rank,
         t.enqueued_at, t.started_at, t.finished_at, t.epoch, t.failures, t.max_attempts,
         t.cancel_requested, t.parent_id, t.error ->> 'type' as error_type, t.worker_id, t.losses, true as moved
  from ripresa.finished_overflow as t;

-- Every task, live and finished: listings by id and a parent's children by (parent_id, id) merge
-- the places' indexes in one ordered scan, so a page boundary between live and finished rows, or
-- a task that finishes between two pages (its id unchanged), keeps the keyset exact.
create view ripresa.cli_all_rows as
  select * from ripresa.cli_task_rows
  union all
  select * from ripresa.cli_finished_rows;

-- The lowest UUIDv7 of the millisecond p_at falls in (ids are UUIDv7, their first 48 bits the
-- enqueue's Unix time in ms): an enqueue-time bound as an id bound, clamped to 1970 and to 48 bits.
create function ripresa.cli_uuid_at(p_at timestamptz) returns uuid
language sql immutable
as $$
  select (lpad(to_hex(least(greatest(floor(extract(epoch from p_at) * 1000), 0), 281474976710655)::bigint), 12, '0')
          || '00000000000000000000')::uuid
$$;

-- A page of tasks. Without p_state, every task by id descending (ids are UUIDv7: newest enqueued
-- first); ready tasks in claim order (queue, task, version, claim rank: contract section 7);
-- running ones by id; succeeded ones by queue descending, most recently finished first; any other
-- state by queue descending, then id descending (CLI review 2, N3). p_queue and p_task narrow the
-- page, p_limit is 1 to 1,000, and p_after is the previous page's next. p_filters (CLI slice 6,
-- item 11) narrows it further: parent (a task id: its children, by id descending, through
-- tasks_children (parent_id, id)), worker (a worker id: running tasks only, the running set read
-- within the budget), error_type, version (an index condition on tasks_ready's prefix with a queue
-- and a task), enqueued_after and enqueued_before (an id range on UUIDv7 ids, inclusive and
-- exclusive, to the millisecond: an index condition on every listing by id, the listed states with
-- a queue and a parent's children; for finished tasks with a queue, enqueued_after also bounds
-- finished_at, which no task enqueued after it can precede). Returns {"tasks": [...], "next":
-- cursor or null, "scanned": entries read, "capped": boolean}: next is null once the listing is
-- exhausted, and carries the listing with its filters. A filter the index can't apply (a task
-- without a queue, a queue without a state, an error type...) is checked row by row, so a page
-- that reads ripresa.cli_scan_rows() entries stops with fewer than p_limit tasks, perhaps none,
-- says capped and gives a next to go on from.
create function ripresa_v1.list_tasks(p_queue text default null, p_state text default null,
  p_task text default null, p_after jsonb default null, p_limit int default 50, p_filters jsonb default '{}')
returns jsonb
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
declare
  v_listing jsonb := jsonb_build_object('state', p_state, 'queue', p_queue, 'task', p_task);
  -- JSON null, a last page's next, is no cursor.
  v_after jsonb := nullif(p_after, 'null'::jsonb);
  v_kind text;
  v_key jsonb;
  c refcursor;
  r record;
  v_peek record;
  v_items jsonb[] := '{}';
  v_n int := 0;
  v_scanned int := 0;
  v_scan int := ripresa.cli_scan_rows();
  v_done boolean := false;
  v_next jsonb;
  k_queue text;
  k_task text;
  k_version int;
  k_rank timestamptz;
  k_run timestamptz;
  k_at timestamptz;
  k_id uuid;
  v_filters jsonb;
  v jsonb;
  f_parent uuid;
  f_worker uuid;
  f_error text;
  f_version int;
  f_from timestamptz;
  f_to timestamptz;
  -- The enqueue-time range as ids (the whole id space when not given), and enqueued_after as a
  -- lower bound of finished_at.
  v_lo uuid := '00000000-0000-0000-0000-000000000000';
  v_hi uuid := 'ffffffff-ffff-ffff-ffff-ffffffffffff';
  v_from_at timestamptz := '-infinity';
  -- The cursor is in a final state's finished rows (E17).
  v_moved boolean := false;
begin
  perform ripresa.check_int('limit', p_limit, 1, 1000);
  if p_queue is not null then
    perform ripresa.check_name('queue', p_queue);
  end if;
  if p_task is not null then
    perform ripresa.check_name('task', p_task);
  end if;
  if p_state is not null and p_state not in ('scheduled', 'ready', 'held', 'running', 'waiting',
                                             'quarantined', 'succeeded', 'failed', 'cancelled') then
    perform ripresa.invalid('state', 'must be one of scheduled, ready, held, running, waiting, quarantined, succeeded, failed, cancelled');
  end if;
  v_filters := ripresa.check_options('filters', p_filters,
    array['parent', 'worker', 'error_type', 'version', 'enqueued_after', 'enqueued_before']);
  v := ripresa.opt(v_filters, 'parent');
  if v is not null then
    f_parent := ripresa.json_uuid('filters.parent', v);
  end if;
  v := ripresa.opt(v_filters, 'worker');
  if v is not null then
    f_worker := ripresa.json_uuid('filters.worker', v);
    if p_state is distinct from 'running' and p_state is not null then
      perform ripresa.invalid('filters.worker', 'filters running tasks only: give state running, or no state');
    end if;
  end if;
  v := ripresa.opt(v_filters, 'error_type');
  if v is not null then
    f_error := ripresa.json_text('filters.error_type', v, 255);
  end if;
  v := ripresa.opt(v_filters, 'version');
  if v is not null then
    f_version := ripresa.json_int('filters.version', v, 1, 2147483647);
  end if;
  v := ripresa.opt(v_filters, 'enqueued_after');
  if v is not null then
    f_from := ripresa.json_timestamp('filters.enqueued_after', v);
    v_lo := ripresa.cli_uuid_at(f_from);
    v_from_at := f_from;
  end if;
  v := ripresa.opt(v_filters, 'enqueued_before');
  if v is not null then
    f_to := ripresa.json_timestamp('filters.enqueued_before', v);
    v_hi := ripresa.cli_uuid_at(f_to);
  end if;
  -- The cursor carries the filters with the listing, so a page goes on only with the same ones.
  v_listing := v_listing || jsonb_strip_nulls(jsonb_build_object('parent', f_parent, 'worker', f_worker,
    'error_type', f_error, 'version', f_version, 'enqueued_after', ripresa.iso(f_from), 'enqueued_before', ripresa.iso(f_to)));
  v_kind := case when f_parent is not null then 'parent' when f_worker is not null then 'running'
                 when p_state is null then 'all' when p_state in ('ready', 'running', 'succeeded') then p_state else 'listed' end;

  if v_after is not null then
    -- A final state's listing reads the live rows first, by their index, then the finished tables by
    -- id: a cursor into the finished rows is their id alone.
    v_key := ripresa.cli_after(v_after, v_listing,
      case when v_kind in ('succeeded', 'listed') and p_state in ('succeeded', 'failed', 'cancelled')
                and jsonb_typeof(v_after -> 'key') = 'array' and jsonb_array_length(v_after -> 'key') = 1 then 1
           else case v_kind when 'ready' then 6 when 'succeeded' then 3 when 'listed' then 2 else 1 end end);
    if v_kind in ('succeeded', 'listed') and jsonb_array_length(v_key) = 1 then
      v_moved := true;
      k_id := ripresa.json_uuid('after', v_key -> 0);
    elsif v_kind in ('all', 'running', 'parent') then
      k_id := ripresa.json_uuid('after', v_key -> 0);
    elsif v_kind = 'listed' then
      k_queue := ripresa.json_name('after', v_key -> 0);
      k_id := ripresa.json_uuid('after', v_key -> 1);
    elsif v_kind = 'ready' then
      k_queue := ripresa.json_name('after', v_key -> 0);
      k_task := ripresa.json_name('after', v_key -> 1);
      k_version := ripresa.json_int('after', v_key -> 2, 1, 2147483647);
      k_rank := ripresa.json_timestamp('after', v_key -> 3);
      k_run := ripresa.json_timestamp('after', v_key -> 4);
      k_id := ripresa.json_uuid('after', v_key -> 5);
    else
      k_queue := ripresa.json_name('after', v_key -> 0);
      k_at := ripresa.json_timestamp('after', v_key -> 1);
      k_id := ripresa.json_uuid('after', v_key -> 2);
    end if;
  end if;

  -- One static statement per listing, page and filter: every condition here is an index
  -- condition (no OR, no filter the scan would apply unseen); the rest is checked below. The id
  -- range is one wherever the listing's index has the id next (the whole id space without one).
  -- Every task, and a parent's children, over both places (E17): one merge of the places' indexes.
  if v_kind = 'all' and v_after is null then
    open c for select * from ripresa.cli_all_rows as t where t.id >= v_lo and t.id < v_hi order by t.id desc limit v_scan + 1;
  elsif v_kind = 'all' then
    open c for select * from ripresa.cli_all_rows as t where t.id < k_id and t.id >= v_lo and t.id < v_hi order by t.id desc limit v_scan + 1;
  elsif v_kind = 'parent' and v_after is null then
    open c for select * from ripresa.cli_all_rows as t where t.parent_id = f_parent and t.id >= v_lo and t.id < v_hi
      order by t.parent_id desc, t.id desc limit v_scan + 1;
  elsif v_kind = 'parent' then
    open c for select * from ripresa.cli_all_rows as t where t.parent_id = f_parent and t.id < k_id and t.id >= v_lo and t.id < v_hi
      order by t.parent_id desc, t.id desc limit v_scan + 1;
  -- A final state's listing past its live rows: the finished tables by id, after the cursor's.
  elsif v_moved then
    open c for select * from ripresa.cli_finished_rows as t where t.id < k_id and t.id >= v_lo and t.id < v_hi
      order by t.id desc limit v_scan + 1;
  elsif v_kind = 'running' and v_after is null then
    open c for select * from ripresa.cli_task_rows as t where t.state = 'running' and t.id >= v_lo and t.id < v_hi order by t.id limit v_scan + 1;
  elsif v_kind = 'running' then
    open c for select * from ripresa.cli_task_rows as t where t.state = 'running' and t.id > k_id and t.id >= v_lo and t.id < v_hi
      order by t.id limit v_scan + 1;
  elsif v_kind = 'ready' and f_version is not null and p_queue is not null and p_task is not null and v_after is null then
    open c for select * from ripresa.cli_task_rows as t where t.state = 'ready' and t.queue = p_queue and t.task = p_task
      and t.handler_version = f_version
      order by t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id limit v_scan + 1;
  elsif v_kind = 'ready' and f_version is not null and p_queue is not null and p_task is not null then
    open c for select * from ripresa.cli_task_rows as t where t.state = 'ready' and t.queue = p_queue and t.task = p_task
      and t.handler_version = f_version and (t.claim_rank, t.run_at, t.id) > (k_rank, k_run, k_id)
      order by t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id limit v_scan + 1;
  elsif v_kind = 'ready' and p_queue is null and v_after is null then
    open c for select * from ripresa.cli_task_rows as t where t.state = 'ready'
      order by t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id limit v_scan + 1;
  elsif v_kind = 'ready' and p_queue is null then
    open c for select * from ripresa.cli_task_rows as t where t.state = 'ready'
      and (t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id) > (k_queue, k_task, k_version, k_rank, k_run, k_id)
      order by t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id limit v_scan + 1;
  elsif v_kind = 'ready' and p_task is null and v_after is null then
    open c for select * from ripresa.cli_task_rows as t where t.state = 'ready' and t.queue = p_queue
      order by t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id limit v_scan + 1;
  elsif v_kind = 'ready' and p_task is null then
    open c for select * from ripresa.cli_task_rows as t where t.state = 'ready' and t.queue = p_queue
      and (t.task, t.handler_version, t.claim_rank, t.run_at, t.id) > (k_task, k_version, k_rank, k_run, k_id)
      order by t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id limit v_scan + 1;
  elsif v_kind = 'ready' and v_after is null then
    open c for select * from ripresa.cli_task_rows as t where t.state = 'ready' and t.queue = p_queue and t.task = p_task
      order by t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id limit v_scan + 1;
  elsif v_kind = 'ready' then
    open c for select * from ripresa.cli_task_rows as t where t.state = 'ready' and t.queue = p_queue and t.task = p_task
      and (t.handler_version, t.claim_rank, t.run_at, t.id) > (k_version, k_rank, k_run, k_id)
      order by t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id limit v_scan + 1;
  -- Final states over both places (E17, P1): the live rows by their index first (a final task
  -- leaves ripresa.tasks in its final transaction, so they are few), then the finished tables by id,
  -- newest enqueued first, each statement one Append in that order.
  elsif v_kind = 'succeeded' and p_queue is null and v_after is null then
    open c for (select * from ripresa.cli_task_rows as t where t.state in ('succeeded', 'failed', 'cancelled')
      order by t.queue desc, t.finished_at desc, t.id desc)
      union all (select * from ripresa.cli_finished_rows as t where t.id >= v_lo and t.id < v_hi order by t.id desc)
      limit v_scan + 1;
  elsif v_kind = 'succeeded' and p_queue is null then
    open c for (select * from ripresa.cli_task_rows as t where t.state in ('succeeded', 'failed', 'cancelled')
      and (t.queue, t.finished_at, t.id) < (k_queue, k_at, k_id)
      order by t.queue desc, t.finished_at desc, t.id desc)
      union all (select * from ripresa.cli_finished_rows as t where t.id >= v_lo and t.id < v_hi order by t.id desc)
      limit v_scan + 1;
  -- A task finishes after its enqueue: enqueued_after bounds finished_at from below, so the page
  -- ends where finished_at passes it (and the finished tables' ids from below).
  elsif v_kind = 'succeeded' and v_after is null then
    open c for (select * from ripresa.cli_task_rows as t where t.state in ('succeeded', 'failed', 'cancelled')
      and t.queue = p_queue and t.finished_at >= v_from_at order by t.queue desc, t.finished_at desc, t.id desc)
      union all (select * from ripresa.cli_finished_rows as t where t.id >= v_lo and t.id < v_hi order by t.id desc)
      limit v_scan + 1;
  elsif v_kind = 'succeeded' then
    open c for (select * from ripresa.cli_task_rows as t where t.state in ('succeeded', 'failed', 'cancelled')
      and t.queue = p_queue and (t.finished_at, t.id) < (k_at, k_id) and t.finished_at >= v_from_at
      order by t.queue desc, t.finished_at desc, t.id desc)
      union all (select * from ripresa.cli_finished_rows as t where t.id >= v_lo and t.id < v_hi order by t.id desc)
      limit v_scan + 1;
  elsif p_state in ('failed', 'cancelled') and p_queue is null and v_after is null then
    open c for (select * from ripresa.cli_task_rows as t where t.state = p_state
      and t.state in ('scheduled', 'waiting', 'held', 'quarantined', 'failed', 'cancelled')
      order by t.state desc, t.queue desc, t.id desc)
      union all (select * from ripresa.cli_finished_rows as t where t.id >= v_lo and t.id < v_hi order by t.id desc)
      limit v_scan + 1;
  elsif p_state in ('failed', 'cancelled') and p_queue is null then
    open c for (select * from ripresa.cli_task_rows as t where t.state = p_state
      and t.state in ('scheduled', 'waiting', 'held', 'quarantined', 'failed', 'cancelled')
      and (t.queue, t.id) < (k_queue, k_id) order by t.state desc, t.queue desc, t.id desc)
      union all (select * from ripresa.cli_finished_rows as t where t.id >= v_lo and t.id < v_hi order by t.id desc)
      limit v_scan + 1;
  elsif p_state in ('failed', 'cancelled') and v_after is null then
    open c for (select * from ripresa.cli_task_rows as t where t.state = p_state and t.queue = p_queue
      and t.state in ('scheduled', 'waiting', 'held', 'quarantined', 'failed', 'cancelled') and t.id >= v_lo and t.id < v_hi
      order by t.state desc, t.queue desc, t.id desc)
      union all (select * from ripresa.cli_finished_rows as t where t.id >= v_lo and t.id < v_hi order by t.id desc)
      limit v_scan + 1;
  elsif p_state in ('failed', 'cancelled') then
    open c for (select * from ripresa.cli_task_rows as t where t.state = p_state and t.queue = p_queue
      and t.state in ('scheduled', 'waiting', 'held', 'quarantined', 'failed', 'cancelled') and t.id >= v_lo and t.id < v_hi
      and t.id < k_id order by t.state desc, t.queue desc, t.id desc)
      union all (select * from ripresa.cli_finished_rows as t where t.id >= v_lo and t.id < v_hi order by t.id desc)
      limit v_scan + 1;
  -- The other states are tasks_listed's; its literal list proves the index's predicate.
  elsif p_queue is null and v_after is null then
    open c for select * from ripresa.cli_task_rows as t where t.state = p_state
      and t.state in ('scheduled', 'waiting', 'held', 'quarantined', 'failed', 'cancelled')
      order by t.state desc, t.queue desc, t.id desc limit v_scan + 1;
  elsif p_queue is null then
    open c for select * from ripresa.cli_task_rows as t where t.state = p_state
      and t.state in ('scheduled', 'waiting', 'held', 'quarantined', 'failed', 'cancelled')
      and (t.queue, t.id) < (k_queue, k_id) order by t.state desc, t.queue desc, t.id desc limit v_scan + 1;
  elsif v_after is null then
    open c for select * from ripresa.cli_task_rows as t where t.state = p_state and t.queue = p_queue
      and t.state in ('scheduled', 'waiting', 'held', 'quarantined', 'failed', 'cancelled') and t.id >= v_lo and t.id < v_hi
      order by t.state desc, t.queue desc, t.id desc limit v_scan + 1;
  else
    open c for select * from ripresa.cli_task_rows as t where t.state = p_state and t.queue = p_queue
      and t.state in ('scheduled', 'waiting', 'held', 'quarantined', 'failed', 'cancelled') and t.id >= v_lo and t.id < v_hi
      and t.id < k_id order by t.state desc, t.queue desc, t.id desc limit v_scan + 1;
  end if;

  loop
    fetch c into r;
    if not found then
      v_done := true;
      exit;
    end if;
    v_scanned := v_scanned + 1;
    if (p_queue is null or r.queue = p_queue) and (p_task is null or r.task = p_task)
       and (p_state is null or r.state = p_state) and (f_parent is null or r.parent_id = f_parent)
       and (f_worker is null or r.worker_id = f_worker) and (f_error is null or r.error_type = f_error)
       and (f_version is null or r.handler_version = f_version) and r.id >= v_lo and r.id < v_hi then
      v_items := v_items || jsonb_build_object(
        'task_id', r.id, 'queue', r.queue, 'task', r.task, 'state', r.state, 'version', r.handler_version,
        'priority', r.priority, 'run_at', ripresa.iso(r.run_at), 'enqueued_at', ripresa.iso(r.enqueued_at),
        'started_at', ripresa.iso(r.started_at), 'finished_at', ripresa.iso(r.finished_at), 'epoch', r.epoch,
        'failures', r.failures, 'max_attempts', r.max_attempts, 'losses', r.losses, 'cancel_requested', r.cancel_requested,
        'parent_id', r.parent_id, 'error_type', r.error_type);
      v_n := v_n + 1;
    end if;
    exit when v_n >= p_limit or v_scanned >= v_scan;
  end loop;
  -- A full page at the listing's end needs no next: one more entry tells.
  if not v_done then
    fetch c into v_peek;
    v_done := not found;
  end if;
  close c;
  if not v_done then
    v_next := v_listing || jsonb_build_object('key', case v_kind
      when 'ready' then jsonb_build_array(r.queue, r.task, r.handler_version, ripresa.iso(r.claim_rank), ripresa.iso(r.run_at), r.id)
      when 'succeeded' then case when r.moved then jsonb_build_array(r.id) else jsonb_build_array(r.queue, ripresa.iso(r.finished_at), r.id) end
      when 'listed' then case when r.moved then jsonb_build_array(r.id) else jsonb_build_array(r.queue, r.id) end
      else jsonb_build_array(r.id) end);
  end if;
  return jsonb_build_object('tasks', to_jsonb(v_items), 'next', v_next, 'scanned', v_scanned,
    'capped', v_next is not null and v_n < p_limit);
end $$;
