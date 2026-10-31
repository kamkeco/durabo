-- Reads for the CLI and the web UI (E19), part 2: pages of tasks (930_reads_tasks.sql explains
-- the bounds).

-- A task as a page shows it: no payload, headers, result or error beyond the error's type.
create view ripresa.cli_task_rows as
  select t.id, t.queue, t.task, t.state, t.handler_version, t.priority, t.run_at, t.claim_rank,
         t.enqueued_at, t.started_at, t.finished_at, t.epoch, t.failures, t.max_attempts,
         t.cancel_requested, t.parent_id, t.error ->> 'type' as error_type
  from ripresa.tasks as t;

-- A page of tasks. Without p_state, every task by id descending (ids are UUIDv7: newest enqueued
-- first); ready tasks in claim order (queue, task, version, claim rank: contract section 7);
-- running ones by id; succeeded ones by queue descending, most recently finished first; any other
-- state by queue descending, then id descending (CLI review 2, N3). p_queue and p_task narrow the
-- page, p_limit is 1 to 1,000, and p_after is the previous page's next. Returns {"tasks": [...],
-- "next": cursor or null, "scanned": entries read, "capped": boolean}: next is null once the
-- listing is exhausted. A filter the index can't apply (a task without a queue, a queue without a
-- state...) is checked row by row, so a page that reads ripresa.cli_scan_rows() entries stops with
-- fewer than p_limit tasks, perhaps none, says capped and gives a next to go on from.
create function ripresa_v1.list_tasks(p_queue text default null, p_state text default null,
  p_task text default null, p_after jsonb default null, p_limit int default 50)
returns jsonb
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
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
  v_kind := case when p_state is null then 'all' when p_state in ('ready', 'running', 'succeeded') then p_state else 'listed' end;

  if v_after is not null then
    v_key := ripresa.cli_after(v_after, v_listing,
      case v_kind when 'ready' then 6 when 'succeeded' then 3 when 'listed' then 2 else 1 end);
    if v_kind in ('all', 'running') then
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
  -- condition (no OR, no filter the scan would apply unseen); the rest is checked below.
  if v_kind = 'all' and v_after is null then
    open c for select * from ripresa.cli_task_rows as t order by t.id desc limit v_scan + 1;
  elsif v_kind = 'all' then
    open c for select * from ripresa.cli_task_rows as t where t.id < k_id order by t.id desc limit v_scan + 1;
  elsif v_kind = 'running' and v_after is null then
    open c for select * from ripresa.cli_task_rows as t where t.state = 'running' order by t.id limit v_scan + 1;
  elsif v_kind = 'running' then
    open c for select * from ripresa.cli_task_rows as t where t.state = 'running' and t.id > k_id order by t.id limit v_scan + 1;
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
  elsif v_kind = 'succeeded' and p_queue is null and v_after is null then
    open c for select * from ripresa.cli_task_rows as t where t.state in ('succeeded', 'failed', 'cancelled')
      order by t.queue desc, t.finished_at desc, t.id desc limit v_scan + 1;
  elsif v_kind = 'succeeded' and p_queue is null then
    open c for select * from ripresa.cli_task_rows as t where t.state in ('succeeded', 'failed', 'cancelled')
      and (t.queue, t.finished_at, t.id) < (k_queue, k_at, k_id)
      order by t.queue desc, t.finished_at desc, t.id desc limit v_scan + 1;
  elsif v_kind = 'succeeded' and v_after is null then
    open c for select * from ripresa.cli_task_rows as t where t.state in ('succeeded', 'failed', 'cancelled')
      and t.queue = p_queue order by t.queue desc, t.finished_at desc, t.id desc limit v_scan + 1;
  elsif v_kind = 'succeeded' then
    open c for select * from ripresa.cli_task_rows as t where t.state in ('succeeded', 'failed', 'cancelled')
      and t.queue = p_queue and (t.finished_at, t.id) < (k_at, k_id)
      order by t.queue desc, t.finished_at desc, t.id desc limit v_scan + 1;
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
      and t.state in ('scheduled', 'waiting', 'held', 'quarantined', 'failed', 'cancelled')
      order by t.state desc, t.queue desc, t.id desc limit v_scan + 1;
  else
    open c for select * from ripresa.cli_task_rows as t where t.state = p_state and t.queue = p_queue
      and t.state in ('scheduled', 'waiting', 'held', 'quarantined', 'failed', 'cancelled')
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
       and (p_state is null or r.state = p_state) then
      v_items := v_items || jsonb_build_object(
        'task_id', r.id, 'queue', r.queue, 'task', r.task, 'state', r.state, 'version', r.handler_version,
        'priority', r.priority, 'run_at', ripresa.iso(r.run_at), 'enqueued_at', ripresa.iso(r.enqueued_at),
        'started_at', ripresa.iso(r.started_at), 'finished_at', ripresa.iso(r.finished_at), 'epoch', r.epoch,
        'failures', r.failures, 'max_attempts', r.max_attempts, 'cancel_requested', r.cancel_requested,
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
      when 'succeeded' then jsonb_build_array(r.queue, ripresa.iso(r.finished_at), r.id)
      when 'listed' then jsonb_build_array(r.queue, r.id)
      else jsonb_build_array(r.id) end);
  end if;
  return jsonb_build_object('tasks', to_jsonb(v_items), 'next', v_next, 'scanned', v_scanned,
    'capped', v_next is not null and v_n < p_limit);
end $$;
