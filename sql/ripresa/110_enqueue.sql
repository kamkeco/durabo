-- Enqueue: validated, callable inside the application's own transaction. A request is validated
-- and normalized in full before anything is locked or written (contract section 1), and
-- enqueue_many validates its whole batch first.

-- A task to enqueue, validated and normalized by ripresa.check_enqueue. NULL max_attempts and
-- retry stand for the queue's defaults, read when the task is written.
create type ripresa.enqueue_request as (
  queue text, task text, payload jsonb, run_at timestamptz, priority int, max_attempts int,
  retry jsonb, handler_version int, idempotency_key text, headers jsonb,
  start_ms bigint, run_ms bigint, total_ms bigint, progress_ms bigint, notify_result boolean,
  concurrency_key text, budgets jsonb);

-- Validates and normalizes one task to enqueue, without locking, reading or writing any table.
-- p_field prefixes field names in errors ('' or 'items[3].').
create function ripresa.check_enqueue(
  p_field text, p_queue text, p_task text, p_payload jsonb, p_options jsonb, p_now timestamptz)
returns ripresa.enqueue_request
language plpgsql stable
as $$
declare
  r ripresa.enqueue_request;
  v_opts jsonb;
  v jsonb;
  v_deadlines jsonb;
begin
  r.queue := ripresa.check_name(p_field || 'queue', p_queue);
  r.task := ripresa.check_name(p_field || 'task', p_task);
  r.payload := ripresa.check_json(p_field || 'payload', p_payload);
  r.run_at := p_now;
  r.priority := 0;
  r.handler_version := 1;
  r.headers := '{}'::jsonb;
  r.notify_result := false;
  v_opts := ripresa.check_options(p_field || 'options', p_options, array[
    'run_at', 'delay_ms', 'priority', 'max_attempts', 'retry', 'handler_version',
    'idempotency_key', 'headers', 'deadlines', 'notify_result', 'concurrency_key', 'budgets']);

  if ripresa.opt(v_opts, 'run_at') is not null and ripresa.opt(v_opts, 'delay_ms') is not null then
    perform ripresa.invalid(p_field || 'options', 'set run_at or delay_ms, not both');
  end if;
  v := ripresa.opt(v_opts, 'run_at');
  if v is not null then
    r.run_at := ripresa.json_timestamp(p_field || 'options.run_at', v);
  end if;
  v := ripresa.opt(v_opts, 'delay_ms');
  if v is not null then
    r.run_at := ripresa.add_ms(p_now,
      ripresa.json_int(p_field || 'options.delay_ms', v, 0, ripresa.max_duration_ms()));
  end if;
  v := ripresa.opt(v_opts, 'priority');
  if v is not null then
    r.priority := ripresa.json_int(p_field || 'options.priority', v, -32768, 32767);
  end if;
  v := ripresa.opt(v_opts, 'max_attempts');
  if v is not null then
    r.max_attempts := ripresa.json_int(p_field || 'options.max_attempts', v, 1, 1000);
  end if;
  v := ripresa.opt(v_opts, 'retry');
  if v is not null then
    r.retry := ripresa.check_retry(p_field || 'options.retry', v);
  end if;
  v := ripresa.opt(v_opts, 'handler_version');
  if v is not null then
    r.handler_version := ripresa.json_int(p_field || 'options.handler_version', v, 1, 2147483647);
  end if;
  v := ripresa.opt(v_opts, 'idempotency_key');
  if v is not null then
    r.idempotency_key := ripresa.json_text(p_field || 'options.idempotency_key', v, 512);
    -- Reserved for the engine's own tasks (schedule occurrences), which never come through here.
    if starts_with(r.idempotency_key, 'ripresa:') then
      perform ripresa.invalid(p_field || 'options.idempotency_key', 'keys starting with ripresa: are reserved');
    end if;
  end if;
  v := ripresa.opt(v_opts, 'headers');
  if v is not null then
    r.headers := ripresa.check_headers(p_field || 'options.headers', v);
    if exists (select 1 from jsonb_object_keys(r.headers) as h (name) where starts_with(h.name, 'ripresa-')) then
      perform ripresa.invalid(p_field || 'options.headers', 'names starting with ripresa- are reserved');
    end if;
  end if;
  -- The result notification (600_notify.sql), for a client that will wait for the result.
  v := ripresa.opt(v_opts, 'notify_result');
  if v is not null then
    r.notify_result := ripresa.json_bool(p_field || 'options.notify_result', v);
  end if;
  -- The key of the queue's per-key concurrency limit (contract: Flow control (E09)).
  v := ripresa.opt(v_opts, 'concurrency_key');
  if v is not null then
    r.concurrency_key := ripresa.json_text(p_field || 'options.concurrency_key', v, 255);
  end if;
  -- The task's own and its tree's budgets (E22, 340_budgets.sql), created with it.
  v := ripresa.opt(v_opts, 'budgets');
  if v is not null then
    r.budgets := ripresa.check_budgets_option(p_field || 'options.budgets', v, true);
  end if;
  v := ripresa.opt(v_opts, 'deadlines');
  if v is not null then
    v_deadlines := ripresa.check_options(p_field || 'options.deadlines', v,
      array['start_ms', 'run_ms', 'total_ms', 'progress_ms']);
    v := ripresa.opt(v_deadlines, 'start_ms');
    if v is not null then
      r.start_ms := ripresa.json_int(p_field || 'options.deadlines.start_ms', v, 0, ripresa.max_duration_ms());
    end if;
    v := ripresa.opt(v_deadlines, 'run_ms');
    if v is not null then
      r.run_ms := ripresa.json_int(p_field || 'options.deadlines.run_ms', v, 0, ripresa.max_duration_ms());
    end if;
    v := ripresa.opt(v_deadlines, 'total_ms');
    if v is not null then
      r.total_ms := ripresa.json_int(p_field || 'options.deadlines.total_ms', v, 0, ripresa.max_duration_ms());
    end if;
    v := ripresa.opt(v_deadlines, 'progress_ms');
    if v is not null then
      r.progress_ms := ripresa.json_int(p_field || 'options.deadlines.progress_ms', v, 0, ripresa.max_duration_ms());
    end if;
  end if;
  return r;
end $$;

-- Enqueues a task that ripresa.check_enqueue validated: creates its queue on first use, reserves
-- its idempotency key and inserts it. A queue with max_outstanding counts it, or refuses it with
-- RP001 (contract: "Flow control (E09)"); a ready task a concurrency limit can't take now is held (T01).
-- With p_reserved_for, the caller has itself inserted the key's reservation in this transaction,
-- pointing to that id (schedules' create_occurrence, 820): the task takes that id and the
-- reservation is written once, not inserted and then taken over.
create function ripresa.enqueue_checked(
  r ripresa.enqueue_request, p_now timestamptz, p_reserved_for uuid default null,
  out o_task_id uuid, out o_created boolean)
language plpgsql
as $$
declare
  v_queue ripresa.queues;
  v_id uuid;
  v_existing uuid;
  v_expires timestamptz;
  v_bucket bigint;
  v_locked_at timestamptz;
  v_held_by bigint;
begin
  -- Only valid requests create queues.
  v_queue := ripresa.ensure_queue(r.queue);
  v_id := coalesce(p_reserved_for, ripresa.uuidv7());

  -- The task is inserted only once its key's reservation points to it, under the reservation's
  -- lock. A reservation can disappear while this waits for its lock (tick drops expired ones), so
  -- the protocol repeats until this enqueue holds the reservation or has found its live task.
  -- Whether a reservation has run out is decided with the fence clock read after its lock, since
  -- the wait for the lock can outlast it; the task's enqueued_at stays the statement's time.
  if r.idempotency_key is not null and p_reserved_for is null then
    loop
      insert into ripresa.idempotency_keys (queue, key, task_id, created_at)
      values (r.queue, r.idempotency_key, v_id, p_now)
      on conflict (queue, key) do nothing;
      exit when found;
      select k.task_id, k.expires_at, k.bucket into v_existing, v_expires, v_bucket
      from ripresa.idempotency_keys as k
      where k.queue = r.queue and k.key = r.idempotency_key
      for update;
      if found then
        -- The reservation lives while its task exists, then until expires_at. Its bucket (E17, C)
        -- says where: NULL live, else finished (0: the overflow table), found by one statement
        -- over both places, so a task its move or a resume carried across is found either way.
        v_locked_at := ripresa.fence_now();
        if (case when v_bucket is null then exists (select 1 from ripresa.tasks as t where t.id = v_existing)
                 else ripresa.history_place(v_existing) is not null end)
           or v_expires > v_locked_at then
          o_task_id := v_existing;
          o_created := false;
          return;
        end if;
        -- It has run out: take it over, under its lock.
        update ripresa.idempotency_keys as k
        set task_id = v_id, created_at = p_now, expires_at = null
        where k.queue = r.queue and k.key = r.idempotency_key;
        exit when found;
      end if;
      -- The reservation was deleted while this waited for it: start again.
    end loop;
  end if;
  perform ripresa.drain_check(r.queue, r.task, r.handler_version, v_queue.drains); -- RP004 (E11, 855_drains.sql)
  -- The settings in force (contract section 3, "Snapshots"): the defaults the task takes, whether
  -- max_outstanding counts it and which limits hold it, all read from v_queue below. At REPEATABLE
  -- READ and SERIALIZABLE queue_fresh raises 40001 when the queue's row changed since the snapshot
  -- (a put_queue, or a drain's counter: the drain signal above raised first for that) or a put_queue
  -- is changing it, and keeps one from committing until this transaction ends; READ COMMITTED locks
  -- nothing new. After the idempotent repeat's return, which takes no setting.
  perform ripresa.queue_fresh(r.queue);

  -- Only a task this call creates counts: an idempotent repeat returned above. In enqueue_many
  -- the batch's earlier tasks are counted already, so a batch that doesn't fit raises here and
  -- leaves nothing behind.
  if v_queue.max_outstanding is not null then
    perform ripresa.flow_count_admit(r.queue, v_queue.max_outstanding);
  end if;
  if r.run_at <= p_now then
    v_held_by := ripresa.flow_enqueue_hold(v_queue, r.concurrency_key);
  end if;

  insert into ripresa.tasks (
    id, queue, task, state, priority, run_at, handler_version, payload, headers,
    idempotency_key, max_attempts, retry, enqueued_at, start_deadline_at, total_deadline_at,
    run_ms, progress_ms, root_id, notify_result, flow_key, held_by, counted, entered_by, entered_at,
    max_losses, budget_owner)
  values (
    v_id, r.queue, r.task,
    case when r.run_at > p_now then 'scheduled' when v_held_by is not null then 'held' else 'ready' end,
    r.priority, r.run_at, r.handler_version, r.payload, r.headers,
    r.idempotency_key, coalesce(r.max_attempts, v_queue.default_max_attempts),
    coalesce(r.retry, v_queue.default_retry), p_now,
    case when r.start_ms is not null then ripresa.add_ms(r.run_at, r.start_ms) end,
    case when r.total_ms is not null then ripresa.add_ms(p_now, r.total_ms) end,
    r.run_ms, r.progress_ms, v_id, coalesce(r.notify_result, false), r.concurrency_key, v_held_by,
    v_queue.max_outstanding is not null, ripresa.entered_code('create'), p_now,
    -- The recovery budget, snapshotted from the queue (revised OI-14).
    v_queue.default_max_losses,
    -- Whether it owns task or tree budgets (E22, 340_budgets.sql: its final transition's pin).
    r.budgets is not null);
  -- Its budgets, only with the row this call inserts: an idempotent repeat returned above with none
  -- (E22, 340_budgets.sql: task and tree budgets exist only from their task's enqueue or spawn).
  if r.budgets is not null then
    perform ripresa.budgets_create(v_id, r.budgets, p_now);
  end if;
  o_task_id := v_id;
  o_created := true;
end $$;

-- Validates and enqueues one task.
create function ripresa.enqueue_one(
  p_field text, p_queue text, p_task text, p_payload jsonb, p_options jsonb, p_now timestamptz,
  out o_task_id uuid, out o_created boolean)
language sql
as $$
  select * from ripresa.enqueue_checked(
    ripresa.check_enqueue(p_field, p_queue, p_task, p_payload, p_options, p_now), p_now)
$$;

create function ripresa_v1.enqueue(
  p_queue text, p_task text, p_payload jsonb, p_options jsonb default '{}')
returns table (task_id uuid, created boolean)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_result record;
begin
  v_result := ripresa.enqueue_one('', p_queue, p_task, p_payload, p_options, ripresa.now());
  task_id := v_result.o_task_id;
  created := v_result.o_created;
  return next;
end $$;

-- Enqueues up to 1,000 tasks, all or nothing. Returns one row per item, in request order, with
-- its 0-based index. Every item is validated before anything is locked or written, so an invalid
-- item never waits behind a lock an earlier item would take. A batch whose new tasks don't all fit
-- under their queues' max_outstanding raises RP001 and enqueues none of them.
create function ripresa_v1.enqueue_many(p_items jsonb)
returns table (idx int, task_id uuid, created boolean)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_now timestamptz := ripresa.now();
  v_item jsonb;
  v_prefix text;
  v_count int;
  v_requests ripresa.enqueue_request[] := '{}';
  v_result record;
begin
  if p_items is null or jsonb_typeof(p_items) <> 'array' then
    perform ripresa.invalid('items', 'must be a JSON array');
  end if;
  v_count := jsonb_array_length(p_items);
  if v_count > 1000 then
    perform ripresa.invalid('items', 'must hold at most 1000 items');
  end if;
  for i in 0 .. v_count - 1 loop
    v_item := p_items -> i;
    v_prefix := format('items[%s].', i);
    if jsonb_typeof(v_item) <> 'object' then
      perform ripresa.invalid(format('items[%s]', i), 'must be a JSON object');
    end if;
    perform ripresa.check_options(format('items[%s]', i), v_item,
      array['queue', 'task', 'payload', 'options']);
    v_requests := v_requests || ripresa.check_enqueue(v_prefix,
      ripresa.json_name(v_prefix || 'queue', v_item -> 'queue'),
      ripresa.json_name(v_prefix || 'task', v_item -> 'task'),
      v_item -> 'payload', ripresa.opt(v_item, 'options'), v_now);
  end loop;
  for i in 1 .. v_count loop
    v_result := ripresa.enqueue_checked(v_requests[i], v_now);
    idx := i - 1;
    task_id := v_result.o_task_id;
    created := v_result.o_created;
    return next;
  end loop;
end $$;
