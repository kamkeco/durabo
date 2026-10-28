-- The claim: ready → running, with a new attempt, epoch and lease. This basic version scans the
-- queue's ready tasks in claim order; E04 replaces it with a constant-cost ready structure.

-- A handler a worker can run: a task name and a handler version.
create type ripresa.capability as (task text, version int);

-- Capabilities: a JSON array of {"task", "version"}, at most 1,000.
create function ripresa.parse_capabilities(p_field text, p_value jsonb) returns ripresa.capability[]
language plpgsql stable parallel safe
as $$
declare
  v_caps ripresa.capability[] := '{}';
  v_item jsonb;
  v_field text;
begin
  if p_value is null or jsonb_typeof(p_value) <> 'array' then
    perform ripresa.invalid(p_field, 'must be a JSON array of {"task", "version"}');
  end if;
  if jsonb_array_length(p_value) > 1000 then
    perform ripresa.invalid(p_field, 'must hold at most 1000 capabilities');
  end if;
  for i in 0 .. jsonb_array_length(p_value) - 1 loop
    v_item := p_value -> i;
    v_field := format('%s[%s]', p_field, i);
    if jsonb_typeof(v_item) <> 'object' then
      perform ripresa.invalid(v_field, 'must be a JSON object {"task", "version"}');
    end if;
    perform ripresa.check_options(v_field, v_item, array['task', 'version']);
    v_caps := v_caps || row(
      ripresa.json_name(v_field || '.task', v_item -> 'task'),
      ripresa.json_int(v_field || '.version', v_item -> 'version', 1, 2147483647)::int
    )::ripresa.capability;
  end loop;
  return v_caps;
end $$;

-- Claims up to p_limit ready tasks of p_queue whose (task, handler_version) is in p_capabilities,
-- highest priority first, then earliest run_at, then id. p_lease_ms defaults to the queue's
-- default_lease_ms. A paused or unknown queue returns nothing.
create function ripresa_v1.claim(
  p_worker_id uuid, p_queue text, p_capabilities jsonb, p_limit int, p_lease_ms int)
returns table (
  task_id uuid, epoch bigint, lease_token uuid, lease_expires_at timestamptz, queue text,
  task text, handler_version int, payload jsonb, headers jsonb, failures int, max_attempts int,
  enqueued_at timestamptz, parent_id uuid, root_id uuid, deadline_at timestamptz)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
as $$
#variable_conflict use_column
declare
  v_now timestamptz := ripresa.now();
  v_caps ripresa.capability[];
  v_queue ripresa.queues;
  v_expires timestamptz;
  v_claimed int := 0;
  v_id uuid;
  v_task ripresa.tasks;
  -- Fetched one row at a time, so only the rows taken are locked. The query is static, without
  -- a LIMIT expression, and planned for a fast start like every cursor.
  c_ready cursor (c_queue text, c_caps ripresa.capability[], c_now timestamptz) for
    select t.id
    from ripresa.tasks as t
    where t.state = 'ready'
      and t.queue = c_queue
      and row(t.task, t.handler_version)::ripresa.capability = any (c_caps)
      and (t.start_deadline_at is null or t.start_deadline_at > c_now)
      and (t.total_deadline_at is null or t.total_deadline_at > c_now)
    order by t.priority desc, t.run_at, t.id
    for no key update skip locked;
begin
  if p_worker_id is null then
    perform ripresa.invalid('worker_id', 'must not be null');
  end if;
  perform ripresa.check_name('queue', p_queue);
  v_caps := ripresa.parse_capabilities('capabilities', p_capabilities);
  perform ripresa.check_int('limit', p_limit, 1, 1000);
  if p_lease_ms is not null then
    perform ripresa.check_int('lease_ms', p_lease_ms, 1000, 3600000);
  end if;

  select * into v_queue from ripresa.queues as q where q.name = p_queue;
  if not found or v_queue.paused or cardinality(v_caps) = 0 then
    return;
  end if;
  v_expires := ripresa.add_ms(v_now, coalesce(p_lease_ms, v_queue.default_lease_ms));

  open c_ready(p_queue, v_caps, v_now);
  loop
    fetch c_ready into v_id;
    exit when not found;
    update ripresa.tasks as t set
      state = 'running',
      epoch = t.epoch + 1,
      worker_id = p_worker_id,
      lease_token = gen_random_uuid(),
      started_at = coalesce(t.started_at, v_now),
      start_deadline_at = null,
      attempt_deadline_at = case when t.run_ms is not null then ripresa.add_ms(v_now, t.run_ms) end,
      progress_at = v_now
    where t.id = v_id
    returning t.* into v_task;
    -- An upsert, so a leftover lease row can never make a claim fail.
    insert into ripresa.leases (task_id, expires_at) values (v_task.id, v_expires)
    on conflict (task_id) do update set expires_at = excluded.expires_at;
    insert into ripresa.attempts (task_id, epoch, worker_id, started_at)
    values (v_task.id, v_task.epoch, p_worker_id, v_now)
    on conflict (task_id, epoch) do nothing;

    task_id := v_task.id;
    epoch := v_task.epoch;
    lease_token := v_task.lease_token;
    lease_expires_at := v_expires;
    queue := v_task.queue;
    task := v_task.task;
    handler_version := v_task.handler_version;
    payload := v_task.payload;
    headers := v_task.headers;
    failures := v_task.failures;
    max_attempts := v_task.max_attempts;
    enqueued_at := v_task.enqueued_at;
    parent_id := v_task.parent_id;
    root_id := v_task.root_id;
    deadline_at := least(v_task.attempt_deadline_at, v_task.total_deadline_at);
    return next;

    v_claimed := v_claimed + 1;
    exit when v_claimed >= p_limit;
  end loop;
  close c_ready;
end $$;
