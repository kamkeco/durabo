-- The claim: ready → running, with a new attempt, epoch and lease, taken from the ready structure
-- (contract section 7). tasks_ready (050_tables.sql) holds exactly the ready tasks, keyed
-- (queue, task, handler_version, claim_rank, run_at, id). A claim finds the head of each routing
-- key it serves that has ready work, then takes heads in claim order, so its cost follows its
-- capabilities and the tasks it takes, never the backlog, the history, or the routing keys
-- nobody serves.

-- The vacuum envelope (contract section 7). An index probe steps over the dead entries a claim,
-- a transition or retention left until vacuum removes them, and over every entry a snapshot older
-- than their deletion can still see. So the constant cost holds for a vacuumed ready structure;
-- dead tuples and long transactions cost in proportion until vacuum catches up. Autovacuum runs
-- on tasks after 1,000 dead rows plus 1% of the table, and on the narrow leases table after 500,
-- whatever its size, instead of PostgreSQL's 20%.
-- Analyze keeps PostgreSQL's defaults: an ANALYZE holds a snapshot while it samples, which would
-- hold back the pruning that keeps lease renewals HOT, and the claim's plans don't depend on
-- statistics (force_generic_plan, index probes only).
alter table ripresa.tasks set (
  autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_threshold = 1000,
  autovacuum_vacuum_insert_scale_factor = 0.01, autovacuum_vacuum_insert_threshold = 1000);
alter table ripresa.leases set (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 500);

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
-- in claim order: claim_rank, then run_at, then id. p_lease_ms defaults to the queue's
-- default_lease_ms. A paused or unknown queue returns nothing. A head past its start or total
-- deadline is failed instead of claimed, at most 100 per call. A claim gives up after 100 heads it
-- couldn't take (another transaction holds them or a row they need, they are no longer ready, or a
-- concurrency limit had no slot for them and they are now held), so locked work can't turn it into
-- a walk of the backlog. A claim that stops at either bound flags its rows more = true, which tells
-- the caller to claim again at once; one that stops there with nothing claimed returns the give-up
-- row instead of nothing: task_id NULL, more = true, now, every other column NULL (contract section
-- 5), so the caller claims again after a short backoff, not after its poll; so does one under
-- REPEATABLE READ or SERIALIZABLE that finds a put_queue of the queue under way (below). A claim that
-- found nothing to look at returns no rows.
--
-- Flow control (contract: "Flow control (E09)"): a task under a concurrency limit runs only with a slot of
-- each limit it is under, which the claim takes without waiting (ripresa.flow_claim). Without one,
-- the task is held (T20): out of the ready structure until a slot frees, so a full key with any
-- number of tasks behind it costs claims nothing. After the slots, a token of each rate limit
-- (contract: "Rate limits"; 780_flow_rates.sql), or the task is held by the bucket.
--
-- The claimed rows are returned at the end, read back by id, so that every row carries the call's
-- final more.
--
-- Every statement is static, with LIMIT only as the constant 1, planned once per session
-- (force_generic_plan), never compiled (jit off), and planned without sequential scans, bitmap
-- scans or sorts, so a plan can't change with the parameters, the statistics or the backlog: a
-- session that planned on an empty table keeps index probes as it fills. e2e/tests/claims checks
-- each statement is an index probe.
create function ripresa_v1.claim(
  p_worker_id uuid, p_queue text, p_capabilities jsonb, p_limit int, p_lease_ms int)
returns table (
  task_id uuid, epoch bigint, lease_token uuid, lease_expires_at timestamptz, queue text,
  task text, handler_version int, payload jsonb, headers jsonb, failures int, max_attempts int,
  enqueued_at timestamptz, parent_id uuid, root_id uuid, deadline_at timestamptz, now timestamptz,
  more boolean, run int)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set plan_cache_mode = force_generic_plan
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
as $$
#variable_conflict use_column
declare
  v_now timestamptz := ripresa.now();
  -- The database time after taking a task's lock (see below).
  v_at timestamptz;
  v_caps ripresa.capability[];
  v_queue ripresa.queues;
  v_lease_ms int;
  v_expires timestamptz;
  -- The worker's capabilities, distinct, in index order.
  v_cap_task text[];
  v_cap_version int[];
  v_ncaps int;
  v_i int := 1;
  -- The heads of the routing keys with ready work: v_k of them, unordered.
  v_h_task text[] := '{}';
  v_h_version int[] := '{}';
  v_h_rank timestamptz[] := '{}';
  v_h_run_at timestamptz[] := '{}';
  v_h_id uuid[] := '{}';
  v_k int := 0;
  v_j int;
  -- One probe's result.
  v_task_name text;
  v_version int;
  v_rank timestamptz;
  v_run_at timestamptz;
  v_id uuid;
  -- The locked head.
  v_ctid tid;
  v_start_deadline timestamptz;
  v_total_deadline timestamptz;
  v_parent_id uuid;
  v_got boolean;
  v_epoch bigint;
  v_flow_key text;
  v_flow_held boolean;
  v_counted boolean;
  -- Whether the task is under a concurrency limit, and the limit that holds it, if one does.
  v_flow boolean;
  -- Whether it is under a rate bucket (780_flow_rates.sql), and whether a bucket parked it.
  v_rates boolean;
  v_rate_park boolean;
  v_park bigint;
  v_task ripresa.tasks;
  v_claimed int := 0;
  v_expired int := 0;
  -- Heads it couldn't take, and whether it gave up on them.
  v_misses int := 0;
  v_more boolean := false;
  -- The claimed tasks, in claim order, with the time each lease runs from and its expiry.
  v_out uuid[] := '{}';
  v_out_at timestamptz[] := '{}';
  v_out_expires timestamptz[] := '{}';
  v_which text;
  v_nowait text;
  v_idem text;
  -- Whether the walk has been made again after rate limits' path 5 (below).
  v_walked boolean := false;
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
  -- The queue's settings decide whether the claim asks any limit at all, so they must be the ones in
  -- force (contract section 3, "Snapshots"; review A4). Under READ COMMITTED this statement's
  -- snapshot has every put_queue committed before it, and one that commits meanwhile applies from the
  -- next call. Under REPEATABLE READ and SERIALIZABLE the row is the transaction's snapshot's, which
  -- can predate a limit set (none to ask), changed or removed since. Every put_queue writes the row,
  -- so the claim locks it FOR SHARE, which raises 40001 when it changed since the snapshot (not FOR
  -- KEY SHARE: put_queue's update changes no key), and keeps a change from committing until this
  -- transaction ends. SKIP LOCKED, so the claim never waits: a put_queue under way holds the row, and
  -- the claim leaves the queue's tasks ready and returns the give-up row, to claim again soon.
  if current_setting('transaction_isolation') in ('repeatable read', 'serializable') then
    perform 1 from ripresa.queues as q where q.name = p_queue for share skip locked;
    if not found then
      now := ripresa.fence_now();
      more := true;
      return next;
      return;
    end if;
  end if;
  v_lease_ms := coalesce(p_lease_ms, v_queue.default_lease_ms);

  select array_agg(c.task order by c.task, c.version), array_agg(c.version order by c.task, c.version)
  into v_cap_task, v_cap_version
  from (select distinct u.task, u.version from unnest(v_caps) as u) as c;
  v_ncaps := cardinality(v_cap_task);

  -- The walk below, made at most twice: once, and again after rate limits' path 5 admitted held
  -- tasks (the end of the loop). Its body keeps the indentation of a single walk.
  <<walk>>
  loop
  -- The heads, by walking the capabilities in index order. Each probe descends the index once,
  -- to the first ready task at or after capability v_i: it either is that capability's head, or
  -- shows that every capability below its routing key has nothing ready. So the probes are at
  -- most one per capability plus one, and about one per capability with ready work.
  while v_i <= v_ncaps loop
    select t.task, t.handler_version, t.claim_rank, t.run_at, t.id
    into v_task_name, v_version, v_rank, v_run_at, v_id
    from ripresa.tasks as t
    where t.state = 'ready' and t.queue = p_queue
      and (t.task, t.handler_version) >= (v_cap_task[v_i], v_cap_version[v_i])
    order by t.task, t.handler_version, t.claim_rank, t.run_at, t.id
    limit 1;
    exit when not found;
    while v_i <= v_ncaps and (v_cap_task[v_i], v_cap_version[v_i]) < (v_task_name, v_version) loop
      v_i := v_i + 1;
    end loop;
    exit when v_i > v_ncaps;
    if (v_cap_task[v_i], v_cap_version[v_i]) = (v_task_name, v_version) then
      v_k := v_k + 1;
      v_h_task[v_k] := v_task_name;
      v_h_version[v_k] := v_version;
      v_h_rank[v_k] := v_rank;
      v_h_run_at[v_k] := v_run_at;
      v_h_id[v_k] := v_id;
      v_i := v_i + 1;
    end if;
  end loop;

  -- Take heads in claim order until p_limit are claimed or none are left.
  while v_k > 0 loop
    v_j := 1;
    for m in 2 .. v_k loop
      if (v_h_rank[m], v_h_run_at[m], v_h_id[m]) < (v_h_rank[v_j], v_h_run_at[v_j], v_h_id[v_j]) then
        v_j := m;
      end if;
    end loop;

    -- Rows another transaction holds are skipped, and so are rows no longer ready. A row another
    -- claim took and committed after the probe is locked in its new version before the recheck
    -- rejects it, and stays locked until this transaction ends: a decided limitation (contract,
    -- "A head rejected on recheck stays locked"), since a subtransaction per head to release it
    -- halved 32 claimers' throughput.
    select t.ctid, t.start_deadline_at, t.total_deadline_at, t.parent_id, t.epoch, t.flow_key, t.flow_held, t.counted,
           t.idempotency_key
    into v_ctid, v_start_deadline, v_total_deadline, v_parent_id, v_epoch, v_flow_key, v_flow_held, v_counted,
         v_idem
    from ripresa.tasks as t
    where t.id = v_h_id[v_j] and t.state = 'ready'
    for no key update skip locked;
    v_got := found;

    if v_got then
      -- The database time now, after the lock: a claim that runs late (it waited, or an earlier
      -- part of the calling statement took time) judges deadlines and mints the lease from the
      -- time it takes the task, never from the statement's start: the fence clock (005_clock.sql).
      v_at := ripresa.fence_now();
    end if;

    if v_got and (v_start_deadline <= v_at or v_total_deadline <= v_at) then
      -- Past a deadline: fail it as tick would (T18), so no claim reads it again. Failing a child
      -- makes a trigger (E06) write its parent: the parent is taken first without waiting, child
      -- before parent, and a head whose parent another transaction holds is left for tick.
      if v_parent_id is not null then
        perform 1 from ripresa.tasks as p where p.id = v_parent_id for no key update skip locked;
        v_got := found or not exists (select 1 from ripresa.tasks as p where p.id = v_parent_id);
      end if;
      -- Its move records its bucket in its key's reservation (E17, P1), which a producer repeating
      -- the key holds while its enqueue's transaction lasts (110_enqueue.sql): taken without waiting
      -- too, and a head whose reservation is held is left for tick, which takes it the same way.
      if v_got and v_idem is not null then
        perform 1 from ripresa.idempotency_keys as k
        where k.queue = p_queue and k.key = v_idem and k.task_id = v_h_id[v_j] for update skip locked;
        v_got := found or not exists (select 1 from ripresa.idempotency_keys as k
                                      where k.queue = p_queue and k.key = v_idem and k.task_id = v_h_id[v_j]);
      end if;
      if v_got then
        v_which := case when v_total_deadline <= v_at then 'total' else 'start' end;
        -- Its move (E17, P1) never waits either (contract section 8, rule c): history another
        -- transaction holds stays pending, for job 72, within the move's bound (070_history.sql).
        -- The caller's own value is back once the update is done (or rolled back with it).
        v_nowait := current_setting('ripresa.move_nowait', true);
        perform set_config('ripresa.move_nowait', 'on', true);
        update ripresa.tasks as t set
          state = 'failed', entered_by = ripresa.entered_code('deadline'), entered_at = v_at,
          finished_at = v_at, expire_at = ripresa.add_ms(v_at, v_queue.retention_ms), rate_admitted = false,
          error = jsonb_build_object('type', 'deadline_exceeded', 'deadline', v_which,
            'message', format('the task passed its %s deadline', v_which))
        where t.ctid = v_ctid;
        perform set_config('ripresa.move_nowait', coalesce(v_nowait, ''), true);
        v_expired := v_expired + 1;
        if v_expired >= 100 then
          v_more := true;
          exit;
        end if;
      end if;
    elsif v_got and ripresa.add_ms(v_at, v_lease_ms) <= v_at then
      -- At the upper bound of the value profile no lease can be live: one that ends at the bound
      -- is already over. Mint nothing and leave the task ready (contract section 4).
      exit;
    elsif v_got then
      -- Its slots first; with a limit that has none to take, the task is held (T20), and with a
      -- key limit being made, left ready for the next claim: either way a head not taken.
      v_flow := v_flow_held or v_queue.max_running is not null
        or (v_queue.max_running_per_key is not null and v_flow_key is not null);
      v_rates := v_queue.rate_limit is not null or (v_queue.rate_limit_per_key is not null and v_flow_key is not null);
        if v_flow or v_rates then
          select f.o_park, f.o_rate into v_park, v_rate_park
        from ripresa.flow_claim(v_h_id[v_j], v_epoch + 1, p_queue, v_queue.max_running is not null,
          v_queue.max_running_per_key is not null, v_flow_key, v_flow_held, v_at,
            v_queue.rate_limit, v_queue.rate_interval_ms, v_queue.rate_burst,
          v_queue.rate_limit_per_key, v_queue.rate_interval_ms_per_key, v_queue.rate_burst_per_key) as f;
        if v_park > 0 then
          -- A rate park clears the task's rate admission, a slot park keeps it (design 3a).
          update ripresa.tasks as t set state = 'held', held_by = v_park,
            rate_admitted = t.rate_admitted and not v_rate_park,
            entered_by = ripresa.entered_code('park'), entered_at = v_at
          where t.ctid = v_ctid;
        end if;
        v_got := v_park = 0;
      end if;
      if v_got then
        -- We hold the row lock, so the row version at v_ctid is the current one.
        update ripresa.tasks as t set
          state = 'running',
          entered_by = ripresa.entered_code('claim'),
          entered_at = v_at,
          epoch = t.epoch + 1,
          worker_id = p_worker_id,
          lease_token = gen_random_uuid(),
          started_at = coalesce(t.started_at, v_at),
          start_deadline_at = null,
          attempt_deadline_at = case when t.run_ms is not null then ripresa.add_ms(v_at, t.run_ms) end,
          progress_at = v_at,
          cancel_requested_at = null,
          cancel_lease_ms = null,
          flow_held = v_flow,
          held_by = null,
          rate_admitted = false,
          counted = t.counted or v_queue.max_outstanding is not null
        where t.ctid = v_ctid
        returning t.* into v_task;
        -- A task the admission count missed (running when max_outstanding was set, moved while
        -- the flow job's pass walked, or enqueued while put_queue ran) counts from its claim.
        if not v_counted and v_queue.max_outstanding is not null then
          perform ripresa.flow_count_add(p_queue, 1);
        end if;
        v_expires := ripresa.add_ms(v_at, v_lease_ms);
        -- An upsert, so a leftover lease row can never make a claim fail.
        insert into ripresa.leases (task_id, expires_at, lease_ms) values (v_task.id, v_expires, v_lease_ms)
        on conflict (task_id) do update set expires_at = excluded.expires_at, lease_ms = excluded.lease_ms;
        insert into ripresa.attempts (task_id, epoch, worker_id, started_at)
        values (v_task.id, v_task.epoch, p_worker_id, v_at)
        on conflict (task_id, epoch) do nothing;

        v_out := v_out || v_task.id;
        v_out_at := v_out_at || v_at;
        v_out_expires := v_out_expires || v_expires;
        v_claimed := v_claimed + 1;
        exit when v_claimed >= p_limit;
      end if;
    end if;
    if not v_got then
      v_misses := v_misses + 1;
      if v_misses >= 100 then
        v_more := true;
        exit;
      end if;
    end if;

    -- The next head of this routing key, or none.
    select t.claim_rank, t.run_at, t.id into v_rank, v_run_at, v_id
    from ripresa.tasks as t
    where t.state = 'ready' and t.queue = p_queue
      and t.task = v_h_task[v_j] and t.handler_version = v_h_version[v_j]
      and (t.claim_rank, t.run_at, t.id) > (v_h_rank[v_j], v_h_run_at[v_j], v_h_id[v_j])
    order by t.claim_rank, t.run_at, t.id
    limit 1;
    if found then
      v_h_rank[v_j] := v_rank;
      v_h_run_at[v_j] := v_run_at;
      v_h_id[v_j] := v_id;
    else
      v_h_task[v_j] := v_h_task[v_k];
      v_h_version[v_j] := v_h_version[v_k];
      v_h_rank[v_j] := v_h_rank[v_k];
      v_h_run_at[v_j] := v_h_run_at[v_k];
      v_h_id[v_j] := v_h_id[v_k];
      v_k := v_k - 1;
    end if;
  end loop;

  -- Rate limits' path 5 (780_flow_rates.sql, flow_rate_claim_due): with slots left after the walk,
  -- the held tasks of the queue's due buckets are admitted, oldest first, and the walk is made once
  -- more to take them now, each spending its token here. After the walk, not before it: a ready
  -- task the walk reaches first is parked by a bucket that holds tasks (path 4), never left to take
  -- the token of an older held task admitted beside it.
  exit walk when v_claimed >= p_limit or v_more or v_walked
    or not (v_queue.rate_limit is not null or v_queue.rate_limit_per_key is not null);
  v_walked := true;
  exit walk when ripresa.flow_rate_claim_due(p_queue, p_limit - v_claimed) = 0;
  v_i := 1;
  v_k := 0;
  end loop walk;

  for i in 1 .. v_claimed loop
    select * into v_task from ripresa.tasks as t where t.id = v_out[i];
    task_id := v_task.id;
    epoch := v_task.epoch;
    lease_token := v_task.lease_token;
    lease_expires_at := v_out_expires[i];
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
    -- The database time the lease runs from: lease_expires_at = now + the lease.
    now := v_out_at[i];
    more := v_more;
    run := v_task.run;
    return next;
  end loop;
  if v_claimed = 0 and v_more then
    -- The give-up row: every column NULL but now and more.
    now := ripresa.fence_now();
    more := true;
    return next;
  end if;
end $$;
