-- Wake arming, the worker's side (E07): what an SDK's listener session calls to arm, check and
-- release its shards. Design: docs/design/wake-arming.md, sections 1, 2, 6 and 7; contract:
-- docs/design/core-contract.md, "Notifications (E07)". The producer's side, the deferred decision,
-- is in 600_notify.sql.
--
-- The keys of shard s, in lock_space() (contract section 8): the arm, 1000 + s, held exclusively
-- at session level by at most one worker, the shard's sentinel, and tried shared by producers;
-- and the cover, 1100 + s, held shared by covered workers, which rely on the sentinel to hand over
-- when it gives up the arm. Every lock call is a try: nobody ever waits on these keys.
--
-- The calls run on the listener session only, in autocommit and READ COMMITTED: the test that
-- follows a key must see every producer that held the arm key shared before it, so each of its
-- statements must take its snapshot after the key. Only READ COMMITTED does that, in a VOLATILE
-- function; wake_arm and wake_check refuse any other level.

-- The shards of p_channels, wake channels (ripresa_wake_0 to ripresa_wake_63), distinct, in
-- order; 22023 for anything else. p_field names the argument in errors.
create function ripresa.wake_shards_of(p_field text, p_channels text[]) returns int[]
language plpgsql immutable
as $$
declare
  v_shards int[] := '{}';
  v_shard int;
begin
  if p_channels is null or array_ndims(p_channels) > 1 or cardinality(p_channels) > 64 then
    perform ripresa.invalid(p_field, 'must be an array of at most 64 wake channels');
  end if;
  for i in 1 .. cardinality(p_channels) loop
    if p_channels[i] is null or p_channels[i] !~ '^ripresa_wake_([0-9]|[1-5][0-9]|6[0-3])$' then
      perform ripresa.invalid(format('%s[%s]', p_field, i - 1), 'must match ^ripresa_wake_([0-9]|[1-5][0-9]|6[0-3])$');
    end if;
    v_shard := replace(p_channels[i], 'ripresa_wake_', '')::int;
    if v_shard = any (v_shards) then
      perform ripresa.invalid(format('%s[%s]', p_field, i - 1), 'must not repeat a channel');
    end if;
    v_shards := v_shards || v_shard;
  end loop;
  return v_shards;
end $$;

-- A worker's claimable set, what its claims pass: a JSON array of at most 1,000
-- {"queue", "capabilities"}, capabilities as claim takes them. One row per distinct
-- (queue, task, version), with the queue's shard.
create function ripresa.wake_work(p_field text, p_value jsonb)
returns table (shard int, queue text, task text, version int)
language plpgsql stable
as $$
#variable_conflict use_column
declare
  v_item jsonb;
  v_field text;
  v_queue text;
  v_caps ripresa.capability[];
begin
  if p_value is null or jsonb_typeof(p_value) <> 'array' or jsonb_array_length(p_value) > 1000 then
    perform ripresa.invalid(p_field, 'must be a JSON array of at most 1000 {"queue", "capabilities"}');
  end if;
  for i in 0 .. jsonb_array_length(p_value) - 1 loop
    v_item := p_value -> i;
    v_field := format('%s[%s]', p_field, i);
    if jsonb_typeof(v_item) <> 'object' then
      perform ripresa.invalid(v_field, 'must be a JSON object {"queue", "capabilities"}');
    end if;
    perform ripresa.check_options(v_field, v_item, array['queue', 'capabilities']);
    v_queue := ripresa.json_name(v_field || '.queue', v_item -> 'queue');
    v_caps := ripresa.parse_capabilities(v_field || '.capabilities', v_item -> 'capabilities');
    return query
      select distinct ripresa.wake_shard(v_queue), v_queue, c.task, c.version from unnest(v_caps) as c;
  end loop;
end $$;

-- wake_arm and wake_check read what committed before each of their statements: READ COMMITTED.
-- Under REPEATABLE READ or SERIALIZABLE every statement of the call would read the snapshot taken
-- when the call began, before the key, and miss a producer that committed in between.
create function ripresa.wake_read_committed(p_call text) returns void
language plpgsql
as $$
begin
  if current_setting('transaction_isolation') <> 'read committed' then
    raise exception '%: the listener session must run READ COMMITTED, not %', p_call, current_setting('transaction_isolation')
      using errcode = 'invalid_transaction_state';
  end if;
end $$;

-- What a worker holding a key on shard p_shard can claim there, for wake_arm and wake_check: the
-- claim's own predicate, over the ready tasks of the unpaused queues of the work set (p_shards,
-- p_queues, p_tasks, p_versions: one entry per (queue, task, version), with its shard) in this
-- shard. Every statement starts after the caller's key.
--   The test: a ready row, FOR NO KEY UPDATE SKIP LOCKED: 'work' (the row stays locked until the
--   call's transaction ends, like a claim that rolls back).
--   The check, after a test that locked nothing: a plain read of committed state, a statement of
--   its own. A ready row, locked or not: 'locked'. None: 'empty'.
create function ripresa.wake_test(
  p_shard int, p_shards int[], p_queues text[], p_tasks text[], p_versions int[])
returns text
language plpgsql
as $$
declare
  v_paused boolean;
begin
  for i in 1 .. cardinality(p_shards) loop
    continue when p_shards[i] <> p_shard;
    select q.paused into v_paused from ripresa.queues as q where q.name = p_queues[i];
    continue when not found or v_paused;
    perform 1 from ripresa.tasks as t
    where t.state = 'ready' and t.queue = p_queues[i] and t.task = p_tasks[i]
      and t.handler_version = p_versions[i]
    limit 1
    for no key update skip locked;
    if found then
      return 'work';
    end if;
  end loop;
  for i in 1 .. cardinality(p_shards) loop
    continue when p_shards[i] <> p_shard;
    select q.paused into v_paused from ripresa.queues as q where q.name = p_queues[i];
    continue when not found or v_paused;
    perform 1 from ripresa.tasks as t
    where t.state = 'ready' and t.queue = p_queues[i] and t.task = p_tasks[i]
      and t.handler_version = p_versions[i]
    limit 1;
    if found then
      return 'locked';
    end if;
  end loop;
  return 'empty';
end $$;

-- Arms the listener session on each of p_channels (shards it holds no key on), in order, and
-- tests what it can claim there (docs/design/wake-arming.md, section 6). Per channel:
--   the arm, pg_try_advisory_lock: key 'arm'. Else the cover key shared, then a shared probe of the
--   arm, unlocked at once: the probe fails while a sentinel holds the arm, key 'cover'. With no
--   key kept (a sentinel is checking the cover key, or only producers hold the arm): key NULL,
--   state 'retry', and the SDK backs off and claims again.
--   With a key, wake_test: state 'work' (claim now), 'locked' (back off, keeping the key), or,
--   with nothing to claim, 'armed' or 'covered' (sleep).
create function ripresa_v1.wake_arm(p_channels text[], p_work jsonb)
returns table (channel text, key text, state text)
language plpgsql volatile security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set plan_cache_mode = force_generic_plan
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
as $$
#variable_conflict use_column
declare
  v_shards int[];
  v_w_shards int[];
  v_w_queues text[];
  v_w_tasks text[];
  v_w_versions int[];
  v_s int;
begin
  perform ripresa.wake_read_committed('wake_arm');
  v_shards := ripresa.wake_shards_of('channels', p_channels);
  select coalesce(array_agg(w.shard), '{}'), coalesce(array_agg(w.queue), '{}'),
         coalesce(array_agg(w.task), '{}'), coalesce(array_agg(w.version), '{}')
  into v_w_shards, v_w_queues, v_w_tasks, v_w_versions
  from ripresa.wake_work('work', p_work) as w;
  foreach v_s in array v_shards loop
    channel := 'ripresa_wake_' || v_s;
    key := null;
    if pg_try_advisory_lock(ripresa.lock_space(), ripresa.wake_arm_key(v_s)) then
      key := 'arm';
    elsif pg_try_advisory_lock_shared(ripresa.lock_space(), ripresa.wake_cover_key(v_s)) then
      if pg_try_advisory_lock_shared(ripresa.lock_space(), ripresa.wake_arm_key(v_s)) then
        -- Only producers hold the arm key: give both back.
        perform pg_advisory_unlock_shared(ripresa.lock_space(), ripresa.wake_arm_key(v_s));
        perform pg_advisory_unlock_shared(ripresa.lock_space(), ripresa.wake_cover_key(v_s));
      else
        key := 'cover';
      end if;
    end if;
    if key is null then
      state := 'retry';
    else
      state := ripresa.wake_test(v_s, v_w_shards, v_w_queues, v_w_tasks, v_w_versions);
      if state = 'empty' then
        state := case key when 'arm' then 'armed' else 'covered' end;
      end if;
    end if;
    return next;
  end loop;
end $$;

-- wake_test alone, for shards on which the session holds a key (after a back-off, after a claim
-- that followed 'work' and took nothing, at the safety poll): 'work', 'locked' or 'empty'. It
-- takes no key.
create function ripresa_v1.wake_check(p_channels text[], p_work jsonb)
returns table (channel text, state text)
language plpgsql volatile security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set plan_cache_mode = force_generic_plan
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
as $$
#variable_conflict use_column
declare
  v_shards int[];
  v_w_shards int[];
  v_w_queues text[];
  v_w_tasks text[];
  v_w_versions int[];
  v_s int;
begin
  perform ripresa.wake_read_committed('wake_check');
  v_shards := ripresa.wake_shards_of('channels', p_channels);
  select coalesce(array_agg(w.shard), '{}'), coalesce(array_agg(w.queue), '{}'),
         coalesce(array_agg(w.task), '{}'), coalesce(array_agg(w.version), '{}')
  into v_w_shards, v_w_queues, v_w_tasks, v_w_versions
  from ripresa.wake_work('work', p_work) as w;
  foreach v_s in array v_shards loop
    channel := 'ripresa_wake_' || v_s;
    state := ripresa.wake_test(v_s, v_w_shards, v_w_queues, v_w_tasks, v_w_versions);
    return next;
  end loop;
end $$;

-- Gives up the keys wake_arm gave this session: for each of p_armed, the arm, then its handover:
-- the cover key, tried exclusively and unlocked at once, fails while covered workers hold it
-- shared, and then NOTIFY ripresa_wake_<s>, 'handover', unless wake-ups are off for the
-- installation or the notification queue is above its limit; for each of p_covered, the cover.
-- Returns the channels it handed over; in autocommit they're delivered when the call returns,
-- after the unlocks.
create function ripresa_v1.wake_release(p_armed text[], p_covered text[])
returns setof text
language plpgsql volatile security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_s int;
begin
  foreach v_s in array ripresa.wake_shards_of('armed', p_armed) loop
    perform pg_advisory_unlock(ripresa.lock_space(), ripresa.wake_arm_key(v_s));
    if pg_try_advisory_lock(ripresa.lock_space(), ripresa.wake_cover_key(v_s)) then
      perform pg_advisory_unlock(ripresa.lock_space(), ripresa.wake_cover_key(v_s));
    elsif ripresa.notify_enabled(null, 'wake') and pg_notification_queue_usage() < ripresa.notify_queue_limit() then
      perform pg_notify('ripresa_wake_' || v_s, 'handover');
      return next 'ripresa_wake_' || v_s;
    end if;
  end loop;
  foreach v_s in array ripresa.wake_shards_of('covered', p_covered) loop
    perform pg_advisory_unlock_shared(ripresa.lock_space(), ripresa.wake_cover_key(v_s));
  end loop;
end $$;
