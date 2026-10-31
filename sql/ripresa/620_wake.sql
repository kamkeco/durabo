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
-- Session-level locks ignore transactions: a key taken by a call that then fails stays taken, and
-- an unlock holds even if its call fails afterwards. So wake_arm gives back every key it took when
-- it fails, and wake_release finishes its unlocks before it fails.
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
-- (queue, task, version), with the queue's stored shard (600_notify.sql); none for a queue name
-- that has no shard, which no queue has ever had, as a claim skips an unknown queue.
create function ripresa.wake_work(p_field text, p_value jsonb)
returns table (shard int, queue text, task text, version int)
language plpgsql stable
as $$
#variable_conflict use_column
declare
  v_item jsonb;
  v_field text;
  v_queue text;
  v_shard int;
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
    v_shard := ripresa.wake_shard(v_queue);
    if v_shard is not null then
      return query select distinct v_shard, v_queue, c.task, c.version from unnest(v_caps) as c;
    end if;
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
--   The test: the rows in index order, each tried FOR NO KEY UPDATE SKIP LOCKED. The first it
--   locks: 'work' (the row stays locked until the call's transaction ends, like a claim that rolls
--   back). After 100 rows it couldn't lock (other transactions hold them, or they are no longer
--   ready): 'locked', at once, as a claim gives up after 100 heads.
--   The check, after a test that locked nothing: a plain read of committed state, a statement of
--   its own. A ready row, locked or not: 'locked'. None: 'empty'.
create function ripresa.wake_test(
  p_shard int, p_shards int[], p_queues text[], p_tasks text[], p_versions int[])
returns text
language plpgsql
as $$
declare
  v_skipped int := 0;
  v_paused boolean;
  r record;
begin
  for i in 1 .. cardinality(p_shards) loop
    continue when p_shards[i] <> p_shard;
    select q.paused into v_paused from ripresa.queues as q where q.name = p_queues[i];
    continue when not found or v_paused;
    for r in
      select t.id from ripresa.tasks as t
      where t.state = 'ready' and t.queue = p_queues[i] and t.task = p_tasks[i]
        and t.handler_version = p_versions[i]
      order by t.claim_rank, t.run_at, t.id
    loop
      perform 1 from ripresa.tasks as t where t.id = r.id and t.state = 'ready' for no key update skip locked;
      if found then
        return 'work';
      end if;
      v_skipped := v_skipped + 1;
      if v_skipped >= 100 then
        return 'locked';
      end if;
    end loop;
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
-- An error gives back every key the call took before it's raised again: the session then holds
-- exactly what it held before the call.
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
  -- The keys this call may hold, recorded before each try, so an error gives back at least them.
  v_arms int[] := '{}';
  v_covers int[] := '{}';
  v_probe int;
  v_s int;
begin
  perform ripresa.wake_read_committed('wake_arm');
  v_shards := ripresa.wake_shards_of('channels', p_channels);
  select coalesce(array_agg(w.shard), '{}'), coalesce(array_agg(w.queue), '{}'),
         coalesce(array_agg(w.task), '{}'), coalesce(array_agg(w.version), '{}')
  into v_w_shards, v_w_queues, v_w_tasks, v_w_versions
  from ripresa.wake_work('work', p_work) as w;
  begin
    foreach v_s in array v_shards loop
      channel := 'ripresa_wake_' || v_s;
      key := null;
      v_arms := v_arms || v_s;
      if pg_try_advisory_lock(ripresa.lock_space(), ripresa.wake_arm_key(v_s)) then
        key := 'arm';
      else
        v_arms := v_arms[1:cardinality(v_arms) - 1];
        v_covers := v_covers || v_s;
        if pg_try_advisory_lock_shared(ripresa.lock_space(), ripresa.wake_cover_key(v_s)) then
          v_probe := v_s;
          if pg_try_advisory_lock_shared(ripresa.lock_space(), ripresa.wake_arm_key(v_s)) then
            -- Only producers hold the arm key: give both back.
            perform pg_advisory_unlock_shared(ripresa.lock_space(), ripresa.wake_arm_key(v_s));
            v_probe := null;
            perform pg_advisory_unlock_shared(ripresa.lock_space(), ripresa.wake_cover_key(v_s));
            v_covers := v_covers[1:cardinality(v_covers) - 1];
          else
            v_probe := null;
            key := 'cover';
          end if;
        else
          v_covers := v_covers[1:cardinality(v_covers) - 1];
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
  exception when query_canceled or others then
    if v_probe is not null then
      perform pg_advisory_unlock_shared(ripresa.lock_space(), ripresa.wake_arm_key(v_probe));
    end if;
    foreach v_s in array v_arms loop
      perform pg_advisory_unlock(ripresa.lock_space(), ripresa.wake_arm_key(v_s));
    end loop;
    foreach v_s in array v_covers loop
      perform pg_advisory_unlock_shared(ripresa.lock_space(), ripresa.wake_cover_key(v_s));
    end loop;
    raise;
  end;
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

-- Gives up keys and hands over, for wake_release and wake_handover: unlocks the arms of p_armed
-- (when p_unlock) and the covers of p_covered, then hands over each of p_armed. The handover:
-- the cover key, tried exclusively and unlocked at once, fails while covered workers hold it
-- shared; then NOTIFY ripresa_wake_<s>, 'handover', unless wake-ups are off for the installation
-- or the notification queue is above its limit. Returns the channels it notified. An error
-- finishes the unlocks first: every key of the call is given up, and the handovers, rolled back
-- with the error, aren't sent.
create function ripresa.wake_give_up(p_armed int[], p_covered int[], p_unlock boolean)
returns setof text
language plpgsql
as $$
declare
  v_unlocked int := 0;
  v_uncovered int := 0;
  v_check int;
begin
  begin
    if p_unlock then
      for i in 1 .. cardinality(p_armed) loop
        perform pg_advisory_unlock(ripresa.lock_space(), ripresa.wake_arm_key(p_armed[i]));
        v_unlocked := i;
      end loop;
    end if;
    for i in 1 .. cardinality(p_covered) loop
      perform pg_advisory_unlock_shared(ripresa.lock_space(), ripresa.wake_cover_key(p_covered[i]));
      v_uncovered := i;
    end loop;
    for i in 1 .. cardinality(p_armed) loop
      v_check := p_armed[i];
      if pg_try_advisory_lock(ripresa.lock_space(), ripresa.wake_cover_key(p_armed[i])) then
        perform pg_advisory_unlock(ripresa.lock_space(), ripresa.wake_cover_key(p_armed[i]));
        v_check := null;
      else
        v_check := null;
        if ripresa.notify_enabled(null, 'wake') and pg_notification_queue_usage() < ripresa.notify_queue_limit() then
          perform pg_notify('ripresa_wake_' || p_armed[i], 'handover');
          return next 'ripresa_wake_' || p_armed[i];
        end if;
      end if;
    end loop;
  exception when query_canceled or others then
    if v_check is not null then
      perform pg_advisory_unlock(ripresa.lock_space(), ripresa.wake_cover_key(v_check));
    end if;
    if p_unlock then
      for i in v_unlocked + 1 .. cardinality(p_armed) loop
        perform pg_advisory_unlock(ripresa.lock_space(), ripresa.wake_arm_key(p_armed[i]));
      end loop;
    end if;
    for i in v_uncovered + 1 .. cardinality(p_covered) loop
      perform pg_advisory_unlock_shared(ripresa.lock_space(), ripresa.wake_cover_key(p_covered[i]));
    end loop;
    raise;
  end;
end $$;

-- wake_release and wake_handover commit with the session's synchronous_commit. Their commit isn't
-- flushed all the same: it writes no WAL before its commit record (the NOTIFY takes an XID at
-- commit, but neither it nor the advisory locks write WAL), and RecordTransactionCommit flushes
-- only a commit that did (docs/design/wake-arming.md, section 3). But for section 3's exceptions,
-- which do write WAL first and so flush under 'on': a read that prunes a page, and, with data
-- checksums or wal_log_hints, a hint bit's first full-page image after a checkpoint. Round 4 set
-- synchronous_commit off for their own transaction; review 4 found it changed nothing but those
-- exceptions, so it's gone (round 5).

-- Gives up the keys wake_arm gave this session: the arm of each of p_armed, then its handover;
-- the cover of each of p_covered. Returns the channels it handed over; in autocommit they're
-- delivered when the call returns, after the unlocks. Once its arguments are valid, an error gives
-- up every key passed all the same, and no handover is sent: the SDK repeats them with
-- wake_handover. An argument it refuses (22023, from wake_shards_of, before any unlock) gives up
-- nothing, so an SDK counts any failed release as losing its session (wake-arming.md, section 7).
create function ripresa_v1.wake_release(p_armed text[], p_covered text[])
returns setof text
language plpgsql volatile security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
begin
  return query select * from ripresa.wake_give_up(
    ripresa.wake_shards_of('armed', p_armed), ripresa.wake_shards_of('covered', p_covered), true);
end $$;

-- The handover alone, for channels whose arm this session gave up without one: after a
-- wake_release that failed, or from a new session for the shards an old listener was the
-- sentinel of, once that listener has ended. Returns the channels it handed over.
create function ripresa_v1.wake_handover(p_channels text[])
returns setof text
language plpgsql volatile security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
begin
  return query select * from ripresa.wake_give_up(ripresa.wake_shards_of('channels', p_channels), '{}', false);
end $$;
