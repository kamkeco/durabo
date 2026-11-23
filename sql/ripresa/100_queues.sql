-- Queues and retry policies.

-- Flow-control settings (E09, contract: "Flow control (E09)"; 750_flow.sql applies them). NULL: no limit.
alter table ripresa.queues
  -- At most this many of the queue's tasks run at once.
  add column max_running int check (max_running between 1 and 100000),
  -- At most this many tasks with the same concurrency key run at once.
  add column max_running_per_key int check (max_running_per_key between 1 and 1000),
  -- Whether a sleeping or waiting task keeps its slot in the queue's limit, or in its key's.
  add column keep_slots boolean not null default false,
  add column keep_slots_per_key boolean not null default false,
  -- Admission: enqueue refuses a task with RP001 while the queue has this many outstanding
  -- (every state but succeeded, failed and cancelled).
  add column max_outstanding bigint check (max_outstanding between 1 and 1000000000),
  -- Rate limits (contract: "Flow control (E09)", "Rate limits"; 780_flow_rates.sql): at most
  -- rate_limit starts per rate_interval_ms (NULL: 1,000) with a burst of rate_burst (NULL:
  -- rate_limit), for the queue's tasks and for each concurrency key's. Read from this row when a
  -- claim starts, never copied into a bucket.
  add column rate_limit int check (rate_limit between 1 and 1000000),
  add column rate_interval_ms int check (rate_interval_ms between 1 and 86400000),
  add column rate_burst int check (rate_burst between 1 and 1000000),
  add column rate_limit_per_key int check (rate_limit_per_key between 1 and 1000000),
  add column rate_interval_ms_per_key int check (rate_interval_ms_per_key between 1 and 86400000),
  add column rate_burst_per_key int check (rate_burst_per_key between 1 and 1000000),
  add constraint queues_rate_whole check (
    (rate_limit is not null or (rate_interval_ms is null and rate_burst is null))
    and (rate_limit_per_key is not null or (rate_interval_ms_per_key is null and rate_burst_per_key is null)));

-- A retry policy, validated and normalized with every key present:
--   {"kind": "none"}                         never retry
--   {"kind": "fixed", "delay_ms"}            the same delay before every retry
--   {"kind": "exponential", "base_ms", "factor", "max_ms", "jitter"}
--       delay = min(max_ms, base_ms × factor^(failures − 1)), less up to jitter × delay at random.
--       factor defaults to 2, max_ms to 7 days and jitter to 0.
-- Every delay is at most 7 days.
create function ripresa.check_retry(p_field text, p_value jsonb) returns jsonb
language plpgsql stable parallel safe
as $$
declare
  v_kind text;
  v jsonb;
  v_base bigint;
  v_factor numeric := 2;
  v_max bigint := ripresa.max_retry_delay_ms();
  v_jitter numeric := 0;
begin
  if p_value is null or jsonb_typeof(p_value) <> 'object' then
    perform ripresa.invalid(p_field, 'must be a retry policy object with a "kind"');
  end if;
  if jsonb_typeof(p_value -> 'kind') = 'string' then
    v_kind := p_value ->> 'kind';
  end if;
  if v_kind = 'none' then
    perform ripresa.check_options(p_field, p_value, array['kind']);
    return '{"kind": "none"}'::jsonb;
  elsif v_kind = 'fixed' then
    perform ripresa.check_options(p_field, p_value, array['kind', 'delay_ms']);
    return jsonb_build_object('kind', 'fixed', 'delay_ms',
      ripresa.json_int(p_field || '.delay_ms', ripresa.opt(p_value, 'delay_ms'), 0, ripresa.max_retry_delay_ms()));
  elsif v_kind = 'exponential' then
    perform ripresa.check_options(p_field, p_value, array['kind', 'base_ms', 'factor', 'max_ms', 'jitter']);
    v_base := ripresa.json_int(p_field || '.base_ms', ripresa.opt(p_value, 'base_ms'), 0, ripresa.max_retry_delay_ms());
    v := ripresa.opt(p_value, 'factor');
    if v is not null then
      v_factor := ripresa.json_number(p_field || '.factor', v, 1, 10);
    end if;
    v := ripresa.opt(p_value, 'max_ms');
    if v is not null then
      v_max := ripresa.json_int(p_field || '.max_ms', v, 0, ripresa.max_retry_delay_ms());
    end if;
    v := ripresa.opt(p_value, 'jitter');
    if v is not null then
      v_jitter := ripresa.json_number(p_field || '.jitter', v, 0, 1);
    end if;
    return jsonb_build_object('kind', 'exponential', 'base_ms', v_base, 'factor', v_factor,
      'max_ms', v_max, 'jitter', v_jitter);
  end if;
  perform ripresa.invalid(p_field || '.kind', 'must be "none", "fixed" or "exponential"');
  return null;
end $$;

-- The delay before the retry that follows failure number p_failures (1 for the first), or NULL
-- when the policy never retries. It reads a policy that ripresa.check_retry normalized; anything
-- else raises, which tick turns into a quarantine.
--
-- The policy's numbers are exact decimals, and check_retry accepts any jitter from 0 to 1, such
-- as 1e-1000, which no double holds, or 1e-323, whose product with random() underflows one. So the
-- policy is read and the jitter applied in numeric; only the bounded backoff curve uses doubles,
-- and only the final delay, bounded to 7 days, becomes an integer.
create function ripresa.retry_delay_ms(p_retry jsonb, p_failures int) returns bigint
language plpgsql volatile
as $$
declare
  v_kind text := p_retry ->> 'kind';
  v_base numeric;
  v_factor numeric;
  v_max numeric;
  v_jitter numeric;
  v_exp float8;
  v_delay numeric;
begin
  if v_kind = 'none' then
    return null;
  elsif v_kind = 'fixed' then
    v_delay := (p_retry ->> 'delay_ms')::numeric;
    if v_delay is null or v_delay < 0 or v_delay > ripresa.max_retry_delay_ms() then
      raise exception 'corrupt retry policy: %', p_retry;
    end if;
    return floor(v_delay)::bigint;
  elsif v_kind = 'exponential' then
    v_base := (p_retry ->> 'base_ms')::numeric;
    v_factor := (p_retry ->> 'factor')::numeric;
    v_max := (p_retry ->> 'max_ms')::numeric;
    v_jitter := (p_retry ->> 'jitter')::numeric;
    if v_base is null or v_base < 0 or v_base > ripresa.max_retry_delay_ms()
       or v_factor is null or v_factor < 1 or v_factor > 10
       or v_max is null or v_max < 0 or v_max > ripresa.max_retry_delay_ms()
       or v_jitter is null or v_jitter < 0 or v_jitter > 1 then
      raise exception 'corrupt retry policy: %', p_retry;
    end if;
    if v_base = 0 or v_max = 0 then
      v_delay := 0;
    else
      -- Compare logarithms, so factor^(failures − 1) is never computed when it would pass max_ms.
      -- Base and max are at most 7 days and factor from 1 to 10, so these doubles stay in range.
      v_exp := greatest(p_failures - 1, 0) * ln(v_factor::float8);
      if v_exp >= ln(v_max::float8 / v_base::float8) then
        v_delay := v_max;
      else
        v_delay := (v_base::float8 * exp(v_exp))::numeric;
      end if;
    end if;
    v_delay := v_delay * (1 - v_jitter * random()::numeric);
    return least(greatest(floor(v_delay), 0), ripresa.max_retry_delay_ms())::bigint;
  end if;
  raise exception 'corrupt retry policy: %', p_retry;
end $$;

-- The queue, created with default settings on first use.
create function ripresa.ensure_queue(p_name text) returns ripresa.queues
language plpgsql
as $$
declare
  v_queue ripresa.queues;
  v_now timestamptz;
begin
  select * into v_queue from ripresa.queues as q where q.name = p_name;
  if not found then
    v_now := ripresa.now();
    insert into ripresa.queues (name, created_at, updated_at) values (p_name, v_now, v_now)
    on conflict (name) do nothing;
    select * into v_queue from ripresa.queues as q where q.name = p_name;
  end if;
  return v_queue;
end $$;

-- Makes the queue's settings this transaction reads the ones in force, for a call that decides from
-- them (contract section 3, "Snapshots"; the final review's A4 and D2). Under READ COMMITTED, nothing
-- to do: each statement's snapshot has every put_queue committed before it, and one that commits
-- meanwhile applies from the next call. Under REPEATABLE READ and SERIALIZABLE the row is the
-- snapshot's, which can predate a put_queue. Every put_queue writes the row, so this locks it FOR
-- SHARE (not FOR KEY SHARE: put_queue changes no key), which raises 40001 when it changed since the
-- snapshot and keeps a change from committing until this transaction ends. SKIP LOCKED, so a worker's
-- call never waits: a put_queue under way holds the row, its outcome unknown, and the call raises
-- 40001 itself, to be retried in a new transaction. A queue the snapshot lacks takes no lock: the
-- caller's own insert or read of it conflicts instead. Concurrent share locks make a MultiXact each,
-- only at those levels; READ COMMITTED locks nothing new.
create function ripresa.queue_fresh(p_queue text) returns void
language plpgsql
as $$
begin
  if current_setting('transaction_isolation') in ('read committed', 'read uncommitted') then
    return;
  end if;
  perform 1 from ripresa.queues as q where q.name = p_queue for share skip locked;
  if not found and exists (select 1 from ripresa.queues as q where q.name = p_queue) then
    raise exception 'could not serialize access: queue %''s settings are being changed', p_queue
      using errcode = 'serialization_failure',
        detail = 'A put_queue of the queue is under way, and this call decides from the queue''s settings.',
        hint = 'Retry the transaction.';
  end if;
end $$;

-- A limit option: an integer from p_min to p_max, or JSON null to remove the limit (the default).
create function ripresa.limit_option(
  p_opts jsonb, p_key text, p_current bigint, p_min bigint, p_max bigint) returns bigint
language plpgsql stable
as $$
begin
  if not p_opts ? p_key then
    return p_current;
  elsif jsonb_typeof(p_opts -> p_key) = 'null' then
    return null;
  end if;
  return ripresa.json_int('options.' || p_key, p_opts -> p_key, p_min, p_max);
end $$;

-- Creates or configures a queue. Options that aren't given keep their current value, or the
-- default for a new queue. The flow-control options (contract: "Flow control (E09)") take JSON null to remove
-- a limit; their changes apply at once, to every key limit the queue has made.
--
-- Isolation (contract section 3, "Snapshots"). max_running_per_key and keep_slots_per_key are
-- copied into the limit a key's first claim makes (flow_new_key, 755_flow_claim.sql), so a change
-- to either must reach key limits that claims may be inserting meanwhile. put_queue takes the
-- queue's flow lock exclusively, which waits for every claim creating one and keeps out the next
-- until put_queue commits, and then reads the queue's key limits in a new statement: under READ
-- COMMITTED that statement sees every limit made by a claim it waited for. Under REPEATABLE READ or
-- SERIALIZABLE it reads the transaction's snapshot, which may predate them, and no lock refreshes
-- a snapshot: such a key would keep the old settings. So a change to either setting (set, changed
-- or removed, on a new queue or an existing one) raises 25000 there, before anything changes; the
-- engine never downgrades an application's transaction. Every other setting reaches only rows no
-- one else inserts: the queue's row, which every put_queue writes, so one whose snapshot predates
-- another's commit raises 40001 at its lock, the queue's own limit and its tokens, which only
-- put_queue makes and resizes by a difference, and flow_establish's row, which only put_queue
-- inserts. Those are allowed at every level, and calls read them as committed when they start.
create function ripresa_v1.put_queue(p_name text, p_options jsonb default '{}')
returns table (
  name text, paused boolean, retention_ms bigint, default_max_attempts int,
  default_retry jsonb, default_lease_ms int, created_at timestamptz, updated_at timestamptz,
  max_running int, max_running_per_key int, keep_slots boolean, keep_slots_per_key boolean,
  max_outstanding bigint, default_max_losses int, rate_limit int, rate_interval_ms int, rate_burst int,
  rate_limit_per_key int, rate_interval_ms_per_key int, rate_burst_per_key int,
  max_task_messages int, max_task_children int, max_log_entries int)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_opts jsonb;
  v jsonb;
  v_now timestamptz := ripresa.now();
  v_paused boolean;
  v_retention bigint;
  v_max_attempts int;
  v_max_losses int;
  v_retry jsonb;
  v_lease int;
  v_keep boolean;
  v_keep_key boolean;
  v_task_messages int;
  v_task_children int;
  v_log_entries int;
  v_old ripresa.queues;
  v_new ripresa.queues;
  v_changes text[];
begin
  perform ripresa.check_name('name', p_name);
  v_opts := ripresa.check_options('options', p_options,
    array['paused', 'retention_ms', 'default_max_attempts', 'default_retry', 'default_lease_ms',
          'max_running', 'max_running_per_key', 'keep_slots', 'keep_slots_per_key', 'max_outstanding',
          'default_max_losses', 'rate_limit', 'rate_interval_ms', 'rate_burst',
          'rate_limit_per_key', 'rate_interval_ms_per_key', 'rate_burst_per_key',
          'max_task_messages', 'max_task_children', 'max_log_entries']);
  perform ripresa.flow_rate_options(v_opts, '');
  perform ripresa.flow_rate_options(v_opts, '_per_key');
  v := ripresa.opt(v_opts, 'keep_slots');
  if v is not null then
    v_keep := ripresa.json_bool('options.keep_slots', v);
  end if;
  v := ripresa.opt(v_opts, 'keep_slots_per_key');
  if v is not null then
    v_keep_key := ripresa.json_bool('options.keep_slots_per_key', v);
  end if;
  perform ripresa.limit_option(v_opts, 'max_running', null, 1, 100000);
  perform ripresa.limit_option(v_opts, 'max_running_per_key', null, 1, 1000);
  perform ripresa.limit_option(v_opts, 'max_outstanding', null, 1, 1000000000);
  v := ripresa.opt(v_opts, 'paused');
  if v is not null then
    v_paused := ripresa.json_bool('options.paused', v);
  end if;
  v := ripresa.opt(v_opts, 'retention_ms');
  if v is not null then
    v_retention := ripresa.json_int('options.retention_ms', v, 0, ripresa.max_duration_ms());
  end if;
  v := ripresa.opt(v_opts, 'default_max_attempts');
  if v is not null then
    v_max_attempts := ripresa.json_int('options.default_max_attempts', v, 1, 1000);
  end if;
  -- The recovery budget new tasks get (revised OI-14): lost leases, never charged to max_attempts.
  v := ripresa.opt(v_opts, 'default_max_losses');
  if v is not null then
    v_max_losses := ripresa.json_int('options.default_max_losses', v, 1, 1000);
  end if;
  v := ripresa.opt(v_opts, 'default_retry');
  if v is not null then
    v_retry := ripresa.check_retry('options.default_retry', v);
  end if;
  v := ripresa.opt(v_opts, 'default_lease_ms');
  if v is not null then
    v_lease := ripresa.json_int('options.default_lease_ms', v, 1000, 3600000);
  end if;
  -- E06's per-task bounds (500_waits.sql): unconsumed messages and children that aren't final.
  -- send and spawn read them at each call (queue_fresh at REPEATABLE READ and SERIALIZABLE), so a
  -- change applies from their next call, or raises 40001 in a transaction whose snapshot predates it.
  -- Never removed: JSON null is refused, as a value out of range is.
  if jsonb_typeof(v_opts -> 'max_task_messages') = 'null' or jsonb_typeof(v_opts -> 'max_task_children') = 'null' then
    perform ripresa.invalid(case when jsonb_typeof(v_opts -> 'max_task_messages') = 'null'
                                 then 'options.max_task_messages' else 'options.max_task_children' end,
      'must be an integer from 1 to 1000000 (a per-task bound can''t be removed)');
  end if;
  v := ripresa.opt(v_opts, 'max_task_messages');
  if v is not null then
    v_task_messages := ripresa.json_int('options.max_task_messages', v, 1, 1000000);
  end if;
  v := ripresa.opt(v_opts, 'max_task_children');
  if v is not null then
    v_task_children := ripresa.json_int('options.max_task_children', v, 1, 1000000);
  end if;
  -- E22's bound on a log's entries (320_logs.sql, the column): log_append reads it at each call, as
  -- send does, so a change applies from the next append; a log already past a lowered bound keeps its entries and
  -- takes no more. Never removed, as the per-task bounds above.
  if jsonb_typeof(v_opts -> 'max_log_entries') = 'null' then
    perform ripresa.invalid('options.max_log_entries', 'must be an integer from 1 to 10000000 (a per-log bound can''t be removed)');
  end if;
  v := ripresa.opt(v_opts, 'max_log_entries');
  if v is not null then
    v_log_entries := ripresa.json_int('options.max_log_entries', v, 1, 10000000);
  end if;
  -- The per-key settings change from the queue as this transaction sees it (none: the defaults).
  -- Seen from a snapshot another put_queue has changed since, the call raises 40001 at the row's
  -- lock below whatever this decides, so the comparison is with the queue as committed.
  if current_setting('transaction_isolation') in ('repeatable read', 'serializable') then
    select * into v_old from ripresa.queues as q where q.name = p_name;
    if v_old.max_running_per_key is distinct from
       ripresa.limit_option(v_opts, 'max_running_per_key', v_old.max_running_per_key, 1, 1000) then
      v_changes := v_changes || 'max_running_per_key'::text;
    end if;
    if coalesce(v_old.keep_slots_per_key, false) <> coalesce(v_keep_key, v_old.keep_slots_per_key, false) then
      v_changes := v_changes || 'keep_slots_per_key'::text;
    end if;
    if v_changes is not null then
      raise exception 'put_queue: changing % must run at READ COMMITTED, not %', array_to_string(v_changes, ' and '),
          current_setting('transaction_isolation')
        using errcode = 'invalid_transaction_state',
          detail = format('Queue %s copies the setting into the limit each concurrency key''s first claim makes, '
            'and only under READ COMMITTED does put_queue see the limits made by claims that commit while it '
            'waits for them.', p_name),
          hint = 'Run this put_queue in its own READ COMMITTED transaction; the other settings may change at any level.';
    end if;
  end if;

  insert into ripresa.queues as q (name, created_at, updated_at) values (p_name, v_now, v_now)
  on conflict (name) do nothing;
  -- One configuration of a queue's limits at a time, after the claims creating its key limits.
  perform pg_advisory_xact_lock(ripresa.flow_lock_space(), hashtext(p_name));
  select * into v_old from ripresa.queues as q where q.name = p_name for no key update;
  update ripresa.queues as q set
    paused = coalesce(v_paused, q.paused),
    retention_ms = coalesce(v_retention, q.retention_ms),
    default_max_attempts = coalesce(v_max_attempts, q.default_max_attempts),
    default_max_losses = coalesce(v_max_losses, q.default_max_losses),
    default_retry = coalesce(v_retry, q.default_retry),
    default_lease_ms = coalesce(v_lease, q.default_lease_ms),
    max_running = ripresa.limit_option(v_opts, 'max_running', q.max_running, 1, 100000),
    max_running_per_key = ripresa.limit_option(v_opts, 'max_running_per_key', q.max_running_per_key, 1, 1000),
    keep_slots = coalesce(v_keep, q.keep_slots),
    keep_slots_per_key = coalesce(v_keep_key, q.keep_slots_per_key),
    max_outstanding = ripresa.limit_option(v_opts, 'max_outstanding', q.max_outstanding, 1, 1000000000),
    max_task_messages = coalesce(v_task_messages, q.max_task_messages),
    max_task_children = coalesce(v_task_children, q.max_task_children),
    max_log_entries = coalesce(v_log_entries, q.max_log_entries),
    updated_at = v_now
  where q.name = p_name
  returning q.* into v_new;
  v_new := ripresa.flow_rate_settings(v_new, v_opts);
  perform ripresa.flow_configure(v_old, v_new, v_now);

  return query
    select q.name, q.paused, q.retention_ms, q.default_max_attempts, q.default_retry,
           q.default_lease_ms, q.created_at, q.updated_at, q.max_running, q.max_running_per_key,
           q.keep_slots, q.keep_slots_per_key, q.max_outstanding, q.default_max_losses,
           q.rate_limit, coalesce(q.rate_interval_ms, case when q.rate_limit is not null then 1000 end),
           coalesce(q.rate_burst, q.rate_limit), q.rate_limit_per_key,
           coalesce(q.rate_interval_ms_per_key, case when q.rate_limit_per_key is not null then 1000 end),
           coalesce(q.rate_burst_per_key, q.rate_limit_per_key), q.max_task_messages, q.max_task_children,
           q.max_log_entries
    from ripresa.queues as q where q.name = p_name;
end $$;
