-- Rate limits (E09, contract: "Flow control (E09)", "Rate limits"; docs/design/rate-limits.md;
-- specs/FlowRates.tla and specs/FlowRatesJoint.tla; ADR 0014).
--
-- A rate limit is a token bucket in GCRA's form: at most rate_limit starts per rate_interval_ms,
-- with a burst of rate_burst, refilled lazily on the database clock. A queue has at most one bucket
-- of its own (key '') and one per concurrency key, each a row of ripresa.flow_rates per shard. A
-- shard's state is one number, tat (its theoretical arrival time, numeric microseconds since the
-- epoch); at the fence time t its debt is d = tat - t, and a start is allowed when
-- d <= (share - 1)·T·S, where T is the bucket's emission interval, S its shard count and share the
-- shard's part of the burst. Nothing refills a bucket: the refill is this arithmetic, done by the
-- next reader. Every comparison is in numeric, exact, and nothing is cast to a bounded type before
-- it is clamped (design section 1).
--
-- The settings are read from the queue's row when the claim starts, never copied into a bucket, so
-- put_queue never touches a bucket. A shard's tat is kept across a change and read with the new
-- settings; shards past S are ignored, and a shard made later starts full (design section 5).

create table ripresa.flow_rates (
  -- The bucket's id, shared by its shards, from flow_keys' sequence: a held task's held_by names a
  -- slot limit or a bucket, never both.
  id bigint not null,
  shard int not null check (shard between 0 and 7),
  -- The queue's name (no foreign key, as for flow_keys: 750_flow.sql) and the concurrency key, ''
  -- for the queue's own bucket, so one index probe finds either.
  queue text not null,
  key text not null check (octet_length(key) <= 255),
  -- Microseconds since the epoch; never rounded (design section 1).
  tat numeric not null,
  -- Shard 0 only: while the bucket holds tasks, when its next admission is worth making (R2).
  held_due timestamptz,
  created_at timestamptz not null,
  primary key (queue, key, shard),
  constraint flow_rates_id_shard unique (id, shard)
) with (fillfactor = 50);
create index flow_rates_due on ripresa.flow_rates (held_due) where held_due is not null;
-- Every start updates a row (HOT: tat isn't indexed): vacuum it as often as the slot tables.
alter table ripresa.flow_rates set (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 500);

-- put_queue's rate options (contract: "Rate limits"), checked before anything changes: each an
-- integer in range or JSON null, and the interval or burst never set beside a rate_limit the same
-- call removes. p_suffix is '' for the queue's own, '_per_key' for each key's.
create function ripresa.flow_rate_options(p_opts jsonb, p_suffix text) returns void
language plpgsql stable
as $$
declare
  v_limit text := 'rate_limit' || p_suffix;
begin
  perform ripresa.limit_option(p_opts, v_limit, null, 1, 1000000);
  perform ripresa.limit_option(p_opts, 'rate_interval_ms' || p_suffix, null, 1, 86400000);
  perform ripresa.limit_option(p_opts, 'rate_burst' || p_suffix, null, 1, 1000000);
  if p_opts ? v_limit and jsonb_typeof(p_opts -> v_limit) = 'null' then
    perform ripresa.flow_rate_needs_limit(p_opts, p_suffix);
  end if;
end $$;

-- Raises 22023 when the options set the interval or the burst of a rate that has no rate_limit.
create function ripresa.flow_rate_needs_limit(p_opts jsonb, p_suffix text) returns void
language plpgsql stable
as $$
declare
  v_field text;
begin
  foreach v_field in array array['rate_interval_ms' || p_suffix, 'rate_burst' || p_suffix] loop
    if ripresa.limit_option(p_opts, v_field, null, 1, 1000000000) is not null then
      perform ripresa.invalid('options.' || v_field, format('needs rate_limit%s', p_suffix));
    end if;
  end loop;
end $$;

-- put_queue's rate settings applied to queue p_queue's row, which put_queue has locked and
-- returned: the new row. A removed rate_limit removes its interval and burst with it; the defaults
-- stay NULL in the row (interval 1,000 ms, burst rate_limit) and are applied when a claim reads them.
create function ripresa.flow_rate_settings(p_queue ripresa.queues, p_opts jsonb) returns ripresa.queues
language plpgsql
as $$
declare
  v_limit int := ripresa.limit_option(p_opts, 'rate_limit', p_queue.rate_limit, 1, 1000000);
  v_interval int := ripresa.limit_option(p_opts, 'rate_interval_ms', p_queue.rate_interval_ms, 1, 86400000);
  v_burst int := ripresa.limit_option(p_opts, 'rate_burst', p_queue.rate_burst, 1, 1000000);
  v_limit_key int := ripresa.limit_option(p_opts, 'rate_limit_per_key', p_queue.rate_limit_per_key, 1, 1000000);
  v_interval_key int := ripresa.limit_option(p_opts, 'rate_interval_ms_per_key', p_queue.rate_interval_ms_per_key, 1, 86400000);
  v_burst_key int := ripresa.limit_option(p_opts, 'rate_burst_per_key', p_queue.rate_burst_per_key, 1, 1000000);
  v_new ripresa.queues;
begin
  if v_limit is null then
    perform ripresa.flow_rate_needs_limit(p_opts, '');
    v_interval := null;
    v_burst := null;
  end if;
  if v_limit_key is null then
    perform ripresa.flow_rate_needs_limit(p_opts, '_per_key');
    v_interval_key := null;
    v_burst_key := null;
  end if;
  if (v_limit, v_interval, v_burst, v_limit_key, v_interval_key, v_burst_key)
     is not distinct from (p_queue.rate_limit, p_queue.rate_interval_ms, p_queue.rate_burst,
                           p_queue.rate_limit_per_key, p_queue.rate_interval_ms_per_key, p_queue.rate_burst_per_key) then
    return p_queue;
  end if;
  update ripresa.queues as q set
    rate_limit = v_limit, rate_interval_ms = v_interval, rate_burst = v_burst,
    rate_limit_per_key = v_limit_key, rate_interval_ms_per_key = v_interval_key, rate_burst_per_key = v_burst_key
  where q.name = p_queue.name
  returning q.* into v_new;
  return v_new;
end $$;

-- The emission interval T in microseconds for p_limit starts per p_interval_ms: the integer
-- ceiling of I·10¹²/L, times the exact numeric 10⁻¹² (scale 12), with I = p_interval_ms·1000. No
-- division after the ceiling, which would round again (Astra's B3): L·T >= I exactly for every
-- setting, and L·T - I < L·10⁻¹² (design section 1, "Rounding").
create function ripresa.flow_rate_t(p_limit int, p_interval_ms int) returns numeric
language sql immutable strict parallel safe
as $$
  select (div(p_interval_ms::numeric * 1000000000000000, p_limit::numeric)
          + (mod(p_interval_ms::numeric * 1000000000000000, p_limit::numeric) > 0)::int)
         * 0.000000000001
$$;

-- A bucket's shard count, S = clamp(ceil(r / 100), 1, least(8, burst)) for r starts a second:
-- r / 100 = L·10 / interval_ms, its ceiling in integers (design section 5).
create function ripresa.flow_rate_shards(p_limit int, p_interval_ms int, p_burst int) returns int
language sql immutable strict parallel safe
as $$
  select greatest(1, least((p_limit::bigint * 10 + p_interval_ms - 1) / p_interval_ms, 8, p_burst))::int
$$;

-- Shard p_shard's part of a burst of p_burst over p_shards shards: floor(burst / S), one more for
-- the first burst mod S; the parts sum to the burst and none is below 1 (S <= burst).
create function ripresa.flow_rate_share(p_burst int, p_shards int, p_shard int) returns int
language sql immutable strict parallel safe
as $$ select p_burst / p_shards + (p_shard < p_burst % p_shards)::int $$;

-- Whether a shard whose tat is p_tat allows a start at p_at (both µs), with emission interval p_t
-- and burst p_burst: debt <= (burst - 1)·T, a product and a comparison, exact.
create function ripresa.flow_rate_allows(p_tat numeric, p_at numeric, p_t numeric, p_burst int) returns boolean
language sql immutable strict parallel safe
as $$ select p_tat - p_at <= (p_burst - 1) * p_t $$;

-- A shard's available tokens at p_at, the debt's count clamped to 0..burst before the cast to int:
-- burst when idle, else greatest(0, burst - ceil(d / T)), the ceiling from numeric's exact integer
-- quotient and remainder. A debt above burst·T is 0 tokens, never a negative count (Astra's S2).
create function ripresa.flow_rate_tokens(p_tat numeric, p_at numeric, p_t numeric, p_burst int) returns int
language sql immutable strict parallel safe
as $$
  select case when p_tat - p_at <= 0 then p_burst
              else greatest(0, p_burst - (div(p_tat - p_at, p_t) + (mod(p_tat - p_at, p_t) > 0)::int))::int end
$$;

-- Microseconds since the epoch of a time, exact.
create function ripresa.flow_rate_us(p_at timestamptz) returns numeric
language sql stable strict parallel safe
as $$ select extract(epoch from p_at) * 1000000 $$;

-- The time p_us microseconds after the epoch, rounded up to the microsecond: whole hours by
-- make_interval's integer arithmetic and the rest as microseconds, so no double rounds it.
create function ripresa.flow_rate_time(p_us numeric) returns timestamptz
language sql stable strict parallel safe
as $$
  select timestamptz 'epoch' + make_interval(hours => div(ceil(p_us), 3600000000)::int)
         + (ceil(p_us) - div(ceil(p_us), 3600000000) * 3600000000)::bigint * interval '1 microsecond'
$$;

-- When a shard without a token at p_at gets one: t + (d - (burst - 1)·T), rounded up to the
-- microsecond (never before the token); NULL when it has a token now.
create function ripresa.flow_rate_next(p_tat numeric, p_at numeric, p_t numeric, p_burst int) returns timestamptz
language sql stable strict parallel safe
as $$
  select case when ripresa.flow_rate_allows(p_tat, p_at, p_t, p_burst) then null
              else ripresa.flow_rate_time(p_tat - (p_burst - 1) * p_t) end
$$;

-- Makes bucket (p_queue, p_key)'s missing shards below p_shards, each full (tat = p_at): false when
-- another transaction is making them, and the caller leaves its task ready. The bucket's advisory
-- lock, (RIPS, hashtext(queue || E'\n' || key)) with key '' for the queue's own, is taken without
-- waiting, so one transaction at a time inserts and an insert never waits on another's index entry;
-- under REPEATABLE READ an insert that conflicts with a row committed after the snapshot raises
-- 40001 (design section 4, "Making a key's bucket").
create function ripresa.flow_rate_make(p_queue text, p_key text, p_shards int, p_at timestamptz) returns boolean
language plpgsql
as $$
declare
  v_id bigint;
begin
  if not pg_try_advisory_xact_lock(ripresa.flow_lock_space(), hashtext(p_queue || E'\n' || p_key)) then
    return false;
  end if;
  select r.id into v_id from ripresa.flow_rates as r where r.queue = p_queue and r.key = p_key and r.shard = 0;
  if not found then
    v_id := nextval('ripresa.flow_keys_id_seq'::regclass);
  end if;
  for s in 0 .. p_shards - 1 loop
    insert into ripresa.flow_rates (id, shard, queue, key, tat, created_at)
    values (v_id, s, p_queue, p_key, ripresa.flow_rate_us(p_at), p_at)
    on conflict do nothing;
  end loop;
  return true;
end $$;

-- The take's decision on bucket (p_queue, p_key) at fence time p_at, with the settings the claim
-- read from the queue's row (p_burst NULL: p_limit; p_interval_ms NULL: 1,000). It tries the
-- shards from a per-backend offset, each FOR NO KEY UPDATE SKIP LOCKED, and stops at the first with
-- a token; it writes nothing, and the caller spends with flow_rate_spend once every limit said yes
-- (the locks it took stay until the caller's transaction ends). Returns:
-- - o_shard and o_tat, the shard with a token and its tat after the take: yes;
-- - o_id alone: every shard locked and without a token, and the caller parks the task as held by
--   the bucket;
-- - all NULL: a shard locked by another transaction (it may have tokens) or the bucket being made,
--   and the caller leaves the task ready.
-- The locked row is the decision's witness (contract section 3): under READ COMMITTED the lock
-- returns the latest committed version; under REPEATABLE READ and SERIALIZABLE a row changed since
-- the snapshot raises 40001 (design section 4).
create function ripresa.flow_rate_try(
  p_queue text, p_key text, p_limit int, p_interval_ms int, p_burst int, p_at timestamptz,
  out o_id bigint, out o_shard int, out o_tat numeric)
language plpgsql
as $$
declare
  v_interval int := coalesce(p_interval_ms, 1000);
  v_burst int := coalesce(p_burst, p_limit);
  v_s int := ripresa.flow_rate_shards(p_limit, v_interval, v_burst);
  v_t numeric := ripresa.flow_rate_t(p_limit, v_interval) * v_s;
  v_at numeric := ripresa.flow_rate_us(p_at);
  v_off int := pg_backend_pid() % v_s;
  v_shard int;
  v_share int;
  v_id bigint;
  v_tat numeric;
  v_busy boolean := false;
  v_made boolean := false;
begin
  for i in 0 .. v_s - 1 loop
    v_shard := (v_off + i) % v_s;
    select r.id, r.tat into v_id, v_tat from ripresa.flow_rates as r
    where r.queue = p_queue and r.key = p_key and r.shard = v_shard
    for no key update skip locked;
    if not found then
      if v_made or exists (select 1 from ripresa.flow_rates as r
                           where r.queue = p_queue and r.key = p_key and r.shard = v_shard) then
        -- Another transaction holds it.
        v_busy := true;
        continue;
      end if;
      -- Missing: the bucket's first take, or a shard a raised rate added. A shard made now is full.
      v_made := true;
      if not ripresa.flow_rate_make(p_queue, p_key, v_s, p_at) then
        v_busy := true;
        continue;
      end if;
      select r.id, r.tat into v_id, v_tat from ripresa.flow_rates as r
      where r.queue = p_queue and r.key = p_key and r.shard = v_shard
      for no key update skip locked;
      if not found then
        v_busy := true;
        continue;
      end if;
    end if;
    o_id := v_id;
    v_share := ripresa.flow_rate_share(v_burst, v_s, v_shard);
    if ripresa.flow_rate_allows(v_tat, v_at, v_t, v_share) then
      o_shard := v_shard;
      o_tat := greatest(v_tat, v_at) + v_t;
      return;
    end if;
  end loop;
  if v_busy then
    o_id := null;
  end if;
end $$;

-- The take: shard p_shard of bucket p_id, which flow_rate_try locked and allowed, gets tat p_tat.
create function ripresa.flow_rate_spend(p_id bigint, p_shard int, p_tat numeric) returns void
language sql
as $$ update ripresa.flow_rates as r set tat = p_tat where r.id = p_id and r.shard = p_shard $$;

-- A bucket's available tokens and next token time at p_at with the given settings (NULL interval:
-- 1,000; NULL burst: the limit): the sum of its usable shards' tokens, each clamped to its share,
-- a shard not yet made counting as full; next_token_at NULL when any usable shard has a token,
-- else the earliest usable shard's (design section 5). Reads without locking: visibility only.
create function ripresa.flow_rate_state(
  p_queue text, p_key text, p_limit int, p_interval_ms int, p_burst int, p_at timestamptz,
  out tokens int, out next_token_at timestamptz)
language plpgsql stable
as $$
declare
  v_interval int := coalesce(p_interval_ms, 1000);
  v_burst int := coalesce(p_burst, p_limit);
  v_s int := ripresa.flow_rate_shards(p_limit, v_interval, v_burst);
  v_t numeric := ripresa.flow_rate_t(p_limit, v_interval) * v_s;
  v_at numeric := ripresa.flow_rate_us(p_at);
  v_share int;
  v_tat numeric;
  v_next timestamptz;
  v_any boolean := false;
begin
  tokens := 0;
  for s in 0 .. v_s - 1 loop
    v_share := ripresa.flow_rate_share(v_burst, v_s, s);
    select r.tat into v_tat from ripresa.flow_rates as r where r.queue = p_queue and r.key = p_key and r.shard = s;
    if not found then
      tokens := tokens + v_share;
      v_any := true;
      continue;
    end if;
    tokens := tokens + ripresa.flow_rate_tokens(v_tat, v_at, v_t, v_share);
    v_next := ripresa.flow_rate_next(v_tat, v_at, v_t, v_share);
    if v_next is null then
      v_any := true;
    elsif next_token_at is null or v_next < next_token_at then
      next_token_at := v_next;
    end if;
  end loop;
  if v_any then
    next_token_at := null;
  end if;
end $$;

-- One take outside a claim, with the settings of queue p_queue's own bucket (p_key NULL) or of its
-- key p_key's, read from its row now: 'taken', 'held' (no token: a claim would park the task) or
-- 'busy' (a claim would leave the task ready). Tests and tools drive the bucket with it; claims use
-- flow_rate_try and flow_rate_spend.
create function ripresa.flow_rate_take(p_queue text, p_key text, p_at timestamptz) returns text
language plpgsql
as $$
declare
  v_queue ripresa.queues;
  r record;
begin
  select * into v_queue from ripresa.queues as q where q.name = p_queue;
  if p_key is null then
    select * into r from ripresa.flow_rate_try(p_queue, '', v_queue.rate_limit, v_queue.rate_interval_ms,
      v_queue.rate_burst, p_at);
  else
    select * into r from ripresa.flow_rate_try(p_queue, p_key, v_queue.rate_limit_per_key,
      v_queue.rate_interval_ms_per_key, v_queue.rate_burst_per_key, p_at);
  end if;
  if r.o_shard is not null then
    perform ripresa.flow_rate_spend(r.o_id, r.o_shard, r.o_tat);
    return 'taken';
  end if;
  return case when r.o_id is null then 'busy' else 'held' end;
end $$;
