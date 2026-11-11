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
  -- Shard 0 only: where the next walk of its held tasks starts, after this task in claim order
  -- (claim_rank, run_at, id), when the last one was cut by its row limit or the allowance with tasks
  -- left; NULL: from the first. Tasks another transaction holds (skipped, not waited for) can't keep
  -- every walk from the tasks behind them (Astra's R3 locked prefix, core contract section 8(d)).
  held_after_rank timestamptz,
  held_after_run_at timestamptz,
  held_after_id uuid,
  created_at timestamptz not null,
  primary key (queue, key, shard),
  constraint flow_rates_id_shard unique (id, shard)
) with (fillfactor = 50);
-- In due order, ties by id: path 1's cursor (flow_sweep.rates_due_after_*) is a position in it.
create index flow_rates_due on ripresa.flow_rates (held_due, id) where held_due is not null;
-- A queue's due buckets, for its claims' own admission (flow_rate_claim_due, path 5).
create index flow_rates_queue_due on ripresa.flow_rates (queue, held_due) where held_due is not null;
-- Every start updates a row (HOT: tat isn't indexed): vacuum it as often as the slot tables.
alter table ripresa.flow_rates set (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 500);

-- A task its rate buckets admitted (jointly: every bucket it is under, design section 3a) and no
-- claim has taken yet. True only in the admission-bearing states, ready and held (by a slot limit,
-- which keeps it): every writer that moves a task out of them clears it in the same UPDATE, and one
-- that forgets fails with 23514 (Astra's B2), so a cancelled, failed or quarantined task never
-- charges a bucket's room, and a task that comes back to ready (resume) never returns admitted.
-- Added NOT VALID: on an upgrade E17's batch step validates it, so adding it scans nothing under an
-- exclusive lock; every row written since is checked.
alter table ripresa.tasks
  add column rate_admitted boolean not null default false,
  add constraint tasks_rate_admitted_live check (not rate_admitted or state in ('ready', 'held')) not valid;
-- A bucket's rate-admitted tasks: the queue's own by the prefix, a key's by one exact probe. The
-- state predicate is the index's own, so a finished, running or waiting row is never in a room
-- count's bounded scan.
create index tasks_rate_admitted on ripresa.tasks (queue, flow_key) where rate_admitted and state in ('ready', 'held');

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

-- The time p_us microseconds after the epoch, rounded up to the microsecond: whole hours and the
-- rest as whole microseconds, written as decimal text and read by interval's input, whose integer
-- fields are integer arithmetic. Not a product with an interval (the only * with an interval on
-- the right is double precision's, mul_d_interval) nor make_interval (its secs is double
-- precision): nothing on the take's path is double precision (Astra's B1 of the build's round 1).
create function ripresa.flow_rate_time(p_us numeric) returns timestamptz
language sql stable strict parallel safe
as $$
  select timestamptz 'epoch'
         + (div(ceil(p_us), 3600000000)::text || ' hours '
            || (ceil(p_us) - div(ceil(p_us), 3600000000) * 3600000000)::text || ' microseconds')::interval
$$;

-- The tokens a bucket of emission interval p_t and burst p_burst admits at a time, q =
-- least(burst, greatest(1, ceil(100 ms / T))): its next token for a slow rate, a tenth of a
-- second's for a fast one, so the flow job visits a bucket at most about 10 times a second (design
-- section 3, "The next admission time"). The ceiling from numeric's exact quotient and remainder.
create function ripresa.flow_rate_q(p_t numeric, p_burst int) returns int
language sql immutable strict parallel safe
as $$ select least(p_burst::numeric, greatest(1, div(100000, p_t) + (mod(100000, p_t) > 0)::int))::int $$;

-- A bucket's next admission time (design section 3), with its settings (NULL interval: 1,000;
-- NULL burst: the limit), p_tokens its available tokens at p_at, p_admitted its rate-admitted
-- tasks no claim has taken, and p_base the earliest time one of its shards gains a token (µs; NULL
-- when none of those counted can): when it will hold q tokens beyond those admitted. With S shards
-- refilling together the bucket gains a token each T after the first; with one, that is exact. A
-- bucket that needs no new token has room now: p_at (flow_rate_admit, which just admitted what it
-- could, waits 100 ms for what it couldn't: a task locked, or another bucket's). One whose burst is
-- all admitted, where only claims can make room, or none of whose counted shards can gain a token,
-- is due again after q tokens' time, and never sooner than 100 ms. Rounded up to the microsecond,
-- never before the token.
create function ripresa.flow_rate_due(
  p_limit int, p_interval_ms int, p_burst int, p_tokens int, p_admitted int, p_base numeric, p_at timestamptz)
returns timestamptz
language plpgsql stable
as $$
declare
  v_t numeric := ripresa.flow_rate_t(p_limit, coalesce(p_interval_ms, 1000));
  v_burst int := coalesce(p_burst, p_limit);
  v_q int := ripresa.flow_rate_q(v_t, v_burst);
  v_need int := least(v_burst, p_admitted + v_q) - p_tokens;
begin
  if v_need <= 0 and p_tokens > p_admitted then
    return p_at;
  elsif v_need <= 0 or p_base is null then
    return ripresa.flow_rate_time(ripresa.flow_rate_us(p_at) + greatest(v_q * v_t, 100000));
  end if;
  return ripresa.flow_rate_time(p_base + (v_need - 1) * v_t);
end $$;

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
--   the bucket; o_base is then the earliest time a shard gets a token (µs), the due time's base;
-- - all NULL: a shard locked by another transaction (it may have tokens) or the bucket being made,
--   and the caller leaves the task ready;
-- - with p_check, o_held and o_id when shard 0 shows held_due set (the bucket holds tasks), before
--   any token is looked for: read from shard 0's row as its lock returns it when the walk starts
--   there, else by a plain read (a hint: design section 5), and the caller decides the task's
--   no-overtaking (flow_rate_claim);
-- - o_seen, whether shard 0 was read with held_due set (path 2's cue, flow_rate_claim_admit).
-- The locked row is the decision's witness (contract section 3): under READ COMMITTED the lock
-- returns the latest committed version; under REPEATABLE READ and SERIALIZABLE a row changed since
-- the snapshot raises 40001 (design section 4).
create function ripresa.flow_rate_try(
  p_queue text, p_key text, p_limit int, p_interval_ms int, p_burst int, p_at timestamptz,
  p_check boolean default false,
  out o_id bigint, out o_shard int, out o_tat numeric, out o_base numeric, out o_held boolean, out o_seen boolean)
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
  v_due timestamptz;
  v_busy boolean := false;
  v_made boolean := false;
begin
  o_held := false;
  o_seen := false;
  if p_check and v_off <> 0 then
    select r.id, r.held_due is not null into v_id, o_held from ripresa.flow_rates as r
    where r.queue = p_queue and r.key = p_key and r.shard = 0;
    if coalesce(o_held, false) then
      o_id := v_id;
      o_seen := true;
      return;
    end if;
    o_held := false;
  end if;
  for i in 0 .. v_s - 1 loop
    v_shard := (v_off + i) % v_s;
    select r.id, r.tat, r.held_due into v_id, v_tat, v_due from ripresa.flow_rates as r
    where r.queue = p_queue and r.key = p_key and r.shard = v_shard
    for no key update skip locked;
    if not found then
      select r.id, r.held_due into v_id, v_due from ripresa.flow_rates as r
      where r.queue = p_queue and r.key = p_key and r.shard = v_shard;
      if v_made or found then
        -- Another transaction holds it; shard 0's held_due as a plain read returns it.
        if v_shard = 0 and v_due is not null then
          o_seen := true;
          if p_check then
            o_id := v_id;
            o_held := true;
            return;
          end if;
        end if;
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
    if v_shard = 0 and v_due is not null then
      o_seen := true;
      if p_check then
        o_id := v_id;
        o_held := true;
        return;
      end if;
    end if;
    o_id := v_id;
    v_share := ripresa.flow_rate_share(v_burst, v_s, v_shard);
    if ripresa.flow_rate_allows(v_tat, v_at, v_t, v_share) then
      o_shard := v_shard;
      o_tat := greatest(v_tat, v_at) + v_t;
      o_base := null;
      return;
    end if;
    o_base := least(o_base, v_tat - (v_share - 1) * v_t);
  end loop;
  if v_busy then
    o_id := null;
    o_base := null;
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

-- The claim's take (T03), for a task of queue p_queue with concurrency key p_key at fence time
-- p_at, over every bucket it is under in lock order: the queue's own (p_limit set), then its key's
-- (p_limit_key set and the task has a key). Called by flow_claim after the slots said yes; it
-- spends one token in each bucket only when every bucket has one (design sections 1 and 2: a start
-- spends, whatever attempt it is). Returns 0 when it spent; a bucket's id when that bucket had no
-- token (every shard locked here and empty), and the caller parks the task as held by it; -1 when a
-- bucket is locked by another transaction or being made, and the caller leaves the task ready.
-- A park writes the bucket's held_due under its shard 0's lock every time, coalesce(held_due, its
-- next admission time), a HOT update when it doesn't change (design section 3, "held_due and
-- stranding"): a park either committed before the flow job locked the bucket, and the job sees
-- its task, or locks after the job committed and sees held_due NULL, so no park is stranded. The
-- due time counts no admitted task (a park reads none): an early due costs the job one visit.
-- No overtaking (path 4, design sections 3 and 3a): a bucket whose shard 0 shows held_due set holds
-- tasks, and a task its buckets didn't admit (tasks.rate_admitted false, read by p_task_id only
-- then; NULL: none) is parked on the first such bucket in lock order instead of spending a token,
-- holding shard 0 (without it, or with held_due gone by the lock's version, it takes as any task;
-- shard 0 another transaction holds leaves the task ready). A rate-admitted task is never parked
-- for it, only by a bucket without a token.
create function ripresa.flow_rate_claim(
  p_queue text, p_key text, p_limit int, p_interval_ms int, p_burst int,
  p_limit_key int, p_interval_ms_key int, p_burst_key int, p_at timestamptz, p_task_id uuid default null)
returns bigint
language plpgsql
as $$
declare
  v_own record;
  v_key record;
  v_seen boolean := false;
begin
  if p_limit is not null then
    select * into v_own from ripresa.flow_rate_claim_bucket(p_queue, '', p_limit, p_interval_ms, p_burst, p_at, p_task_id);
    if v_own.o_park <> 0 then
      return v_own.o_park;
    end if;
    v_seen := coalesce(v_own.o_seen, false);
  end if;
  if p_limit_key is not null and p_key is not null then
    select * into v_key from ripresa.flow_rate_claim_bucket(p_queue, p_key, p_limit_key, p_interval_ms_key,
      p_burst_key, p_at, p_task_id);
    if v_key.o_park <> 0 then
      return v_key.o_park;
    end if;
    v_seen := v_seen or coalesce(v_key.o_seen, false);
    perform ripresa.flow_rate_spend(v_key.o_id, v_key.o_shard, v_key.o_tat);
  end if;
  if p_limit is not null then
    perform ripresa.flow_rate_spend(v_own.o_id, v_own.o_shard, v_own.o_tat);
  end if;
  -- Path 2: a bucket it took from holds tasks.
  if v_seen then
    perform ripresa.flow_rate_claim_admit(p_queue, p_key, p_limit, p_interval_ms, p_burst,
      p_limit_key, p_interval_ms_key, p_burst_key, p_at, p_task_id);
  end if;
  return 0;
end $$;

-- flow_rate_claim's decision on one bucket: o_park 0 with the shard to spend (o_id, o_shard,
-- o_tat), a bucket's id to park the task on, or -1 to leave it ready; o_seen, whether its shard 0
-- was read with held_due set.
create function ripresa.flow_rate_claim_bucket(
  p_queue text, p_key text, p_limit int, p_interval_ms int, p_burst int, p_at timestamptz, p_task_id uuid,
  out o_park bigint, out o_id bigint, out o_shard int, out o_tat numeric, out o_seen boolean)
language plpgsql
as $$
declare
  r record;
  v_due timestamptz;
begin
  select * into r from ripresa.flow_rate_try(p_queue, p_key, p_limit, p_interval_ms, p_burst, p_at, true);
  o_seen := r.o_seen;
  if r.o_held then
    if not coalesce((select t.rate_admitted from ripresa.tasks as t where t.id = p_task_id), false) then
      select x.held_due into v_due from ripresa.flow_rates as x where x.id = r.o_id and x.shard = 0
      for no key update skip locked;
      if not found then
        o_park := -1;
        return;
      end if;
      if v_due is not null then
        -- The park's write of held_due, unchanged.
        update ripresa.flow_rates as x set held_due = x.held_due where x.id = r.o_id and x.shard = 0;
        o_park := r.o_id;
        return;
      end if;
    end if;
    select * into r from ripresa.flow_rate_try(p_queue, p_key, p_limit, p_interval_ms, p_burst, p_at, false);
    o_seen := o_seen or r.o_seen;
  end if;
  if r.o_shard is null then
    if r.o_id is not null then
      update ripresa.flow_rates as x
      set held_due = coalesce(x.held_due, ripresa.flow_rate_due(p_limit, p_interval_ms, p_burst, 0, 0, r.o_base, p_at))
      where x.id = r.o_id and x.shard = 0;
    end if;
    o_park := coalesce(r.o_id, -1);
    return;
  end if;
  o_park := 0;
  o_id := r.o_id;
  o_shard := r.o_shard;
  o_tat := r.o_tat;
end $$;

-- Path 2 (design sections 3 and 3a): a claim that spent a token of a bucket holding tasks admits,
-- jointly, held tasks whose every bucket it holds, up to the room left after its take in each: the
-- queue's bucket's keyless tasks (and keyed ones when the queue has no per-key rate) and, for a
-- keyed claim, the tasks of its key that either bucket holds. Shard 0 of each of its buckets is
-- locked first (flow_rate_room: SKIP LOCKED, its own already when the take used it), and one it
-- can't lock skips path 2. It reads at most 100 rows of each list, each task locked without
-- waiting, and moves nothing: the job admits the rest. Under sustained demand each take so admits
-- what accrued since the last, without tick. The claimed task p_task_id, whose token the take just
-- spent, still carries its admission until the claim's start clears it, so it isn't counted twice.
-- Then, under the shard 0 locks it holds, each of its buckets that holds tasks or that an admission
-- here charged: the witness write and the due time the take refreshed (below). Returns the tasks
-- admitted.
create function ripresa.flow_rate_claim_admit(
  p_queue text, p_key text, p_limit int, p_interval_ms int, p_burst int,
  p_limit_key int, p_interval_ms_key int, p_burst_key int, p_at timestamptz, p_task_id uuid)
returns int
language plpgsql
as $$
declare
  v_keyed boolean := p_limit_key is not null and p_key is not null;
  v_self int := coalesce((select t.rate_admitted::int from ripresa.tasks as t where t.id = p_task_id), 0);
  v_own record;
  v_key record;
  v_room_own int;
  v_room_key int;
  v_n int := 0;
  -- The admissions charged to the queue's bucket and to the key's.
  v_n_own int := 0;
  v_n_key int := 0;
  v_due timestamptz;
  t record;
begin
  if p_limit is not null then
    select * into v_own from ripresa.flow_rate_room(p_queue, '', p_limit, p_interval_ms, p_burst, p_at);
    if v_own.o_id is null then
      return 0;
    end if;
    v_room_own := case when v_own.o_admitted > least(coalesce(p_burst, p_limit), 1000) then 0
                       else greatest(0, v_own.o_tokens - v_own.o_admitted + v_self) end;
  end if;
  if v_keyed then
    select * into v_key from ripresa.flow_rate_room(p_queue, p_key, p_limit_key, p_interval_ms_key, p_burst_key, p_at);
    if v_key.o_id is null then
      return 0;
    end if;
    v_room_key := case when v_key.o_admitted > least(coalesce(p_burst_key, p_limit_key), 1000) then 0
                       else greatest(0, v_key.o_tokens - v_key.o_admitted + v_self) end;
  end if;
  if p_limit is not null then
    for t in
      select h.id, h.flow_key from ripresa.tasks as h where h.state = 'held' and h.held_by = v_own.o_id
      order by h.claim_rank, h.run_at, h.id limit 100
    loop
      exit when v_room_own <= 0;
      -- A task of another key is under a bucket this claim doesn't hold.
      continue when p_limit_key is not null and t.flow_key is not null
        and (not v_keyed or t.flow_key <> p_key or v_room_key <= 0);
      perform 1 from ripresa.tasks as h where h.id = t.id and h.state = 'held' and h.held_by = v_own.o_id
      for no key update skip locked;
      continue when not found;
      update ripresa.tasks as h set state = 'ready', run_at = p_at, held_by = null, rate_admitted = true,
        entered_by = ripresa.entered_code('admit'), entered_at = p_at
      where h.id = t.id;
      v_room_own := v_room_own - 1;
      v_n_own := v_n_own + 1;
      if p_limit_key is not null and t.flow_key is not null then
        v_room_key := v_room_key - 1;
        v_n_key := v_n_key + 1;
      end if;
      v_n := v_n + 1;
    end loop;
  end if;
  if v_keyed then
    for t in
      select h.id from ripresa.tasks as h where h.state = 'held' and h.held_by = v_key.o_id
      order by h.claim_rank, h.run_at, h.id limit 100
    loop
      exit when v_room_key <= 0 or (p_limit is not null and v_room_own <= 0);
      perform 1 from ripresa.tasks as h where h.id = t.id and h.state = 'held' and h.held_by = v_key.o_id
      for no key update skip locked;
      continue when not found;
      update ripresa.tasks as h set state = 'ready', run_at = p_at, held_by = null, rate_admitted = true,
        entered_by = ripresa.entered_code('admit'), entered_at = p_at
      where h.id = t.id;
      v_room_key := v_room_key - 1;
      v_n_key := v_n_key + 1;
      if p_limit is not null then
        v_room_own := v_room_own - 1;
        v_n_own := v_n_own + 1;
      end if;
      v_n := v_n + 1;
    end loop;
  end if;
  -- Every bucket an admission here charged gets its shard 0 written, held_due kept or brought
  -- forward: the write witness of design section 4 (Astra's R2-B4), so a transaction whose
  -- snapshot predates these admissions gets 40001 at its lock on the bucket instead of counting
  -- the admitted tasks from before them. And the due time this take moved (Astra's R2-B3): the
  -- admitted task this claim starts no longer holds a reservation, so a bucket whose burst was all
  -- admitted (due q tokens' time and at least 100 ms on, flow_rate_due) is due at its next token;
  -- room left that this path couldn't use (tasks under a bucket it doesn't hold, or locked) 100 ms
  -- on, as the job's own walk leaves it. Only ever earlier, and only while the bucket holds tasks
  -- (held_due set): an unchanged due time and no admission write nothing.
  if p_limit is not null then
    v_due := ripresa.flow_rate_due(p_limit, p_interval_ms, p_burst, v_own.o_tokens,
      v_own.o_admitted - v_self + v_n_own, v_own.o_base, p_at);
    if v_due <= p_at then
      v_due := ripresa.flow_rate_time(ripresa.flow_rate_us(p_at) + 100000);
    end if;
    update ripresa.flow_rates as x set held_due = case when x.held_due > v_due then v_due else x.held_due end
    where x.id = v_own.o_id and x.shard = 0 and (v_n_own > 0 or x.held_due > v_due);
  end if;
  if v_keyed then
    v_due := ripresa.flow_rate_due(p_limit_key, p_interval_ms_key, p_burst_key, v_key.o_tokens,
      v_key.o_admitted - v_self + v_n_key, v_key.o_base, p_at);
    if v_due <= p_at then
      v_due := ripresa.flow_rate_time(ripresa.flow_rate_us(p_at) + 100000);
    end if;
    update ripresa.flow_rates as x set held_due = case when x.held_due > v_due then v_due else x.held_due end
    where x.id = v_key.o_id and x.shard = 0 and (v_n_key > 0 or x.held_due > v_due);
  end if;
  return v_n;
end $$;

-- A bucket's room for admissions at p_at (design sections 3a and 5): the available tokens of the
-- shards this transaction holds locked (shard 0 first, FOR NO KEY UPDATE SKIP LOCKED; a shard it
-- can't lock counts 0), minus the rate-admitted tasks under the bucket no claim has taken yet,
-- counted in a bounded scan of tasks_rate_admitted with the index's own predicate (at most 1,001
-- rows: a saturated count is no room, as flow_admit's). o_id NULL when shard 0 is locked by another
-- transaction or the bucket is being made: the admitter skips its tasks this round. A bucket not
-- yet made is made, full, and so are the usable shards a raised rate added beside a shard 0 that
-- exists (without waiting, as flow_rate_make does; Astra's S1): a bucket whose only tasks are held
-- counts them at once, with no claim to make them. Also returned for the due time
-- (flow_rate_due): o_tokens, those shards' tokens; o_admitted, the count; o_base, the earliest time
-- one of those shards not full gains a token (µs), NULL when all are full.
create function ripresa.flow_rate_room(
  p_queue text, p_key text, p_limit int, p_interval_ms int, p_burst int, p_at timestamptz,
  out o_id bigint, out o_room int, out o_tokens int, out o_admitted int, out o_base numeric)
language plpgsql
as $$
declare
  v_interval int := coalesce(p_interval_ms, 1000);
  v_burst int := coalesce(p_burst, p_limit);
  v_s int := ripresa.flow_rate_shards(p_limit, v_interval, v_burst);
  v_t numeric := ripresa.flow_rate_t(p_limit, v_interval) * v_s;
  v_at numeric := ripresa.flow_rate_us(p_at);
  v_tat numeric;
  v_share int;
  v_n int;
  v_tokens int;
  v_admitted int;
  v_made boolean := false;
begin
  select r.id, r.tat into o_id, v_tat from ripresa.flow_rates as r
  where r.queue = p_queue and r.key = p_key and r.shard = 0
  for no key update skip locked;
  if not found then
    if exists (select 1 from ripresa.flow_rates as r where r.queue = p_queue and r.key = p_key and r.shard = 0)
       or not ripresa.flow_rate_make(p_queue, p_key, v_s, p_at) then
      return;
    end if;
    select r.id, r.tat into o_id, v_tat from ripresa.flow_rates as r
    where r.queue = p_queue and r.key = p_key and r.shard = 0
    for no key update skip locked;
    if not found then
      return;
    end if;
  end if;
  v_share := ripresa.flow_rate_share(v_burst, v_s, 0);
  v_tokens := ripresa.flow_rate_tokens(v_tat, v_at, v_t, v_share);
  if v_tokens < v_share then
    -- The shard's next token: tokens(t) >= n + 1 from t = tat - (share - n - 1)·T·S, after p_at.
    o_base := v_tat - (v_share - v_tokens - 1) * v_t;
  end if;
  for s in 1 .. v_s - 1 loop
    select r.tat into v_tat from ripresa.flow_rates as r
    where r.queue = p_queue and r.key = p_key and r.shard = s
    for no key update skip locked;
    if not found and not v_made
       and not exists (select 1 from ripresa.flow_rates as r where r.queue = p_queue and r.key = p_key and r.shard = s) then
      -- Missing: a shard a raised rate added. Made once, full; another maker leaves it at 0.
      v_made := true;
      if ripresa.flow_rate_make(p_queue, p_key, v_s, p_at) then
        select r.tat into v_tat from ripresa.flow_rates as r
        where r.queue = p_queue and r.key = p_key and r.shard = s
        for no key update skip locked;
      end if;
    end if;
    if found then
      v_share := ripresa.flow_rate_share(v_burst, v_s, s);
      v_n := ripresa.flow_rate_tokens(v_tat, v_at, v_t, v_share);
      v_tokens := v_tokens + v_n;
      if v_n < v_share then
        o_base := least(o_base, v_tat - (v_share - v_n - 1) * v_t);
      end if;
    end if;
  end loop;
  if p_key = '' then
    select count(*) into v_admitted from (
      select 1 from ripresa.tasks as t
      where t.queue = p_queue and t.rate_admitted and t.state in ('ready', 'held')
      limit 1001) as a;
  else
    select count(*) into v_admitted from (
      select 1 from ripresa.tasks as t
      where t.queue = p_queue and t.flow_key = p_key and t.rate_admitted and t.state in ('ready', 'held')
      limit 1001) as a;
  end if;
  o_room := case when v_admitted > least(v_burst, 1000) then 0 else greatest(0, v_tokens - v_admitted) end;
  o_tokens := v_tokens;
  o_admitted := v_admitted;
end $$;

-- flow_rate_room for bucket p_key of queue row p_queue ('' its own), with that bucket's settings.
create function ripresa.flow_rate_room_of(p_queue ripresa.queues, p_key text, p_at timestamptz,
  out o_id bigint, out o_room int, out o_tokens int, out o_admitted int, out o_base numeric)
language plpgsql
as $$
begin
  if p_key = '' then
    select * into o_id, o_room, o_tokens, o_admitted, o_base from ripresa.flow_rate_room(p_queue.name, '',
      p_queue.rate_limit, p_queue.rate_interval_ms, p_queue.rate_burst, p_at);
  else
    select * into o_id, o_room, o_tokens, o_admitted, o_base from ripresa.flow_rate_room(p_queue.name, p_key,
      p_queue.rate_limit_per_key, p_queue.rate_interval_ms_per_key, p_queue.rate_burst_per_key, p_at);
  end if;
end $$;

-- flow_rate_due for bucket p_key of queue row p_queue ('' its own), with that bucket's settings.
create function ripresa.flow_rate_due_of(
  p_queue ripresa.queues, p_key text, p_tokens int, p_admitted int, p_base numeric, p_at timestamptz)
returns timestamptz
language sql stable
as $$
  select case when p_key = ''
    then ripresa.flow_rate_due(p_queue.rate_limit, p_queue.rate_interval_ms, p_queue.rate_burst, p_tokens, p_admitted, p_base, p_at)
    else ripresa.flow_rate_due(p_queue.rate_limit_per_key, p_queue.rate_interval_ms_per_key, p_queue.rate_burst_per_key,
      p_tokens, p_admitted, p_base, p_at) end
$$;

-- Whether queue row p_queue's settings name bucket p_key ('' its own): a rate is set for it.
create function ripresa.flow_rate_named(p_queue ripresa.queues, p_key text) returns boolean
language sql stable
as $$
  select case when p_key = '' then p_queue.rate_limit is not null else p_queue.rate_limit_per_key is not null end
$$;

-- The cost in the flow job's work allowance (760_flow_tick.sql, Astra's R2-B1) of using bucket
-- p_key of queue row p_queue ('' its own) in an admission, a move or a release: its shards locked
-- (S, from the settings; 8 when the settings name no such rate), the shards a missing bucket's
-- making inserts (S again), and the one write of its shard 0 (its held_due or its witness).
create function ripresa.flow_rate_open_cost(p_queue ripresa.queues, p_key text) returns int
language sql stable
as $$
  select 2 * coalesce(case when p_key = ''
    then ripresa.flow_rate_shards(p_queue.rate_limit, coalesce(p_queue.rate_interval_ms, 1000),
           coalesce(p_queue.rate_burst, p_queue.rate_limit))
    else ripresa.flow_rate_shards(p_queue.rate_limit_per_key, coalesce(p_queue.rate_interval_ms_per_key, 1000),
           coalesce(p_queue.rate_burst_per_key, p_queue.rate_limit_per_key)) end, 8) + 1
$$;

-- Joint admission (T21 by a bucket, design section 3a) of up to p_max tasks held by bucket
-- (p_queue, p_key) (key '' for the queue's own), oldest first, at p_at, within p_work units of the
-- flow job's work allowance: a task whose every bucket has room is admitted (ready, rate_admitted,
-- held_by NULL) and charges each of them; one whose holding bucket has room but another of its
-- buckets hasn't moves to the first such bucket in lock order (held_by := it), keeping its place in
-- claim order; the walk stops at the first task its holding bucket has no room for. It starts after
-- the bucket's held_after when that is set (a walk its row limit or the allowance cut), from the first
-- task otherwise, and leaves held_after at the last task it read when cut so, else NULL: a bucket's
-- walks go round its held tasks, each reaching tasks past the last one's. A bucket it
-- can't lock skips the task (all or nothing). Every bucket is held, shard 0 first, until the
-- caller's transaction ends (a key's bucket after the queue's when the queue has a rate: lock
-- order). Then the writes, under the shard 0 locks it holds (design section 3, "held_due and
-- stranding"; section 4): the holding bucket's held_due is its next admission time while it holds
-- a task, p_at while the allowance or p_max cut the walk with tasks left, NULL once it holds none;
-- a bucket a task moved to gets one if it has none (the same write as a park); and every bucket an
-- admission charged has its shard 0 written, its held_due unchanged when nothing else changes it:
-- the admission's witness (Astra's R2-B4), so a transaction whose snapshot predates it gets 40001
-- at its lock on any of them, whichever list it admits from.
-- The work (o_work, at most p_work): each held task the walk reads, 1 (its lock and its write);
-- each bucket it uses, flow_rate_open_cost, charged before it is locked; nothing more. o_capped:
-- the allowance, its row limit (500) or p_max stopped the walk with tasks left, and the bucket is due
-- again now, its next walk going on after the last task read; a walk that reached the last task
-- with room it couldn't use (every task it read locked, or under a bucket it couldn't lock) is due
-- 100 ms on, so a bucket whose tasks are all locked is walked round once, then backs off. Returns
-- nothing, writing nothing, when the holding
-- bucket doesn't exist or its shard 0 is another transaction's (its cost charged all the same). A
-- bucket the queue's settings no longer name admits nothing and its held_due is cleared: the flow
-- job retires it and releases its tasks (760_flow_tick.sql). The flow job's paths 1 and 3 call it.
create function ripresa.flow_rate_admit_work(p_queue text, p_key text, p_at timestamptz, p_max int, p_work int,
  out o_admitted int, out o_work int, out o_capped boolean)
language plpgsql
as $$
declare
  v_queue ripresa.queues;
  v_id bigint;
  -- By bucket: flow_rate_room's row (o_id NULL: not locked), its room and count kept current.
  v_info jsonb := '{}';
  v_moved text[] := '{}';
  v_charged text[] := '{}';
  v_changed int := 0;
  v_due timestamptz;
  v_buckets text[];
  v_to text;
  v_ok boolean;
  v_cost int;
  v_limit int;
  v_read int := 0;
  -- The walk's start (held_after) and the last task it read: claim order.
  v_from_rank timestamptz;
  v_from_run timestamptz;
  v_from_id uuid;
  v_last_rank timestamptz;
  v_last_run timestamptz;
  v_last_id uuid;
  -- The row limit or the allowance cut the walk with tasks left.
  v_cut boolean := false;
  b text;
  rr record;
  t record;
begin
  o_admitted := 0;
  o_work := 0;
  o_capped := false;
  select * into v_queue from ripresa.queues as q where q.name = p_queue;
  if not exists (select 1 from ripresa.flow_rates as r where r.queue = p_queue and r.key = p_key and r.shard = 0) then
    return;
  end if;
  if not coalesce(ripresa.flow_rate_named(v_queue, p_key), false) then
    -- Its shard 0 locked and written.
    if p_work < 2 then
      o_capped := true;
      return;
    end if;
    o_work := 2;
    update ripresa.flow_rates as r set held_due = null
    where r.id = (select r0.id from ripresa.flow_rates as r0
                  where r0.queue = p_queue and r0.key = p_key and r0.shard = 0 for no key update skip locked)
      and r.shard = 0 and r.held_due is not null;
    return;
  end if;
  -- The holding bucket, and the queue's before it for a key's: their cost and a task's at least.
  v_cost := ripresa.flow_rate_open_cost(v_queue, p_key)
    + case when p_key <> '' and v_queue.rate_limit is not null then ripresa.flow_rate_open_cost(v_queue, '') else 0 end;
  if p_work < v_cost + 1 then
    o_capped := true;
    return;
  end if;
  o_work := v_cost;
  if p_key <> '' and v_queue.rate_limit is not null then
    select * into rr from ripresa.flow_rate_room_of(v_queue, '', p_at);
    v_info := jsonb_build_object('', to_jsonb(rr));
  end if;
  select * into rr from ripresa.flow_rate_room_of(v_queue, p_key, p_at);
  if rr.o_id is null then
    return;
  end if;
  v_id := rr.o_id;
  v_info := v_info || jsonb_build_object(p_key, to_jsonb(rr));
  -- Its shard 0, locked by flow_rate_room_of: where the walk starts.
  select r.held_after_rank, r.held_after_run_at, r.held_after_id into v_from_rank, v_from_run, v_from_id
  from ripresa.flow_rates as r where r.id = v_id and r.shard = 0;
  v_last_rank := v_from_rank;
  v_last_run := v_from_run;
  v_last_id := v_from_id;
  -- From the first: a start before every task, so the walk is one index range scan on tasks_held
  -- either way, under a generic plan too (a task's claim_rank and run_at are finite: above the
  -- start whatever its id).
  if v_from_id is null then
    v_from_rank := '-infinity';
    v_from_run := '-infinity';
    v_from_id := '00000000-0000-0000-0000-000000000000';
  end if;
  -- No more rows read than the allowance can charge.
  v_limit := least(500, p_work - o_work);
  for t in
    select h.id, h.flow_key, h.claim_rank, h.run_at from ripresa.tasks as h
    where h.state = 'held' and h.held_by = v_id
      and (h.claim_rank, h.run_at, h.id) > (v_from_rank, v_from_run, v_from_id)
    order by h.claim_rank, h.run_at, h.id
    limit v_limit
  loop
    -- The holding bucket without room stops the walk.
    exit when (v_info -> p_key ->> 'o_room')::int <= 0;
    if o_admitted >= p_max then
      o_capped := true;
      exit;
    end if;
    -- Its buckets, in lock order: the queue's own, then its key's.
    v_buckets := '{}';
    if v_queue.rate_limit is not null then
      v_buckets := v_buckets || ''::text;
    end if;
    if v_queue.rate_limit_per_key is not null and t.flow_key is not null then
      v_buckets := v_buckets || t.flow_key;
    end if;
    -- Its cost: its row and each of its buckets not used yet, within the allowance.
    v_cost := 1;
    foreach b in array v_buckets loop
      if not v_info ? b then
        v_cost := v_cost + ripresa.flow_rate_open_cost(v_queue, b);
      end if;
    end loop;
    if o_work + v_cost > p_work then
      o_capped := true;
      v_cut := true;
      exit;
    end if;
    o_work := o_work + v_cost;
    v_read := v_read + 1;
    v_last_rank := t.claim_rank;
    v_last_run := t.run_at;
    v_last_id := t.id;
    v_ok := true;
    v_to := null;
    foreach b in array v_buckets loop
      if not v_info ? b then
        select * into rr from ripresa.flow_rate_room_of(v_queue, b, p_at);
        v_info := v_info || jsonb_build_object(b, to_jsonb(rr));
      end if;
      if v_info -> b ->> 'o_id' is null then
        v_ok := false;
      elsif (v_info -> b ->> 'o_room')::int <= 0 and v_to is null then
        v_to := b;
      end if;
    end loop;
    continue when not v_ok;
    -- The task's own row, without waiting; a task another transaction holds is left for later.
    perform 1 from ripresa.tasks as h where h.id = t.id and h.state = 'held' and h.held_by = v_id
    for no key update skip locked;
    continue when not found;
    if v_to is null then
      update ripresa.tasks as h set state = 'ready', run_at = p_at, held_by = null, rate_admitted = true,
        entered_by = ripresa.entered_code('admit'), entered_at = p_at
      where h.id = t.id;
      foreach b in array v_buckets loop
        v_info := jsonb_set(jsonb_set(v_info, array[b, 'o_room'], to_jsonb((v_info -> b ->> 'o_room')::int - 1)),
          array[b, 'o_admitted'], to_jsonb((v_info -> b ->> 'o_admitted')::int + 1));
        if not b = any (v_charged) then
          v_charged := v_charged || b;
        end if;
      end loop;
      o_admitted := o_admitted + 1;
    else
      update ripresa.tasks as h set held_by = (v_info -> v_to ->> 'o_id')::bigint where h.id = t.id;
      if not v_to = any (v_moved) then
        v_moved := v_moved || v_to;
      end if;
    end if;
    v_changed := v_changed + 1;
  end loop;
  -- A walk its row limit ended may have left tasks: the next goes on after the last it read.
  if not o_capped and v_read >= v_limit then
    o_capped := true;
    v_cut := true;
  end if;
  if not v_cut then
    -- It reached the last task, or stopped for room or p_max: the next starts from the first.
    v_last_rank := null;
    v_last_run := null;
    v_last_id := null;
  end if;
  if o_capped then
    v_due := p_at;
  elsif exists (select 1 from ripresa.tasks as h where h.state = 'held' and h.held_by = v_id) then
    v_due := ripresa.flow_rate_due_of(v_queue, p_key, (v_info -> p_key ->> 'o_tokens')::int,
      (v_info -> p_key ->> 'o_admitted')::int, (v_info -> p_key ->> 'o_base')::numeric, p_at);
    if v_due <= p_at then
      -- Room it couldn't use: a task locked, or under another bucket it couldn't lock.
      v_due := ripresa.flow_rate_time(ripresa.flow_rate_us(p_at) + 100000);
    end if;
  end if;
  update ripresa.flow_rates as r
  set held_due = v_due, held_after_rank = v_last_rank, held_after_run_at = v_last_run, held_after_id = v_last_id
  where r.id = v_id and r.shard = 0 and (r.held_due is distinct from v_due or p_key = any (v_charged)
    or r.held_after_id is distinct from v_last_id);
  -- The other buckets: a move's due time if it has none, an admission's witness; one write each.
  foreach b in array array(select distinct x from unnest(v_moved || v_charged) as x where x <> p_key) loop
    update ripresa.flow_rates as r
    set held_due = case when b = any (v_moved) and r.held_due is null
      then ripresa.flow_rate_due_of(v_queue, b, (v_info -> b ->> 'o_tokens')::int,
        (v_info -> b ->> 'o_admitted')::int, (v_info -> b ->> 'o_base')::numeric, p_at)
      else r.held_due end
    where r.id = (v_info -> b ->> 'o_id')::bigint and r.shard = 0 and (b = any (v_charged) or r.held_due is null);
  end loop;
end $$;

-- flow_rate_admit_work without the allowance (its walk's 500 rows bound it): the tasks admitted.
-- Tests and tools drive a bucket's admission with it.
create function ripresa.flow_rate_admit(p_queue text, p_key text, p_at timestamptz, p_max int) returns int
language plpgsql
as $$
begin
  return (select a.o_admitted from ripresa.flow_rate_admit_work(p_queue, p_key, p_at, p_max, 2147483647) as a);
end $$;

-- Path 5 (design section 3, "A claim's own admission"; Astra6's cadence finding): a claim of queue
-- p_queue for p_limit tasks first admits, jointly, up to p_limit held tasks of the queue's buckets
-- whose held_due has come, so the claim's walk then takes them in the same transaction, each
-- spending its token at the claim as every start does. Without it a bucket's token that comes
-- between the flow job's calls waits for the next call to be admitted and for the next claim after
-- that to be taken: with a small burst, the refill while an admitted task waits is lost, and a
-- worker that waits for the due time tick returns (the SDKs) starts about one task a wait. The
-- queue's first 10 due buckets in due order, read from flow_rates_queue_due without a lock (its
-- (queue, held_due) order, so no other queue's bucket is read), then each shard 0 locked by id FOR
-- NO KEY UPDATE SKIP LOCKED as the flow job's path 1 locks it (a bucket another transaction holds is
-- left to it and the job): at most 10 index entries and 10 lock probes a claim, however many of the
-- queue's buckets are due or busy (Astra R3: a SKIP LOCKED scan reads past every locked row), and
-- each admission flow_rate_admit_work's, within one batch of work (500) a bucket: nothing a claim
-- admits beyond its tokens, and nothing it admits that its walk can't take is lost (the task is
-- ready, rate-admitted, as the job's admission leaves it). A queue with a rate but no due bucket
-- costs its claims one index probe. Returns the tasks admitted.
create function ripresa.flow_rate_claim_due(p_queue text, p_limit int) returns int
language plpgsql
as $$
declare
  v_at timestamptz := ripresa.fence_now();
  v_n int := 0;
  v_res record;
  b record;
begin
  for b in
    select r.id, r.key from ripresa.flow_rates as r
    where r.queue = p_queue and r.held_due <= v_at
    order by r.queue, r.held_due
    limit 10
  loop
    exit when v_n >= p_limit;
    -- By its (id, shard) key; the due test as a filter on the version locked, kept from the index
    -- choice (PostgreSQL 18's skip scan otherwise probed flow_rates_due by id).
    perform 1 from ripresa.flow_rates as r where r.id = b.id and r.shard = 0 and (select r.held_due <= v_at)
    for no key update skip locked;
    continue when not found;
    select * into v_res from ripresa.flow_rate_admit_work(p_queue, b.key, v_at, p_limit - v_n, 500);
    v_n := v_n + v_res.o_admitted;
  end loop;
  return v_n;
end $$;

-- Queues whose put_queue removed a rate (rate_limit or rate_limit_per_key set to NULL), whose
-- buckets of it the flow job retires (flow_rate_retire_run, 760_flow_tick.sql). put_queue writes
-- the queue's row and this one, never a bucket (design section 3, "Removing a rate"); the job
-- deletes the row once no bucket of a removed rate is left. after_key: where the walk of the
-- queue's key buckets stopped, '' to start over.
create table ripresa.flow_rates_retire (
  queue text primary key,
  after_key text not null default ''
);
-- Where the retirement's walk of flow_rates_retire stopped: the last queue it began, '' to start
-- over (queue names are never empty). Each call goes on after it, round robin, so a queue whose
-- buckets other transactions hold costs a call its lock probes once a round and never keeps the
-- queues after it waiting (Astra6's retirement fairness finding).
alter table ripresa.flow_sweep add column rates_retire_after text not null default '';
-- Path 1's position in flow_rates_due (held_due, id): the last due bucket the previous call examined,
-- NULL from the first. Each call goes on after it and wraps once to the first, so due buckets
-- another transaction holds cost a call one charged probe each, once a round, and never keep the
-- buckets after them from path 1 however many they are (Astra R3: a SKIP LOCKED scan for the first
-- lockable bucket read past every locked one, uncharged, every call).
alter table ripresa.flow_sweep add column rates_due_after_at timestamptz;
alter table ripresa.flow_sweep add column rates_due_after_id bigint;
-- Where a removal's release of the tasks held by held_by stopped (flow_rate_release_work, or the
-- visit's window for an id under a queue with no rate: flow_held_window), after
-- this task in claim order (claim_rank, run_at, id): a row while a walk its row limit or the
-- allowance cut left tasks behind it (both read one task past their last to know), deleted by the
-- walk that reaches the last task and with the bucket. held_by is a bucket being retired or an id
-- that names nothing any more (a late hold), so the position can't live on a bucket's row. Tasks
-- another transaction holds, passed over SKIP LOCKED, so never keep every release from the tasks
-- behind them (Astra R4: 500 of 601 locked kept the other 101 held after the rate's removal, call
-- after call). A row whose id's tasks all leave held another way after a cut (a cancellation, a
-- deadline, an admission by id) is deleted by the job's sweep of the positions
-- (flow_rates_release_sweep; round 7: before it such a row stayed, never read again).
create table ripresa.flow_rates_release (
  held_by bigint primary key,
  after_rank timestamptz not null,
  after_run_at timestamptz not null,
  after_id uuid not null
);

-- Step 2 of a removal (design section 3, "Removing a rate"): tasks held by p_held_by, a bucket
-- being retired or an id that names neither a bucket nor a slot limit any more, oldest first from
-- where the last walk its row limit or allowance cut stopped (flow_rates_release), within p_work
-- units of the flow job's work allowance (Astra's R2-B1), each locked without waiting. A task its buckets didn't admit that is under another bucket still set (its queue's,
-- then its key's, in lock order) moves to it (held_by := it, its held_due set if NULL under its
-- shard 0's lock, made if missing, as joint admission's move: a bucket it can't lock leaves the
-- task for the next call); any other is ready with held_by NULL and its claim applies whatever
-- limits then exist. rate_admitted stays as it is (the remaining buckets count it; its claim clears
-- it). o_released: the tasks released or moved. o_work: each task read, 1 (its lock and its
-- write; one another transaction holds too), each bucket used, flow_rate_open_cost, charged before
-- it is locked, and the position's write or delete, 1 (held back). A walk its row limit or the
-- allowance cuts with a task after its last (the row limit's look-ahead: one index entry more read,
-- within the position's unit) records the last task it read and the next goes on after it; one that
-- reaches the last task deletes the position, and the next starts from the first (round 7: without
-- the look-ahead a walk whose row limit was exactly the tasks left recorded a position after the
-- last, which nothing then deleted). o_capped: the allowance stopped it, or its limit was less than
-- a full batch (500), with tasks left; a full batch the row limit ended is not capped (the next call
-- goes on after it), whatever it released.
create function ripresa.flow_rate_release_work(p_held_by bigint, p_at timestamptz, p_work int,
  out o_released int, out o_work int, out o_capped boolean)
language plpgsql
as $$
declare
  v_queue ripresa.queues;
  v_info jsonb := '{}';
  v_to bigint;
  v_admitted boolean;
  v_cost int;
  -- One unit held back for the position's write or delete.
  v_budget int := p_work - 1;
  v_limit int := greatest(0, least(500, p_work - 1));
  v_read int := 0;
  v_cut boolean := false;
  v_more boolean := false;
  v_pos_id uuid;
  v_from_rank timestamptz;
  v_from_run timestamptz;
  v_from_id uuid;
  v_last_rank timestamptz;
  v_last_run timestamptz;
  v_last_id uuid;
  b text;
  rr record;
  t record;
begin
  o_released := 0;
  o_work := 0;
  o_capped := false;
  if v_limit = 0 then
    o_capped := true;
    return;
  end if;
  select p.after_rank, p.after_run_at, p.after_id into v_from_rank, v_from_run, v_from_id
  from ripresa.flow_rates_release as p where p.held_by = p_held_by;
  v_pos_id := v_from_id;
  v_last_rank := v_from_rank;
  v_last_run := v_from_run;
  v_last_id := v_from_id;
  -- From the first: a start before every task, so the walk is one index range scan on tasks_held
  -- either way (as flow_rate_admit_work's).
  if v_from_id is null then
    v_from_rank := '-infinity';
    v_from_run := '-infinity';
    v_from_id := '00000000-0000-0000-0000-000000000000';
  end if;
  for t in
    select h.id, h.queue, h.flow_key, h.claim_rank, h.run_at from ripresa.tasks as h
    where h.state = 'held' and h.held_by = p_held_by
      and (h.claim_rank, h.run_at, h.id) > (v_from_rank, v_from_run, v_from_id)
    order by h.claim_rank, h.run_at, h.id
    limit v_limit + 1
  loop
    if v_read >= v_limit then
      -- The look-ahead: a task after the walk's last.
      v_more := true;
      exit;
    end if;
    if o_work >= v_budget then
      o_capped := true;
      v_cut := true;
      exit;
    end if;
    o_work := o_work + 1;
    v_read := v_read + 1;
    select h.rate_admitted into v_admitted from ripresa.tasks as h
    where h.id = t.id and h.state = 'held' and h.held_by = p_held_by
    for no key update skip locked;
    if not found then
      -- Another transaction's: read and charged; the walk goes on after it.
      v_last_rank := t.claim_rank;
      v_last_run := t.run_at;
      v_last_id := t.id;
      continue;
    end if;
    if v_queue.name is distinct from t.queue then
      select * into v_queue from ripresa.queues as q where q.name = t.queue;
      v_info := '{}';
    end if;
    v_to := null;
    if not v_admitted then
      foreach b in array array_remove(array[
          case when v_queue.rate_limit is not null then '' end,
          case when v_queue.rate_limit_per_key is not null then t.flow_key end], null) loop
        if not v_info ? b then
          v_cost := ripresa.flow_rate_open_cost(v_queue, b);
          if o_work + v_cost > v_budget then
            -- The task stays as it is, locked and charged: the allowance is spent, and the next walk
            -- reads it again (the position stays before it).
            o_capped := true;
            v_cut := true;
            v_to := -2;
            exit;
          end if;
          o_work := o_work + v_cost;
          select * into rr from ripresa.flow_rate_room_of(v_queue, b, p_at);
          v_info := v_info || jsonb_build_object(b, to_jsonb(rr));
        end if;
        continue when (v_info -> b ->> 'o_id')::bigint is not distinct from p_held_by;
        if v_info -> b ->> 'o_id' is null then
          -- A bucket it is under that this transaction can't lock: next call.
          v_to := -1;
        else
          v_to := (v_info -> b ->> 'o_id')::bigint;
          update ripresa.flow_rates as r
          set held_due = ripresa.flow_rate_due_of(v_queue, b, (v_info -> b ->> 'o_tokens')::int,
            (v_info -> b ->> 'o_admitted')::int, (v_info -> b ->> 'o_base')::numeric, p_at)
          where r.id = v_to and r.shard = 0 and r.held_due is null;
        end if;
        exit;
      end loop;
    end if;
    exit when v_to = -2;
    v_last_rank := t.claim_rank;
    v_last_run := t.run_at;
    v_last_id := t.id;
    -- Under a bucket it couldn't lock: passed over until the walk comes round again.
    continue when v_to = -1;
    if v_to is not null then
      update ripresa.tasks as h set held_by = v_to where h.id = t.id;
    else
      update ripresa.tasks as h set state = 'ready', run_at = p_at, held_by = null,
        entered_by = ripresa.entered_code('admit'), entered_at = p_at
      where h.id = t.id;
    end if;
    o_released := o_released + 1;
  end loop;
  -- A walk its row limit ended with a task after its last: the next goes on after the last it read
  -- (capped when the limit was the allowance's, less than a full batch).
  if not v_cut and v_more then
    v_cut := true;
    o_capped := o_capped or v_limit < 500;
  end if;
  if v_cut then
    if v_last_id is distinct from v_pos_id then
      insert into ripresa.flow_rates_release as p (held_by, after_rank, after_run_at, after_id)
      values (p_held_by, v_last_rank, v_last_run, v_last_id)
      on conflict (held_by) do update
      set after_rank = excluded.after_rank, after_run_at = excluded.after_run_at, after_id = excluded.after_id;
      o_work := o_work + 1;
    end if;
  elsif v_pos_id is not null then
    -- It reached the last task: the next walk starts from the first.
    delete from ripresa.flow_rates_release as p where p.held_by = p_held_by;
    o_work := o_work + 1;
  end if;
end $$;

-- The flow job visit's selection of the held tasks of p_held_by, an id that names neither a slot
-- limit nor a bucket under a queue with no rate (a removed limit, or a bucket a rate's final removal
-- retired that a late hold names: design section 3, "Late holds"), for its admission batch, which
-- keeps the slot admission's statement (flow_admit_rows), batches and error handling (deferral):
-- the window of at most p_work - 1 (and 500) tasks after the release position (flow_rates_release,
-- the same as flow_rate_release_work's for this id), read without a lock in claim order, each then
-- locked by id FOR NO KEY UPDATE SKIP LOCKED with its predicates checked on the version locked; one
-- another transaction holds, or deferred (unless p_clear), is passed over. bg-25 (round 5): a
-- `LIMIT room ... SKIP LOCKED` selection read past every locked task, uncharged, every call, and
-- never reached those behind them faster. o_items: the tasks locked; o_work: each task examined, 1
-- (the lock or its probe, and the admission's write), and the position's write or delete, 1 (held
-- back); a window with a task after its last (one index entry more read, its look-ahead, within the
-- position's unit) records the last task examined and the next goes on after it; one that reaches
-- the last task deletes the position, so no position outlives the tasks a window took last.
-- o_capped: the window was cut with tasks left (its size is the allowance's, less than a full
-- batch), or there was no room for one.
create function ripresa.flow_held_window(p_held_by bigint, p_work int, p_clear boolean,
  out o_items ripresa.tick_item[], out o_work int, out o_capped boolean)
language plpgsql
as $$
declare
  -- One unit held back for the position's write or delete.
  v_room int := greatest(0, least(500, p_work - 1));
  v_read int := 0;
  v_pos_id uuid;
  v_from_rank timestamptz;
  v_from_run timestamptz;
  v_from_id uuid;
  v_last_rank timestamptz;
  v_last_run timestamptz;
  v_last_id uuid;
  v_more boolean := false;
  v_item ripresa.tick_item;
  t record;
begin
  o_items := '{}';
  o_work := 0;
  o_capped := false;
  if v_room = 0 then
    o_capped := true;
    return;
  end if;
  select p.after_rank, p.after_run_at, p.after_id into v_from_rank, v_from_run, v_from_id
  from ripresa.flow_rates_release as p where p.held_by = p_held_by;
  v_pos_id := v_from_id;
  -- From the first: a start before every task, one index range scan on tasks_held either way.
  if v_from_id is null then
    v_from_rank := '-infinity';
    v_from_run := '-infinity';
    v_from_id := '00000000-0000-0000-0000-000000000000';
  end if;
  for t in
    select h.id, h.claim_rank, h.run_at from ripresa.tasks as h
    where h.state = 'held' and h.held_by = p_held_by
      and (h.claim_rank, h.run_at, h.id) > (v_from_rank, v_from_run, v_from_id)
    order by h.claim_rank, h.run_at, h.id
    limit v_room + 1
  loop
    if v_read >= v_room then
      -- The look-ahead: a task after the window's last.
      v_more := true;
      exit;
    end if;
    o_work := o_work + 1;
    v_read := v_read + 1;
    v_last_rank := t.claim_rank;
    v_last_run := t.run_at;
    v_last_id := t.id;
    continue when not p_clear and exists (select 1 from ripresa.tick_deferrals as d
                                          where d.job = 40 and d.task_id = t.id);
    select h.run_at, h.id, null::text into v_item from ripresa.tasks as h
    where h.id = t.id and h.state = 'held' and h.held_by = p_held_by
    for no key update skip locked;
    if found then
      o_items := o_items || v_item;
    end if;
  end loop;
  if v_more then
    -- Cut by its size: the next window goes on after the last task examined.
    o_capped := v_room < 500;
    if v_last_id is distinct from v_pos_id then
      insert into ripresa.flow_rates_release as p (held_by, after_rank, after_run_at, after_id)
      values (p_held_by, v_last_rank, v_last_run, v_last_id)
      on conflict (held_by) do update
      set after_rank = excluded.after_rank, after_run_at = excluded.after_run_at, after_id = excluded.after_id;
      o_work := o_work + 1;
    end if;
  elsif v_pos_id is not null then
    -- It reached the last task: the next window starts from the first.
    delete from ripresa.flow_rates_release as p where p.held_by = p_held_by;
    o_work := o_work + 1;
  end if;
end $$;

-- The flow job's visit of a live slot limit with room (760 tick_flow, round 10; the coordinator's
-- decision of 2026-11-10: the limit keeps its bound, and the next-tick promise becomes a
-- work-qualified one). Before, `limit room ... for update skip locked` over the limit's held tasks
-- read past every locked one, uncharged (2,000 locked rows read for one admission). Now a charged,
-- resumable frontier over tasks_held, in claim order, the position kept in flow_rates_release (the
-- id is the limit's, from flow_keys' sequence, never a bucket's), which the release sweep deletes
-- once the id holds no task:
-- - the head: the limit's first v_head (10) candidates from the first, every visit, at most half
--   the window, so a task near the front that another transaction let go is taken in order;
-- - then on from the saved position (or from the head's last examined, whichever is later), up to
--   the window: at most p_work - 1, and 500, candidates in all, one unit held back for the
--   position's write or delete;
-- each candidate read without a lock by its index entry (the deferred ones passed over unless
-- p_clear), then locked by its id FOR NO KEY UPDATE SKIP LOCKED with the predicates tested again
-- on the version locked, and charged 1 whether taken, locked or deferred; at most p_room taken.
-- A one-row look-ahead: a frontier that reaches the last task deletes the position, so the next
-- round starts behind the head. o_capped: the window was cut by p_work with a task after it (the
-- caller visits the limit again from the position). So a held task is examined within
-- ceil(held / (window - head)) visits of its limit that have room; ordering holds among the tasks
-- the head and the frontier examine, and a task behind the head that becomes takeable (another
-- transaction lets it go, or it is held with a claim rank before the frontier) after the frontier
-- passed waits at most one round of the frontier.
create function ripresa.flow_limit_window(p_key bigint, p_room int, p_work int, p_clear boolean,
  out o_items ripresa.tick_item[], out o_work int, out o_capped boolean)
language plpgsql
as $$
declare
  v_head constant int := 10;
  v_max int := greatest(0, least(500, p_work - 1));
  v_hmax int;
  v_read int := 0;
  v_pos_rank timestamptz;
  v_pos_run timestamptz;
  v_pos_id uuid;
  v_from_rank timestamptz := '-infinity';
  v_from_run timestamptz := '-infinity';
  v_from_id uuid := '00000000-0000-0000-0000-000000000000';
  v_last_id uuid;
  v_moved boolean := false;
  v_more boolean := false;
  v_item ripresa.tick_item;
  t record;
begin
  o_items := '{}';
  o_work := 0;
  o_capped := false;
  if p_room <= 0 then
    return;
  end if;
  if v_max = 0 then
    o_capped := true;
    return;
  end if;
  select p.after_rank, p.after_run_at, p.after_id into v_pos_rank, v_pos_run, v_pos_id
  from ripresa.flow_rates_release as p where p.held_by = p_key;
  -- The head, from the first.
  v_hmax := least(v_head, v_max / 2);
  if v_hmax > 0 then
    for t in
      select h.id, h.claim_rank, h.run_at from ripresa.tasks as h
      where h.state = 'held' and h.held_by = p_key
      order by h.claim_rank, h.run_at, h.id
      limit v_hmax + 1
    loop
      if v_read >= v_hmax or cardinality(o_items) >= p_room then
        v_more := true;
        exit;
      end if;
      o_work := o_work + 1;
      v_read := v_read + 1;
      v_from_rank := t.claim_rank;
      v_from_run := t.run_at;
      v_from_id := t.id;
      continue when not p_clear and exists (select 1 from ripresa.tick_deferrals as d
                                            where d.job = 40 and d.task_id = t.id);
      select h.run_at, h.id, null::text into v_item from ripresa.tasks as h
      where h.id = t.id and h.state = 'held' and h.held_by = p_key
      for no key update skip locked;
      if found then
        o_items := o_items || v_item;
      end if;
    end loop;
    if not v_more then
      -- The head reached the last task: no frontier to keep.
      if v_pos_id is not null then
        delete from ripresa.flow_rates_release as p where p.held_by = p_key;
        o_work := o_work + 1;
      end if;
      return;
    end if;
    if cardinality(o_items) >= p_room then
      -- Room filled within the head: the frontier stays where it is.
      return;
    end if;
    v_more := false;
  else
    v_more := true;
  end if;
  -- The frontier: on from the saved position when it is past the head's last.
  if v_pos_id is not null and (v_pos_rank, v_pos_run, v_pos_id) > (v_from_rank, v_from_run, v_from_id) then
    v_from_rank := v_pos_rank;
    v_from_run := v_pos_run;
    v_from_id := v_pos_id;
  end if;
  for t in
    select h.id, h.claim_rank, h.run_at from ripresa.tasks as h
    where h.state = 'held' and h.held_by = p_key
      and (h.claim_rank, h.run_at, h.id) > (v_from_rank, v_from_run, v_from_id)
    order by h.claim_rank, h.run_at, h.id
    limit v_max - v_read + 1
  loop
    if v_read >= v_max or cardinality(o_items) >= p_room then
      -- The look-ahead: a task after the last examined.
      v_more := true;
      o_capped := v_read >= v_max and cardinality(o_items) < p_room;
      exit;
    end if;
    o_work := o_work + 1;
    v_read := v_read + 1;
    v_from_rank := t.claim_rank;
    v_from_run := t.run_at;
    v_from_id := t.id;
    v_last_id := t.id;
    v_moved := true;
    continue when not p_clear and exists (select 1 from ripresa.tick_deferrals as d
                                          where d.job = 40 and d.task_id = t.id);
    select h.run_at, h.id, null::text into v_item from ripresa.tasks as h
    where h.id = t.id and h.state = 'held' and h.held_by = p_key
    for no key update skip locked;
    if found then
      o_items := o_items || v_item;
    end if;
  end loop;
  if v_more then
    -- Cut by the room or the window: the next visit goes on after the last task examined.
    if v_moved and v_last_id is distinct from v_pos_id then
      insert into ripresa.flow_rates_release as p (held_by, after_rank, after_run_at, after_id)
      values (p_key, v_from_rank, v_from_run, v_from_id)
      on conflict (held_by) do update
      set after_rank = excluded.after_rank, after_run_at = excluded.after_run_at, after_id = excluded.after_id;
      o_work := o_work + 1;
    end if;
  elsif v_pos_id is not null then
    -- The frontier reached the last task: the next round starts behind the head.
    delete from ripresa.flow_rates_release as p where p.held_by = p_key;
    o_work := o_work + 1;
  end if;
end $$;

-- Where the sweep of the release positions stopped (flow_rates_release_sweep): the last held_by it
-- examined, NULL to start from the first.
alter table ripresa.flow_sweep add column rates_release_after bigint;

-- The flow job's sweep of the release positions (round 7): a position outlives its walks when the
-- tasks of its id all leave held another way after a cut (a cancellation, a deadline, an admission
-- by id), and the visit, which walks the held_by values of held tasks, never meets that id again.
-- Each call examines at most 100 positions, round robin from the last one the previous call examined
-- (flow_sweep.rates_release_after), wrapping once to the first and up to where it started: each
-- read without a lock (one index probe of the primary key), then locked by its key FOR UPDATE SKIP
-- LOCKED, 1, whether or not another transaction holds it (then passed over until the next round);
-- locked, one probe of tasks_held for a held task of its id, 1: with one, the position is a walk's
-- progress and stays; with none, it is deleted, 1. The cursor's write, once a call when it moved, 1,
-- is held back, and no position is examined without room for its probe, its test, its delete and
-- the cursor (4). So positions other transactions hold, or whose ids still hold tasks, cost a call
-- one or two charged probes each, at most 100, and never keep the ones after them. A position the
-- sweep deletes while its id's late hold is still committing only sends the id's next walk from
-- the first. o_more: a position this call didn't examine is left, and the call deleted one (a call
-- that deleted none, every position held or live, waits for the job's next call rather than
-- making tick due again now).
create function ripresa.flow_rates_release_sweep(p_work int,
  out o_deleted int, out o_work int, out o_more boolean)
language plpgsql
as $$
declare
  v_start bigint;
  v_last bigint;
  v_first bigint;
  v_cand bigint;
  v_wrapped boolean := false;
  v_cut boolean := false;
  v_n int := 0;
begin
  o_deleted := 0;
  o_work := 0;
  o_more := false;
  -- The index's head, in its order.
  if (select p.held_by from ripresa.flow_rates_release as p order by p.held_by limit 1) is null then
    return;
  end if;
  v_start := (select s.rates_release_after from ripresa.flow_sweep as s where s.one);
  v_last := v_start;
  loop
    -- The next position, read without a lock: one index probe, whoever holds it.
    if v_last is null then
      v_cand := (select p.held_by from ripresa.flow_rates_release as p order by p.held_by limit 1);
    else
      v_cand := (select p.held_by from ripresa.flow_rates_release as p where p.held_by > v_last
                 order by p.held_by limit 1);
    end if;
    if v_cand is null then
      -- The end of the table: once round to the first, up to where this call started.
      exit when v_wrapped or v_start is null;
      v_wrapped := true;
      v_cand := (select p.held_by from ripresa.flow_rates_release as p order by p.held_by limit 1);
      exit when v_cand is null;
    end if;
    exit when v_wrapped and v_cand > v_start;
    -- A position left that this call won't examine.
    if v_n >= 100 or p_work - o_work < 4 then
      v_cut := true;
      exit;
    end if;
    v_n := v_n + 1;
    v_first := coalesce(v_first, v_cand);
    v_last := v_cand;
    o_work := o_work + 1;
    perform 1 from ripresa.flow_rates_release as p where p.held_by = v_cand for update skip locked;
    continue when not found;
    o_work := o_work + 1;
    continue when exists (select 1 from ripresa.tasks as t where t.state = 'held' and t.held_by = v_cand);
    delete from ripresa.flow_rates_release as p where p.held_by = v_cand;
    o_work := o_work + 1;
    o_deleted := o_deleted + 1;
  end loop;
  if v_first is not null and v_last is distinct from v_start then
    update ripresa.flow_sweep as s set rates_release_after = v_last where s.one;
    o_work := o_work + 1;
  end if;
  o_more := v_cut and o_deleted > 0;
end $$;

-- Retires bucket (p_queue, p_key) of a removed rate (design section 3, "Removing a rate"), within
-- p_work units of the flow job's work allowance (at least 19: the caller's check): 1. all its shards
-- locked FOR NO KEY UPDATE SKIP LOCKED, shard 0 first, and in the same statement the queue's
-- settings as committed then (the job runs at READ COMMITTED): a rate set again keeps the bucket,
-- tat and all ('kept'); a shard another transaction holds leaves the bucket for the next call
-- ('busy'); 2. its held tasks released or moved (flow_rate_release_work, with the allowance less
-- the deletion's and its release position's); 3. with none left, its rows deleted, still locked,
-- and its release position with them ('deleted'; else 'releasing'). Nothing is ever held by a
-- missing bucket on the job's account; a late hold (enqueue reading old settings) is released by the
-- visit. o_work: the shards locked, the release's work, the rows deleted and the position deleted
-- (1, when a walk cut at the last task left one); o_capped: the release's (the allowance cut it with
-- tasks left).
create function ripresa.flow_rate_retire(p_queue text, p_key text, p_at timestamptz, p_work int,
  out o_state text, out o_released int, out o_work int, out o_capped boolean)
language plpgsql
as $$
declare
  v_locked int;
  v_all int;
  v_id bigint;
  v_named boolean;
  v_res record;
begin
  o_released := 0;
  o_work := 0;
  o_capped := false;
  with l as (
    select r.id, r.shard from ripresa.flow_rates as r where r.queue = p_queue and r.key = p_key
    order by r.shard for no key update skip locked)
  select (select count(*) from l), (select min(l.id) from l),
         (select count(*) from ripresa.flow_rates as r where r.queue = p_queue and r.key = p_key),
         (select ripresa.flow_rate_named(q, p_key) from ripresa.queues as q where q.name = p_queue)
  into v_locked, v_id, v_all, v_named;
  o_work := v_locked;
  if v_all = 0 then
    o_state := 'gone';
  elsif coalesce(v_named, false) then
    o_state := 'kept';
  elsif v_locked < v_all then
    o_state := 'busy';
  else
    select * into v_res from ripresa.flow_rate_release_work(v_id, p_at, p_work - o_work - v_all - 1);
    o_released := v_res.o_released;
    o_work := o_work + v_res.o_work;
    o_capped := v_res.o_capped;
    if exists (select 1 from ripresa.tasks as h where h.state = 'held' and h.held_by = v_id) then
      o_state := 'releasing';
    else
      delete from ripresa.flow_rates as r where r.queue = p_queue and r.key = p_key;
      o_work := o_work + v_all;
      delete from ripresa.flow_rates_release as p where p.held_by = v_id;
      if found then
        o_work := o_work + 1;
      end if;
      o_state := 'deleted';
    end if;
  end if;
end $$;
