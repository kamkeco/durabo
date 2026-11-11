-- tick's bucket work (E17; docs/design/upgrades-and-history.md, B "Where the drop runs, and with
-- what privileges", and P2): the seal, which tick runs first, before its jobs (P2, "Where the
-- barriers run"), and the bucket job (lock 73), after retention, which catches the bucket signal
-- up, closes the buckets whose end has passed (P2, step 1) and creates buckets ahead within the
-- partition cap. Keep-moves (step 3), retiring (step 4) and dropping detached tables (step 5's
-- last part) are the rest of B3 and B4's.

-- The seal's selector, the closing buckets in id order, and the longest retention, which the bucket
-- job reads each tick (history_longest_ms), each from an index (rule g).
create index history_buckets_closing on ripresa.history_buckets (id) where state = 'closing';
create index queues_retention on ripresa.queues (retention_ms);

-- Bucket p_bucket's partition of p_twin, added without stalling the twin's readers (B, "Where the
-- drop runs"): CREATE TABLE (LIKE ...) and ATTACH PARTITION, which take SHARE UPDATE EXCLUSIVE on
-- the parent, never the ACCESS EXCLUSIVE of CREATE TABLE ... PARTITION OF (the install's path,
-- history_create_partition). ATTACH builds the parent's indexes on it. Composed from the bucket's
-- id and the bounds the engine computed only.
create function ripresa.history_attach_partition(p_twin regclass, p_bucket bigint, p_lo timestamptz, p_hi timestamptz)
returns void
language plpgsql
as $$
declare
  v_name text := (select c.relname from pg_catalog.pg_class as c where c.oid = p_twin) || '_' || p_bucket;
  v_lo text := p_lo::text;
  v_hi text := p_hi::text;
  v_twin text := ripresa.history_name(p_twin);
begin
  execute format('create table ripresa.%I (like %s including defaults including constraints)', v_name, v_twin);
  execute format('alter table %s attach partition ripresa.%I for values from (%L) to (%L)', v_twin, v_name, v_lo, v_hi);
end $$;

-- The buckets that count against the partition cap: every attached one, emptied ones included (B,
-- "The cap on that path"). history_buckets holds a row a bucket, at most the cap's attached.
create function ripresa.history_attached() returns int
language sql stable
as $$ select count(*)::int from ripresa.history_buckets as b where b.id > 0 and b.state <> 'detached' $$;

-- Buckets ahead (B, "Recommendation"; "Where the drop runs"): as history_ensure_buckets places them
-- (from the last one's end, or p_now's boundary after a jump of the clock past every bucket, to the
-- longest retention plus two buckets ahead), each attached rather than created as a partition, and
-- only while the attached buckets stay within the cap. o_capped: the cap stopped it, so a final
-- transition past the last bucket goes to the overflow table (P1, step 3) until a maintainer
-- detaches emptied buckets (B4).
create function ripresa.history_buckets_ahead(p_now timestamptz, out o_made int, out o_capped boolean)
language plpgsql
as $$
declare
  v_width interval := ripresa.history_width();
  v_secs double precision := extract(epoch from v_width);
  v_until timestamptz;
  v_start timestamptz;
  v_attached int := ripresa.history_attached();
  v_cap int := ripresa.history_cap();
  v_id bigint;
  v_twin regclass;
begin
  o_made := 0;
  o_capped := false;
  v_until := least(p_now + make_interval(secs => ripresa.history_longest_ms() / 1000.0) + 2 * v_width,
                   timestamptz '9999-12-31 00:00:00+00');
  v_start := greatest(
    (select max(b.hi) from ripresa.history_buckets as b where b.id > 0),
    timestamptz '1970-01-01 00:00:00+00' + make_interval(secs => floor(extract(epoch from p_now) / v_secs) * v_secs));
  while v_start < v_until loop
    if v_attached >= v_cap then
      o_capped := true;
      exit;
    end if;
    v_id := nextval('ripresa.history_bucket_ids');
    insert into ripresa.history_buckets (id, lo, hi, state, created_at)
    values (v_id, v_start, v_start + v_width, 'open', clock_timestamp());
    for v_twin in select 'ripresa.finished'::regclass union all select m.twin from ripresa.history_members() as m loop
      perform ripresa.history_attach_partition(v_twin, v_id, v_start, v_start + v_width);
    end loop;
    v_start := v_start + v_width;
    o_made := o_made + 1;
    v_attached := v_attached + 1;
  end loop;
end $$;

-- Closing (P2, step 1): every open bucket whose end has passed, oldest first, in tick's
-- transaction: the bucket's row and the ack row, each without waiting (rule c; a Resume moving a
-- task out of the bucket holds its row until it commits, and the next tick closes it then), the
-- bucket marked closing with this transaction's xid as its close_mark, and nextval of the bucket
-- signal written into the ack row, so a final transition at REPEATABLE READ or SERIALIZABLE whose
-- snapshot predates this commit raises 40001 (history_check_signal). From the commit on, a final
-- transition's lookup (history_buckets_open) passes over the bucket. Returns how many it closed.
create function ripresa.history_close_due(p_now timestamptz) returns int
language plpgsql
as $$
declare
  v_id bigint;
  v_state text;
  v_closed int := 0;
begin
  for v_id in select b.id from ripresa.history_buckets as b where b.state = 'open' and b.hi <= p_now order by b.hi loop
    -- By its key alone, the state checked on the version the lock returns (rule g: a state filter
    -- beside the key would be answered from history_buckets_open's predicate).
    v_state := (select b.state from ripresa.history_buckets as b where b.id = v_id for update skip locked);
    continue when v_state is distinct from 'open';
    exit when (select a.one from ripresa.bucket_ack as a for update skip locked) is null;
    update ripresa.history_buckets as b set state = 'closing', close_mark = pg_current_xact_id() where b.id = v_id;
    update ripresa.bucket_ack as a set signal = nextval('ripresa.bucket_signal');
    v_closed := v_closed + 1;
  end loop;
  return v_closed;
end $$;

-- The bucket signal's catch-up (P2, step 2), as catch_up_drain_signal's (855_drains.sql): a closing
-- that rolled back, or a crash, leaves the sequence past the ack, and every final transition at
-- REPEATABLE READ or SERIALIZABLE raises 40001 until the ack catches up. Taken with SKIP LOCKED: a
-- closing holding the row is in flight. Two reads when they agree. Returns whether it wrote.
create function ripresa.catch_up_bucket_signal() returns boolean
language plpgsql
as $$
declare
  v_last bigint := pg_sequence_last_value('ripresa.bucket_signal');
begin
  if v_last is null or v_last = (select a.signal from ripresa.bucket_ack as a) then
    return false;
  end if;
  perform 1 from ripresa.bucket_ack as a for update skip locked;
  if not found then
    return false;
  end if;
  update ripresa.bucket_ack as a set signal = coalesce(pg_sequence_last_value('ripresa.bucket_signal'), a.signal);
  return true;
end $$;

-- Sealing (P2, step 2; "Every result belongs to its bucket's generation"; "Where the barriers run"),
-- which tick runs before its jobs, only when its transaction runs at READ COMMITTED and holds no xid
-- (an autocommit tick): xact_barrier takes its horizon in such a transaction. Each closing bucket
-- is read once, without a lock, by a seek on history_buckets_closing. A bucket whose earlier
-- barrier recorded a horizon resumes at the xid step against its own mark and horizon. The rest
-- share one barrier against the newest of their marks, which covers every older one: a backend
-- whose xmin is at or before an older mark is at or before the newest, and the horizon, taken
-- after, is above every xid either step could miss. Each result is written by compare-and-set on
-- the bucket's id and its own mark (history_seal_write), the row taken without waiting (rule c):
-- sealed when the barrier passed, else the horizon it took recorded, so the next tick resumes at
-- the xid step. Returns {"sealed", "waiting", "waiting_for"}, or the reason it didn't run.
create function ripresa.history_seal_write(p_id bigint, p_mark xid8, p_horizon xid8, p_passed boolean)
returns boolean
language plpgsql
as $$
begin
  if (select b.id from ripresa.history_buckets as b where b.id = p_id for update skip locked) is null then
    return false;
  end if;
  if p_passed then
    update ripresa.history_buckets as b set state = 'sealed', seal_horizon = coalesce(b.seal_horizon, p_horizon)
    where b.id = p_id and b.close_mark = p_mark and b.state = 'closing';
    return found;
  end if;
  if p_horizon is not null then
    update ripresa.history_buckets as b set seal_horizon = p_horizon
    where b.id = p_id and b.close_mark = p_mark and b.seal_horizon is null;
  end if;
  return false;
end $$;

create function ripresa.tick_seal(p_now timestamptz) returns jsonb
language plpgsql
as $$
declare
  v_b record;
  v_r record;
  v_id bigint := 0;
  v_mark xid8;
  v_sealed int := 0;
  v_waiting int := 0;
  v_for jsonb;
begin
  if current_setting('transaction_isolation') <> 'read committed' or pg_current_xact_id_if_assigned() is not null then
    return jsonb_build_object('sealed', 0,
      'reason', 'the seal runs in a READ COMMITTED tick whose transaction holds no xid (an autocommit tick)');
  end if;
  -- The buckets that resume at the xid step, each against its own mark and horizon; the newest
  -- mark of the others.
  loop
    select b.id, b.close_mark, b.seal_horizon into v_b from ripresa.history_buckets as b
    where b.state = 'closing' and b.id > v_id order by b.id limit 1;
    exit when not found;
    v_id := v_b.id;
    if v_b.seal_horizon is null then
      v_mark := greatest(v_mark, v_b.close_mark);
      continue;
    end if;
    select x.horizon, x.passed, x.waiting_for into v_r from ripresa.xact_barrier(v_b.close_mark, v_b.seal_horizon, true) as x;
    if ripresa.history_seal_write(v_b.id, v_b.close_mark, v_b.seal_horizon, v_r.passed) then
      v_sealed := v_sealed + 1;
    else
      v_waiting := v_waiting + 1;
      v_for := coalesce(v_for, v_r.waiting_for);
    end if;
  end loop;
  if v_mark is not null then
    select x.horizon, x.passed, x.waiting_for into v_r from ripresa.xact_barrier(v_mark, null, true) as x;
    v_id := 0;
    loop
      select b.id, b.close_mark, b.seal_horizon into v_b from ripresa.history_buckets as b
      where b.state = 'closing' and b.id > v_id order by b.id limit 1;
      exit when not found;
      v_id := v_b.id;
      continue when v_b.seal_horizon is not null or v_b.close_mark > v_mark;
      if ripresa.history_seal_write(v_b.id, v_b.close_mark, v_r.horizon, v_r.passed) then
        v_sealed := v_sealed + 1;
      else
        v_waiting := v_waiting + 1;
        v_for := coalesce(v_for, v_r.waiting_for);
      end if;
    end loop;
  end if;
  -- No due time of its own: a seal waits for transactions, not for the clock, and the next tick,
  -- whenever it comes, tries again; a due time here would make tick poll a long transaction.
  return jsonb_build_object('sealed', v_sealed, 'waiting', v_waiting, 'waiting_for', v_for);
end $$;

-- When the bucket job's next item falls due: the end of the oldest open bucket (its closing), or,
-- while the cap allows another bucket, when the last one comes within the horizon.
create function ripresa.history_buckets_next_due(p_now timestamptz) returns timestamptz
language sql stable
as $$
  select least(
    (select b.hi from ripresa.history_buckets as b where b.state = 'open' order by b.hi limit 1),
    case when ripresa.history_attached() < ripresa.history_cap() then
      (select max(b.hi) from ripresa.history_buckets as b where b.id > 0)
        - make_interval(secs => ripresa.history_longest_ms() / 1000.0) - 2 * ripresa.history_width() end)
$$;

-- The bucket job (lock 73): READ COMMITTED only, skipped and reported otherwise (B, "Where the drop
-- runs"). It opens no exception scope, so it isn't in tick_jobs() (rule a).
create function ripresa.tick_buckets(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
set plan_cache_mode = force_generic_plan
as $$
declare
  v_run ripresa.tick_run;
  v_caught boolean;
  v_closed int;
  v_ahead record;
begin
  if current_setting('transaction_isolation') <> 'read committed' then
    return ripresa.tick_skipped(ripresa.history_buckets_next_due(p_now))
      || jsonb_build_object('reason', 'the bucket job runs at READ COMMITTED only');
  end if;
  if not ripresa.tick_lock(73) then
    return ripresa.tick_skipped(ripresa.history_buckets_next_due(p_now));
  end if;
  v_run := ripresa.tick_start(73, 'buckets', p_subxacts, false, p_now, '{}');
  v_caught := ripresa.catch_up_bucket_signal();
  select x.o_made, x.o_capped into v_ahead from ripresa.history_buckets_ahead(p_now) as x;
  v_closed := ripresa.history_close_due(p_now);
  v_run.batches := 1;
  return ripresa.tick_report(v_run, ripresa.history_buckets_next_due(p_now), jsonb_build_object(
    'created', v_ahead.o_made, 'closed', v_closed, 'cap_reached', v_ahead.o_capped, 'signal_caught_up', v_caught));
end $$;
