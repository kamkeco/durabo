-- Draining a version (E11; contract section "Changing workflow code (E11)", "Versions and
-- drains"; design docs/design/versioning.md, section 2.6).

-- The allocation barrier (design section 2.6, "The barrier function"), one engine function that
-- drain_status and E17's sealing both call. The caller's contract: p_mark is an xid assigned no
-- earlier than the change's own (the change's transaction's pg_current_xact_id(), or a later one),
-- the change is committed (the caller read it as committed first), and the caller records the
-- horizon in its own row in the same transaction, deciding with a later statement. It writes
-- nothing, and runs at READ COMMITTED (25000 otherwise). Its steps, each read leaving out the
-- caller's own backend and every backend of another database:
--
-- 2. Snapshots (with p_horizon null): no backend has a backend_xmin at or before p_mark.
--    pg_stat_activity reads the backends one at a time, so this covers every snapshot a backend
--    took itself before the change committed: the READ COMMITTED call holding it, or the REPEATABLE
--    READ or SERIALIZABLE transaction, has ended or prepared. Not a snapshot imported (SET
--    TRANSACTION SNAPSHOT) into a backend the read had passed: each caller closes that path for its
--    own writers (the drain signal, below, for enqueues). Waiting: passed false, horizon null, and
--    the oldest such backend in waiting_for. With p_xids false it passes here (E17's detach wait).
-- 3. Horizon: then a new xid, pg_current_xact_id(), in a transaction that held none when step 2
--    passed (25000 if it holds one): xids are handed out in order, so it is above every xid
--    assigned before it. Not pg_snapshot_xmax(pg_current_snapshot()), which is latestCompletedXid
--    + 1 and can equal a running xid; not an xid the transaction held before step 2.
-- 4. Xids (with p_horizon given, this step alone): no backend has a backend_xid older than the
--    horizon, read first, and then no prepared transaction has one, read second: PREPARE adds the
--    prepared transaction before it clears its backend's xid, so one the first read misses for
--    having prepared is in the second. Waiting: passed false, with the horizon to resume from.
--
-- 32-bit xids are compared through age(), which measures every one from the same point in a
-- transaction (GetStableLatestTransactionId): every running xid and snapshot xmin is within 2^31 of
-- it. pg_stat_clear_snapshot() comes before each read of the backends (pg_stat_activity's own
-- function), which a transaction otherwise reads once. Autovacuum workers are left out where
-- backend_type is visible (the owner granted pg_read_all_stats, or is a superuser) and waited for
-- otherwise, conservatively: a vacuum never creates a task.
--
-- Both reads filter by this database's oid (ripresa.database_oid()), from pg_stat_get_activity and
-- pg_prepared_xact, the functions under the views pg_stat_activity and pg_prepared_xacts, never by
-- the views' datname and database: those join pg_database, which a planner may read whole (a full
-- index scan of it on PostgreSQL 18, inside tick's metrics job).

-- This database's oid, from the caller's own entry in the backends' status (one entry, its own
-- pid), so no read of the catalog pg_database. Every backend's entry names its database from its
-- start; the oid shown to every role.
create function ripresa.database_oid() returns oid
language sql stable
as $$
  select s.datid from pg_stat_get_activity(pg_backend_pid()) as s
$$;

create function ripresa.xact_barrier(p_mark xid8, p_horizon xid8 default null, p_xids boolean default true)
returns table (horizon xid8, passed boolean, waiting_for jsonb)
language plpgsql
as $$
declare
  v_db oid := ripresa.database_oid();
  v_horizon xid8 := p_horizon;
  v_pid int;
  v_xmin xid;
  v_xid xid;
  v_gid text;
begin
  if current_setting('transaction_isolation') in ('repeatable read', 'serializable') then
    raise exception 'xact_barrier must run at READ COMMITTED, not %', current_setting('transaction_isolation')
      using errcode = 'invalid_transaction_state',
        detail = 'The barrier reads what other sessions are running now, and its caller counts what is committed after it.';
  end if;
  if p_mark is null then
    perform ripresa.invalid('mark', 'must not be null');
  end if;
  if p_xids is null then
    perform ripresa.invalid('xids', 'must not be null');
  end if;

  if v_horizon is null then
    -- Step 2: snapshots.
    perform pg_stat_clear_snapshot();
    select a.pid, a.backend_xmin, a.backend_xid into v_pid, v_xmin, v_xid
    from pg_stat_get_activity(null::integer) as a
    where a.datid = v_db and a.pid <> pg_backend_pid()
      and a.backend_xmin is not null and age(a.backend_xmin) >= age(xid(p_mark))
      and a.backend_type is distinct from 'autovacuum worker'
    order by age(a.backend_xmin) desc, a.pid
    limit 1;
    if found then
      horizon := null;
      passed := false;
      waiting_for := jsonb_build_object('pid', v_pid, 'xmin', v_xmin::text, 'xid', v_xid::text);
      return next;
      return;
    end if;
    if not p_xids then
      horizon := null;
      passed := true;
      waiting_for := null;
      return next;
      return;
    end if;
    -- Step 3: the horizon, a new xid.
    if pg_current_xact_id_if_assigned() is not null then
      raise exception 'xact_barrier takes a new xid as its horizon, and this transaction already holds one'
        using errcode = 'invalid_transaction_state',
          hint = 'Call it in a transaction that has written and locked nothing, at READ COMMITTED.';
    end if;
    v_horizon := pg_current_xact_id();
  end if;

  -- Step 4: xids older than the horizon, the backends' first, then the prepared transactions'.
  perform pg_stat_clear_snapshot();
  select a.pid, a.backend_xmin, a.backend_xid into v_pid, v_xmin, v_xid
  from pg_stat_get_activity(null::integer) as a
  where a.datid = v_db and a.pid <> pg_backend_pid()
    and a.backend_xid is not null and age(a.backend_xid) > age(xid(v_horizon))
    and a.backend_type is distinct from 'autovacuum worker'
  order by age(a.backend_xid) desc, a.pid
  limit 1;
  if found then
    horizon := v_horizon;
    passed := false;
    waiting_for := jsonb_build_object('pid', v_pid, 'xmin', v_xmin::text, 'xid', v_xid::text);
    return next;
    return;
  end if;
  select p.gid, p.transaction into v_gid, v_xid
  from pg_prepared_xact() as p
  where p.dbid = v_db and age(p.transaction) > age(xid(v_horizon))
  order by age(p.transaction) desc, p.gid
  limit 1;
  horizon := v_horizon;
  passed := not found;
  waiting_for := case when found then jsonb_build_object('prepared', v_gid, 'xid', v_xid::text) end;
  return next;
end $$;

-- A drained (queue, task, version), one row per key: every way of creating a task of it refuses
-- with RP004 (ripresa.drain_check). mark is the drain's own xid, which names its generation: an
-- xid is never reused, so no other committed drain has it. drain_status records the barrier's
-- horizon and when it passed (settled_at), each by a compare-and-set on the mark.
create table ripresa.version_drains (
  queue text not null,
  task text not null,
  version int not null check (version between 1 and 2147483647),
  drained_at timestamptz not null,
  actor text not null,
  on_behalf_of text,
  reason text,
  mark xid8 not null,
  horizon xid8,
  settled_at timestamptz,
  primary key (queue, task, version)
);

-- How many of the queue's versions are drained. The enqueue reads the queue row already, so a
-- queue without drains costs its enqueues nothing more, and a drained key one index probe.
alter table ripresa.queues add column drains int not null default 0 check (drains >= 0);

-- A routing key's live tasks in the states that tasks_ready and the running set don't hold, each
-- state's range in id order (UUIDv7: only roughly enqueue order, its bits after the millisecond
-- random and the clock able to step back, so a head is the lowest id, roughly the earliest
-- enqueued): drain_status's exact check probes each range's head, and the
-- version inventory (versioning.md section 2.5, 860_inventory.sql) counts them. An entry is added by
-- a transition into these states: a delayed enqueue, a sleep, a retry with a backoff, a wait, a
-- quarantine, and a hold, flow control's included (an immediate enqueue held, or a ready task a claim
-- parks, when its queue or key has no free slot), and by a non-HOT update of a task that stays in one
-- of them (as for every index on tasks). Completions, renewals, and claims and immediate enqueues that
-- flow control doesn't hold add no entry for the row they complete, renew or claim; finalizing a
-- child (a completion, or a claim rejecting a deadline-expired child) also writes its parent, which
-- adds one when it quarantines a waiting parent or updates a held, waiting or quarantined parent
-- non-HOT (E11 engine round 1b review, S2). The bench gate measures representative scheduled and
-- held inserts and updates (enqueue_delayed_buffers, sleep_buffers, enqueue_held_buffers,
-- claim_park_buffers); retries, waits and quarantines pay the same one entry, unmeasured.
create index tasks_versions on ripresa.tasks (queue, task, handler_version, state, id)
  where state in ('scheduled', 'held', 'waiting', 'quarantined');

-- The drain signal (design section 2.6, "REPEATABLE READ and SERIALIZABLE enqueues read the drain
-- signal"; round 3's B5), the Snapshots rule's fourth mechanism (contract section 3): a signal
-- outside MVCC, read after the transaction's xid is assigned. drain_signal is a sequence each drain
-- advances before it commits, under drain_ack's row lock, so one drain at a time is between its
-- nextval and its commit; drain_ack's one row holds the value the last committed drain (or tick's
-- catch-up) wrote. Both are the owner's only. It fails closed: the install takes the sequence's
-- first value, so the two start equal at 1, and a null on either side differs from the other.
-- drain_ack has no index, so a check takes two relation locks (the sequence's and the table's),
-- not a third on an index the planner would open; the install writes its one row, and every other
-- statement updates it.
create sequence ripresa.drain_signal cache 1;
create table ripresa.drain_ack (v bigint not null);
insert into ripresa.drain_ack (v) values (nextval('ripresa.drain_signal'));

-- The drain check of every way of creating a task: enqueue, enqueue_many, spawn and schedule
-- occurrences through enqueue_checked, after an idempotency key's reservation (a repeated key still
-- returns its task), and continue_as_new, after its cancellation check, into the version given or
-- kept. RP004 when the key is drained, with nothing written. p_drains is the queue's counter as the
-- caller read it (null: read here); version_drains is probed only when it is above 0. A drain
-- applies to the calls whose snapshot sees it: drain_status's barrier waits for the READ COMMITTED
-- calls that missed it. At REPEATABLE READ and SERIALIZABLE, whose snapshot may be imported from
-- another transaction (which the barrier can't see), it first reads the drain signal, on every
-- queue: it assigns the transaction's xid, then compares the sequence's last value with drain_ack as
-- the snapshot reads it, and raises 40001 when they differ, which they do whenever a drain committed
-- after the snapshot (design section 2.6, "Why it is enough"). It runs as the owner (every caller
-- is SECURITY DEFINER), so 18's null for a caller without the sequence's privileges never reaches
-- it, and a null would differ anyway. A READ COMMITTED check reads neither.
create function ripresa.drain_check(p_queue text, p_task text, p_version int, p_drains int default null)
returns void
language plpgsql
as $$
begin
  if current_setting('transaction_isolation') in ('repeatable read', 'serializable') then
    -- The xid first: a check that read the signal before it could miss a drain whose barrier's
    -- horizon then precedes this transaction's xid (VersionDrain's SignalBeforeXid).
    perform pg_current_xact_id();
    if pg_sequence_last_value('ripresa.drain_signal') is distinct from (select a.v from ripresa.drain_ack as a) then
      raise exception 'a version drain committed after this transaction''s snapshot'
        using errcode = 'serialization_failure',
          detail = 'The drain signal is ahead of drain_ack as this snapshot reads it: a drain committed after it, or one rolled back that tick hasn''t caught up yet.',
          hint = 'Retry the transaction: a new snapshot sees the drain (RP004) or none.';
    end if;
  end if;
  if coalesce(p_drains, (select q.drains from ripresa.queues as q where q.name = p_queue), 0) > 0 then
    if exists (select 1 from ripresa.version_drains as d
               where d.queue = p_queue and d.task = p_task and d.version = p_version) then
      raise exception using errcode = 'RP004',
        message = format('version drained: queue %s task %s version %s takes no new tasks', p_queue, p_task, p_version),
        hint = 'Create the task at a version that replaced this one, or undrain it (undrain_version).';
    end if;
  end if;
end $$;

-- Drains a version: every way of creating a task of (p_queue, p_task, p_version) then raises
-- RP004, for the calls whose snapshot sees the drain; drain_status says when the others have ended
-- and no live task is left. The drain's mark is its own transaction's xid. Creates the queue if it
-- doesn't exist, so the counter is on its row. It locks drain_ack's row first and advances the drain
-- signal before it commits: a REPEATABLE READ or SERIALIZABLE check whose snapshot misses the drain
-- then raises 40001. Options: on_behalf_of (1-255 bytes), reason (1-1,000 bytes). Audited. Status:
-- draining (recorded now) or already_draining.
create function ripresa_v1.drain_version(p_queue text, p_task text, p_version int, p_options jsonb default '{}')
returns text
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_opts record;
begin
  perform ripresa.check_name('queue', p_queue);
  perform ripresa.check_name('task', p_task);
  perform ripresa.check_int('version', p_version, 1, 2147483647);
  v_opts := ripresa.admin_options(p_options);
  perform 1 from ripresa.drain_ack as a for update;
  perform ripresa.ensure_queue(p_queue);
  insert into ripresa.version_drains (queue, task, version, drained_at, actor, on_behalf_of, reason, mark)
  values (p_queue, p_task, p_version, ripresa.now(), session_user,
          coalesce(v_opts.o_on_behalf_of, nullif(current_setting('ripresa.on_behalf_of', true), '')),
          v_opts.o_reason, pg_current_xact_id())
  on conflict (queue, task, version) do nothing;
  if not found then
    return 'already_draining';
  end if;
  update ripresa.queues as q set drains = q.drains + 1 where q.name = p_queue;
  update ripresa.drain_ack as a set v = nextval('ripresa.drain_signal');
  perform ripresa.audit('drain_version', null, v_opts.o_on_behalf_of, jsonb_build_object(
    'queue', p_queue, 'task', p_task, 'version', p_version, 'reason', v_opts.o_reason));
  return 'draining';
end $$;

-- Undoes a drain: the key takes new tasks again, from the calls whose snapshot sees the undrain (one
-- that still sees the drain is refused, the safe direction). Its row goes, horizon and all, so a
-- later drain's barrier starts from nothing. Options and audit as drain_version's. Status:
-- undrained or not_draining.
create function ripresa_v1.undrain_version(p_queue text, p_task text, p_version int, p_options jsonb default '{}')
returns text
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_opts record;
begin
  perform ripresa.check_name('queue', p_queue);
  perform ripresa.check_name('task', p_task);
  perform ripresa.check_int('version', p_version, 1, 2147483647);
  v_opts := ripresa.admin_options(p_options);
  delete from ripresa.version_drains as d where d.queue = p_queue and d.task = p_task and d.version = p_version;
  if not found then
    return 'not_draining';
  end if;
  update ripresa.queues as q set drains = q.drains - 1 where q.name = p_queue;
  perform ripresa.audit('undrain_version', null, v_opts.o_on_behalf_of, jsonb_build_object(
    'queue', p_queue, 'task', p_task, 'version', p_version, 'reason', v_opts.o_reason));
  return 'undrained';
end $$;

-- tick's catch-up of the drain signal, on each run (design section 2.6, "Catching up"). A drain that
-- rolled back has advanced the sequence anyway, and so has a crash, after which a sequence resumes
-- past the values it logged ahead: until drain_ack catches up, every check at REPEATABLE READ and
-- SERIALIZABLE raises 40001. When the two differ, it takes drain_ack's row with SKIP LOCKED (a
-- drain holding it is in flight, and the next tick looks again) and writes the sequence's last
-- value, read under the lock, where no drain is between its nextval and its commit, so the value
-- covers finished drains only. Two reads and no lock when they agree; never waits. Returns whether
-- it wrote.
create function ripresa.catch_up_drain_signal() returns boolean
language plpgsql
as $$
declare
  v_last bigint := pg_sequence_last_value('ripresa.drain_signal');
begin
  if v_last is null or v_last = (select a.v from ripresa.drain_ack as a) then
    return false;
  end if;
  perform 1 from ripresa.drain_ack as a for update skip locked;
  if not found then
    return false;
  end if;
  update ripresa.drain_ack as a set v = coalesce(pg_sequence_last_value('ripresa.drain_signal'), a.v);
  return true;
end $$;

-- drain_status's steps, each a function of its own so a test can run them in any order (round 3's
-- B4; design section 2.6, "Each result belongs to the generation that computed it"). A call works
-- for one generation, the mark of the row it read once at its start; every write is a
-- compare-and-set on that mark, and every report is decided by a statement that reads the row by it.

-- The drain's row, read once at the start of a call and without a lock: a row lock would assign the
-- call's xid before the barrier's step 2. All NULL when the key isn't drained.
create function ripresa.drain_read(p_queue text, p_task text, p_version int) returns ripresa.version_drains
language sql stable
as $$
  select d.* from ripresa.version_drains as d
  where d.queue = p_queue and d.task = p_task and d.version = p_version
$$;

-- The generation a call worked for is gone: the drain was undone or redone during the call.
create function ripresa.drain_changed(p_queue text, p_task text, p_version int, p_mark xid8, p_now xid8)
returns void
language plpgsql
as $$
begin
  raise exception 'the drain of queue % task % version % changed during drain_status: call it again', p_queue, p_task, p_version
    using errcode = 'serialization_failure',
      detail = format('The call worked for generation %s; the key now has %s.', p_mark,
        coalesce('generation ' || p_now::text, 'no drain'));
end $$;

-- The key's row as committed now, read by a statement of its own, which must still be generation
-- p_mark's; else 40001, which rolls back whatever the call wrote, its horizon included.
create function ripresa.drain_fence(p_queue text, p_task text, p_version int, p_mark xid8)
returns ripresa.version_drains
language plpgsql
as $$
declare
  v_row ripresa.version_drains;
begin
  select * into v_row from ripresa.version_drains as d
  where d.queue = p_queue and d.task = p_task and d.version = p_version;
  if v_row.mark is distinct from p_mark then
    perform ripresa.drain_changed(p_queue, p_task, p_version, p_mark, v_row.mark);
  end if;
  return v_row;
end $$;

-- Records the barrier's horizon for generation p_mark while the barrier waits. When the
-- compare-and-set finds nothing, another call for p_mark wrote first (its horizon stands: either is
-- valid for the generation), or the generation is gone (40001).
create function ripresa.drain_record_horizon(p_queue text, p_task text, p_version int, p_mark xid8, p_horizon xid8)
returns void
language plpgsql
as $$
begin
  update ripresa.version_drains as d set horizon = p_horizon
  where d.queue = p_queue and d.task = p_task and d.version = p_version and d.mark = p_mark and d.horizon is null;
  if not found then
    perform ripresa.drain_fence(p_queue, p_task, p_version, p_mark);
  end if;
end $$;

-- Records that the barrier passed for generation p_mark, keeping a horizon recorded before, and
-- returns when it settled. When the compare-and-set finds nothing, another call settled p_mark first
-- (its time stands), or the generation is gone (40001).
create function ripresa.drain_settle(p_queue text, p_task text, p_version int, p_mark xid8, p_horizon xid8)
returns timestamptz
language plpgsql
as $$
declare
  v_at timestamptz;
begin
  update ripresa.version_drains as d set settled_at = ripresa.fence_now(), horizon = coalesce(d.horizon, p_horizon)
  where d.queue = p_queue and d.task = p_task and d.version = p_version and d.mark = p_mark and d.settled_at is null
  returning d.settled_at into v_at;
  if not found then
    v_at := (ripresa.drain_fence(p_queue, p_task, p_version, p_mark)).settled_at;
  end if;
  return v_at;
end $$;

-- The exact check (design section 2.6, step 5): one statement, so one READ COMMITTED snapshot,
-- which the caller takes after the barrier passed. Whether the key has a live task in each state:
-- one probe of tasks_ready, one of each tasks_versions state, and the running set read in full, up
-- to 100,000 entries (10 x cli_scan_rows()), running null when it holds more. fenced: whether the
-- same snapshot holds the drain's row with mark p_mark.
create function ripresa.drain_count(p_queue text, p_task text, p_version int, p_mark xid8) returns jsonb
language sql stable
set enable_seqscan = off
set enable_bitmapscan = off
as $$
  select jsonb_build_object(
    'fenced', exists (select 1 from ripresa.version_drains as d
                      where d.queue = p_queue and d.task = p_task and d.version = p_version and d.mark = p_mark),
    'ready', exists (select 1 from ripresa.tasks as t
                     where t.queue = p_queue and t.task = p_task and t.handler_version = p_version and t.state = 'ready'),
    'scheduled', exists (select 1 from ripresa.tasks as t
                         where t.queue = p_queue and t.task = p_task and t.handler_version = p_version and t.state = 'scheduled'),
    'held', exists (select 1 from ripresa.tasks as t
                    where t.queue = p_queue and t.task = p_task and t.handler_version = p_version and t.state = 'held'),
    'waiting', exists (select 1 from ripresa.tasks as t
                       where t.queue = p_queue and t.task = p_task and t.handler_version = p_version and t.state = 'waiting'),
    'quarantined', exists (select 1 from ripresa.tasks as t
                           where t.queue = p_queue and t.task = p_task and t.handler_version = p_version and t.state = 'quarantined'),
    'running', (select case when bool_or(r.hit) then true when count(*) > 100000 then null else false end
                from (select t.queue = p_queue and t.task = p_task and t.handler_version = p_version as hit
                      from ripresa.tasks as t where t.state = 'running' order by t.id limit 100001) as r))
$$;

-- A drain's report (contract section "Changing workflow code (E11)", "Versions and drains"):
-- {"state", "generation", "live", "waiting_for", "schedules", "drained_at", "settled_at"}, every
-- member about the generation it names (the drain's mark, as text). settling until the barrier
-- (xact_barrier, against the mark) has passed, with what it waits for; then draining while the exact
-- check finds a live task or can't read the running set whole, else empty; not_draining when the key
-- isn't drained. live: for each state, whether the version has a task in it (running null when the
-- running set held more than 100,000 entries); null while settling. schedules: the schedules whose
-- definition names the version, counted to 100. Refuses, before it reads anything, a hot standby
-- (25006), REPEATABLE READ and SERIALIZABLE (25000) and a transaction that holds an xid (25000): the
-- barrier's horizon must be a new xid, and the count must read what is committed when it runs. It
-- writes only the drain's horizon and settled_at, by compare-and-sets on the mark, and raises 40001
-- with nothing kept when the drain was undone or redone during the call: call it again, in a new
-- transaction.
create function ripresa_v1.drain_status(p_queue text, p_task text, p_version int)
returns jsonb
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_row ripresa.version_drains;
  v_barrier record;
  v_settled timestamptz;
  v_live jsonb;
  v_schedules bigint;
begin
  perform ripresa.check_name('queue', p_queue);
  perform ripresa.check_name('task', p_task);
  perform ripresa.check_int('version', p_version, 1, 2147483647);
  if pg_is_in_recovery() then
    raise exception 'drain_status can''t run on a hot standby'
      using errcode = 'read_only_sql_transaction',
        detail = 'A standby assigns no xids, so it can''t take the barrier''s horizon, and it sees its own sessions, not the primary''s.',
        hint = 'Call drain_status on the primary.';
  end if;
  if current_setting('transaction_isolation') in ('repeatable read', 'serializable') then
    raise exception 'drain_status must run at READ COMMITTED, not %', current_setting('transaction_isolation')
      using errcode = 'invalid_transaction_state',
        detail = 'Its count must read what is committed when it runs, after its barrier.',
        hint = 'Call it at READ COMMITTED, one call per transaction.';
  end if;
  if pg_current_xact_id_if_assigned() is not null then
    raise exception 'drain_status must run in a transaction that holds no xid'
      using errcode = 'invalid_transaction_state',
        detail = 'Its barrier''s horizon is a new xid, taken after it has read the other sessions'' snapshots.',
        hint = 'Call it in a transaction of its own (autocommit), one call per transaction.';
  end if;

  v_schedules := (select count(*) from (
    select 1 from ripresa.schedules as s
    where s.queue = p_queue and s.task = p_task and coalesce((s.options ->> 'handler_version')::int, 1) = p_version
    limit 100) as x);
  v_row := ripresa.drain_read(p_queue, p_task, p_version);
  if v_row.mark is null then
    return jsonb_build_object('state', 'not_draining', 'generation', null, 'live', null, 'waiting_for', null,
      'schedules', v_schedules, 'drained_at', null, 'settled_at', null);
  end if;

  v_settled := v_row.settled_at;
  if v_settled is null then
    select * into v_barrier from ripresa.xact_barrier(v_row.mark, v_row.horizon, true);
    if v_barrier.passed then
      v_settled := ripresa.drain_settle(p_queue, p_task, p_version, v_row.mark, v_barrier.horizon);
    else
      if v_barrier.horizon is not null and v_row.horizon is null then
        perform ripresa.drain_record_horizon(p_queue, p_task, p_version, v_row.mark, v_barrier.horizon);
      end if;
      -- settling, decided after the barrier by the row with the mark.
      perform ripresa.drain_fence(p_queue, p_task, p_version, v_row.mark);
      return jsonb_build_object('state', 'settling', 'generation', v_row.mark::text, 'live', null,
        'waiting_for', v_barrier.waiting_for, 'schedules', v_schedules,
        'drained_at', ripresa.iso(v_row.drained_at), 'settled_at', null);
    end if;
  end if;

  -- A later statement, whose snapshot follows the barrier: the exact check, fenced by the mark.
  v_live := ripresa.drain_count(p_queue, p_task, p_version, v_row.mark);
  if not (v_live -> 'fenced')::boolean then
    perform ripresa.drain_changed(p_queue, p_task, p_version, v_row.mark, null);
  end if;
  v_live := v_live - 'fenced';
  return jsonb_build_object(
    'state', case when exists (select 1 from jsonb_each(v_live) as l where l.value is distinct from 'false'::jsonb)
                  then 'draining' else 'empty' end,
    'generation', v_row.mark::text, 'live', v_live, 'waiting_for', null, 'schedules', v_schedules,
    'drained_at', ripresa.iso(v_row.drained_at), 'settled_at', ripresa.iso(v_settled));
end $$;
