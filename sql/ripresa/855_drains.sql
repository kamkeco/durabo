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
-- it. pg_stat_clear_snapshot() comes before each read of pg_stat_activity, which a transaction
-- otherwise reads once. Autovacuum workers are left out where backend_type is visible (the owner
-- granted pg_read_all_stats, or is a superuser) and waited for otherwise, conservatively: a vacuum
-- never creates a task.
create function ripresa.xact_barrier(p_mark xid8, p_horizon xid8 default null, p_xids boolean default true)
returns table (horizon xid8, passed boolean, waiting_for jsonb)
language plpgsql
as $$
declare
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
    from pg_stat_activity as a
    where a.datname = current_database() and a.pid <> pg_backend_pid()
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
  from pg_stat_activity as a
  where a.datname = current_database() and a.pid <> pg_backend_pid()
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
  from pg_prepared_xacts as p
  where p.database = current_database() and age(p.transaction) > age(xid(v_horizon))
  order by age(p.transaction) desc, p.gid
  limit 1;
  horizon := v_horizon;
  passed := not found;
  waiting_for := case when found then jsonb_build_object('prepared', v_gid, 'xid', v_xid::text) end;
  return next;
end $$;
