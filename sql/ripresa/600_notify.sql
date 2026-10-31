-- Push wake-ups (E07): notifications sent at commit when work becomes claimable and when a task
-- finishes. Contract: docs/design/core-contract.md, "Notifications"; wake arming:
-- docs/design/wake-arming.md.
--
-- A notification is only a hint. A worker that misses one still finds the work through claim and
-- tick's next_due_at (the safety poll), so nothing here may make the transaction that triggers it
-- fail, and nothing here is needed for correctness.
--
-- Channels (lowercase, so LISTEN needs no quoting):
--   ripresa_wake_<shard>       work became claimable on a queue of this shard (0 to 63), while a
--                              worker of the shard is armed; empty payload. A worker giving up
--                              its arm hands over on it with payload 'handover' (620_wake.sql)
--   ripresa_result_<32 hex>    this task finished: succeeded, failed or cancelled; only for a
--                              task whose result someone watches (notify_result, below)
--   ripresa_ping_<suffix>      listener health checks, sent only by ping_listener
--
-- Triggers on ripresa.tasks send them, so every function that makes one of these transitions,
-- including those added later (E06 waits, E09 slots), notifies without calling anything.
--
-- Wake-ups by idle arming: a producer, any transaction that makes work claimable on shard s,
-- notifies s only while a worker of s is armed, that is holds s's arm key (lock_space(), 1000 + s)
-- exclusively at session level (620_wake.sql). Its decision is a try of that key in shared mode,
-- taken just before commit, once per shard and transaction: false (a worker is armed) notifies;
-- true keeps the key shared to the end of the transaction, so no worker can arm before the rows
-- are visible, and a worker that arms afterwards finds them when it claims again. A busy shard's
-- producers notify nobody and never take NOTIFY's cluster-wide commit lock.
--
-- Each queue has a shard of its own, assigned when it's created and kept (wake_assign, below), so
-- until more than 64 names have one no two share one, but for the cases wake_assign names, each a
-- cost in latency only. The first ready row of a shard, of a queue
-- whose wake-ups are on, queues the decision (a deferred constraint trigger) and marks its queue
-- with the shard (a transaction-local setting); the wake triggers' WHEN clauses skip the queue's
-- later rows, and another queue of the shard joins the decision already queued, so
-- enqueue_many's thousand rows queue one event per shard, and a multi-row update one per shard
-- too: the marking runs in the WHEN clause of each row as it's written. A row of a queue whose
-- wake-ups are off (its switch or the
-- installation's) queues and marks nothing, so the transaction's later ready rows ask again: a
-- switch turned on in the middle of a transaction, or another queue of the shard with its own
-- switch on, still gets the shard its decision at commit. Above the notification queue's limit
-- the decision still takes the key but won't notify, and the shard's later rows ask again whether
-- the queue drained. The update trigger's WHEN clause leaves updates that ready nothing (claims,
-- completions) costing nothing more.

-- The switches, one row per scope: '*' for the installation, or a queue name (never '*'). A
-- missing row means on. A queue's notifications go out only while both its row and the
-- installation's allow them.
create table ripresa.notify_settings (
  scope text primary key,
  wake boolean not null default true,
  results boolean not null default true,
  updated_at timestamptz not null
);

-- Above this share of PostgreSQL's notification queue, wake-ups and result notifications stop
-- until it drains. The queue is shared by the whole cluster and holds every notification until
-- the slowest listener (in any database) has read it; when it fills, every commit that notifies
-- fails. Stopping at half leaves the other half as headroom for a stuck listener elsewhere. It's
-- not a guarantee: the check runs before commit, not atomically with it, so commits that pass it
-- together can still fill the queue (contract, "Notifications").
create function ripresa.notify_queue_limit() returns double precision
language sql immutable parallel safe
as $$ select 0.5::double precision $$;

-- Wake shards: a constant of protocol 1.
create function ripresa.wake_shards() returns int
language sql immutable parallel safe
as $$ select 64 $$;

-- Each queue name's wake shard (docs/design/wake-arming.md, section 1), assigned the first time a
-- queue of that name is created or queue_channels is asked for it, and kept for good: a queue
-- deleted and created again keeps its shard, so a worker that asked once still listens on the
-- right channel. Names take the shards in turn, so until more than 64 names have one no two share
-- one (but for the cases wake_assign names), and a busy queue never holds back the wake-ups of an
-- idle queue on a shard of its own. Names, not queues: a name asked
-- of queue_channels that never becomes a queue keeps its shard too, and counts.
create table ripresa.wake_queue_shards (
  queue text primary key,
  shard int not null check (shard between 0 and 63),
  -- The assignment's turn, round-robin. A turn an assignment rolled back took stays unused.
  turn bigint generated always as identity
);
-- The last 63 assignments, which the next one reads (wake_assign).
create index wake_queue_shards_turn on ripresa.wake_queue_shards (turn);

-- The queue's shard, assigned now if it has none: the least used of the 64 among the 63 latest
-- assignments (every one, until there are 64 names), and among those the first from the
-- assignment's turn on. So names fill the shards in turn, and no two share one until every shard
-- has one, but for the cases below. Reading the 63 latest, not every name, keeps an assignment's
-- cost flat: counting every name made a bulk insert of 8,000 queues beside 2,000 take 12 s. A
-- turn an assignment rolled back
-- leaves its shard free, but the next name takes the shard at its own turn, past it: the hole is
-- filled once the turns come round to it, or once it's the only least-used shard.
--   An assignment reads only committed ones, so two running at once could choose the same shard:
-- the second's turn is the next, and its shard is the first's choice whenever the first's own is
-- taken (after a rolled-back assignment, say). So, without serializing queue creation, the choice
-- takes the shard's assignment key, (lock_space(), 1200 + s), for its transaction, with a try; on
-- failure the next candidate in the same order is tried. With the key held it reads again, and
-- passes the shard by if an assignment that held the key committed it since the first read (its
-- commit is visible once its key is free, as with the arm key). Only when every candidate fails
-- does it take the first, without the key: a transaction assigning 64 names or more holds every
-- key, so assignments beside it may share a shard while others are free, and keep it once it has
-- rolled back (review 5, A2). A shared shard costs latency, never a wake-up, so an assignment
-- neither fails nor retries for it. A REPEATABLE READ transaction reads from its snapshot, so it
-- can still share a shard with a name assigned after the snapshot: a cost, never a lost wake-up.
--   A SERIALIZABLE transaction assigns by the turn alone: the turn's shard, then the next shard
-- whose assignment key is free, the first again when none is. It reads no other assignment, so
-- two such transactions assigning at once no longer fail one of them with 40001 through that read,
-- as the read of the 63 latest did every time (each read the other's row); holes left by
-- rolled-back turns stay unfilled there. Two whose statements run at the same moment can still
-- fail one with 40001 through PostgreSQL's page-level predicate locks on the name index, a retry
-- like any other at SERIALIZABLE (docs/design/wake-arming.md, section 1 and section 11, item 4).
--   The name's row is written first (shard 0 until it's chosen), so an assignment of the same name
-- running at once waits for this one and returns its shard.
create function ripresa.wake_assign(p_queue text) returns int
language plpgsql
as $$
declare
  v_shard int;
  v_first int;
  v_try int;
  v_turn bigint;
  v_n bigint;
  r record;
begin
  select a.shard into v_shard from ripresa.wake_queue_shards as a where a.queue = p_queue;
  if found then
    return v_shard;
  end if;
  insert into ripresa.wake_queue_shards as a (queue, shard) values (p_queue, 0)
  on conflict (queue) do nothing
  returning a.turn into v_turn;
  if v_turn is null then
    select a.shard into v_shard from ripresa.wake_queue_shards as a where a.queue = p_queue;
    return v_shard;
  end if;
  if current_setting('transaction_isolation') = 'serializable' then
    v_first := ((v_turn - 1) % ripresa.wake_shards())::int;
    for i in 0 .. ripresa.wake_shards() - 1 loop
      v_try := (v_first + i) % ripresa.wake_shards();
      if pg_try_advisory_xact_lock(ripresa.lock_space(), ripresa.wake_assign_key(v_try)) then
        v_shard := v_try;
        exit;
      end if;
    end loop;
    v_shard := coalesce(v_shard, v_first);
    update ripresa.wake_queue_shards as a set shard = v_shard where a.queue = p_queue;
    return v_shard;
  end if;
  for r in
    select g.s, coalesce(c.n, 0) as n
    from generate_series(0, ripresa.wake_shards() - 1) as g (s)
    left join (select w.shard, count(*) as n
               from (select a.shard from ripresa.wake_queue_shards as a
                     where a.queue <> p_queue
                     order by a.turn desc
                     limit ripresa.wake_shards() - 1) as w
               group by w.shard) as c on c.shard = g.s
    order by coalesce(c.n, 0),
             (g.s - (v_turn - 1) % ripresa.wake_shards() + ripresa.wake_shards()) % ripresa.wake_shards()
  loop
    v_first := coalesce(v_first, r.s);
    if pg_try_advisory_xact_lock(ripresa.lock_space(), ripresa.wake_assign_key(r.s)) then
      select count(*) into v_n
      from (select a.shard from ripresa.wake_queue_shards as a
            where a.queue <> p_queue
            order by a.turn desc
            limit ripresa.wake_shards() - 1) as w
      where w.shard = r.s;
      if v_n <= r.n then
        v_shard := r.s;
        exit;
      end if;
    end if;
  end loop;
  v_shard := coalesce(v_shard, v_first);
  update ripresa.wake_queue_shards as a set shard = v_shard where a.queue = p_queue;
  return v_shard;
end $$;

-- A queue's shard as assigned; NULL for a name that has none (no queue of that name was ever
-- created, nor its channel asked for).
create function ripresa.wake_shard(p_queue text) returns int
language sql stable parallel safe
as $$ select a.shard from ripresa.wake_queue_shards as a where a.queue = p_queue $$;

-- A queue gets its shard when it's created (ensure_queue, put_queue: any insert into
-- ripresa.queues), unless queue_channels gave its name one before. Only rows actually inserted
-- fire it, not an existing queue that put_queue's INSERT ... ON CONFLICT DO NOTHING skips.
create function ripresa.queues_wake_shard() returns trigger
language plpgsql
as $$
begin
  perform ripresa.wake_assign(new.name);
  return null;
end $$;

create trigger queues_wake_shard
  after insert on ripresa.queues
  for each row execute function ripresa.queues_wake_shard();

-- The wake keys of shard p_shard, in lock_space() (contract section 8, "Advisory-lock keys"): the
-- arm, 1000 + s, which a sentinel holds exclusively and producers try shared; the cover, 1100 + s,
-- which covered workers hold shared (620_wake.sql); and the assignment's, 1200 + s, which an
-- assignment that chose s holds for its transaction (wake_assign).
create function ripresa.wake_arm_key(p_shard int) returns int
language sql immutable parallel safe
as $$ select 1000 + p_shard $$;

create function ripresa.wake_cover_key(p_shard int) returns int
language sql immutable parallel safe
as $$ select 1100 + p_shard $$;

create function ripresa.wake_assign_key(p_shard int) returns int
language sql immutable parallel safe
as $$ select 1200 + p_shard $$;

create function ripresa.result_channel(p_task_id uuid) returns text
language sql immutable parallel safe
as $$ select 'ripresa_result_' || replace(p_task_id::text, '-', '') $$;

-- The decisions this transaction has queued are marked in one transaction-local setting,
-- ripresa.wake_marks, an entry per queue: ',<queue>=<shard>,' once the decision of the queue's
-- shard is queued, and ',<queue>!<shard>,' while that decision's notify is suppressed by the queue
-- limit. So ',orders=3,,mail!17,,returns=3,': shards 3 and 17, 17's notify suppressed, and
-- returns sharing orders' shard and its decision. Queue names hold no ',', '=' or '!'
-- (check_name), so a queue's entry is found by ',<queue>=' or ',<queue>!', and a shard's decision
-- by '=<shard>,' or '!<shard>,'. The setting carries the stored shard to the deferred trigger,
-- which runs as the session's role and can't read ripresa.wake_queue_shards. It's reset at every
-- commit or abort and rolled back with a subtransaction, like the queued decision itself
-- (PostgreSQL drops the deferred trigger events of a subtransaction that rolls back). Its name is
-- a literal, as scripts/check-sql.mjs requires of every setting a function reads or changes.
--   The entries follow the transaction's id, pg_current_xact_id() (the top-level transaction's,
-- in a subtransaction too): '7342,orders=3,'. A value with any other prefix counts as empty. Any
-- role may set the placeholder setting, at session level too, so without the prefix a session's
-- own 'set ripresa.wake_marks = ...' could skip the decisions of every transaction it runs (N-1).
-- The prefix binds the marks to one transaction, which a session can still name itself: a
-- transaction that writes marks with its own id (read from pg_current_xact_id(), or predicted for
-- the next autocommit statement) skips its own decision. That takes a deliberate write, affects
-- only that transaction, and only the safety poll recovers its wake-up (review 4, F2). A value
-- left from an earlier transaction, a pooled session's leftover or a mistyped setting skips none.

-- True until this transaction has marked the queue with its shard's decision, and while that
-- decision's notify is suppressed (the entry is ',<queue>!<shard>,' then). The wake triggers'
-- WHEN clauses call it first, and PostgreSQL inlines it there, so a decided queue's later rows
-- cost no function call and no lookup of the shard.
create function ripresa.wake_undecided(p_queue text) returns boolean
language sql stable
as $$
  select not starts_with(coalesce(current_setting('ripresa.wake_marks', true), ''), pg_current_xact_id()::text || ',')
      or strpos(coalesce(current_setting('ripresa.wake_marks', true), ''), ',' || p_queue || '=') = 0
$$;

-- Whether notifications of a kind ('wake' or 'results') go out for a queue now; for the
-- installation alone when p_queue is NULL.
create function ripresa.notify_enabled(p_queue text, p_kind text) returns boolean
language plpgsql stable
as $$
declare
  v_on boolean;
begin
  select coalesce(bool_and(case when p_kind = 'wake' then s.wake else s.results end), true)
  into v_on
  from ripresa.notify_settings as s
  where s.scope = any (array['*', p_queue]);
  return v_on;
end $$;

-- Queues the decision of the queue's shard, from the wake triggers' WHEN clauses after
-- wake_undecided: for the queue's first ready row in the transaction, and for its later ones while
-- the shard's notify is suppressed. Reads the queue's stored shard (assigning one to a queue that
-- has none). Returns whether to queue the deferred trigger for this row.
--   The shard's decision queued by another queue of the shard: marks this queue with it, and
--   queues nothing more.
--   Undecided, and the queue's wake-ups on (its switch and the installation's): marks the queue,
--   ',<queue>=<shard>,', or ',<queue>!<shard>,' when the notification queue is above
--   notify_queue_limit(), which suppresses the notify but not the key; and queues the decision.
--   Undecided, and wake-ups off: marks and queues nothing, so the queue's later rows ask again.
--   Queued and suppressed: lifts the suppression, for every queue of the shard, once the queue is
--   below the limit again; queues nothing more.
-- So a switch turned on, or a notification queue that drained, between two ready rows of one
-- transaction still gets the shard its wake-up at commit.
create function ripresa.wake_queue(p_queue text) returns boolean
language plpgsql
as $$
declare
  v_xact text := pg_current_xact_id()::text;
  v_marks text := coalesce(current_setting('ripresa.wake_marks', true), '');
  v_shard int := ripresa.wake_assign(p_queue);
  v_on text := '=' || v_shard::text || ',';
  v_quiet text := '!' || v_shard::text || ',';
begin
  if not starts_with(v_marks, v_xact || ',') then
    v_marks := v_xact;  -- another transaction's marks, or a session's own setting: none
  end if;
  if strpos(v_marks, v_quiet) > 0 then
    if pg_notification_queue_usage() < ripresa.notify_queue_limit() then
      v_marks := replace(v_marks, v_quiet, v_on);
    end if;
  end if;
  if strpos(v_marks, v_on) > 0 or strpos(v_marks, v_quiet) > 0 then
    if strpos(v_marks, ',' || p_queue || '=') = 0 and strpos(v_marks, ',' || p_queue || '!') = 0 then
      v_marks := v_marks || ',' || p_queue || case when strpos(v_marks, v_on) > 0 then v_on else v_quiet end;
    end if;
    perform set_config('ripresa.wake_marks', v_marks, true);
    return false;
  end if;
  if not ripresa.notify_enabled(p_queue, 'wake') then
    return false;
  end if;
  perform set_config('ripresa.wake_marks', v_marks || ',' || p_queue
    || case when pg_notification_queue_usage() < ripresa.notify_queue_limit() then v_on else v_quiet end, true);
  return true;
end $$;

-- The producer's decision (docs/design/wake-arming.md, section 3), the deferred wake trigger of a
-- task that became ready (inserted ready, promoted, released, retried at once, resumed, woken from
-- a wait, or given a slot), queued once per shard and transaction by the WHEN clauses. It runs
-- just before commit: the shard's arm key, tried shared. The try fails only while a worker holds
-- the arm, asleep or about to sleep: notify, unless the mark says the notify is suppressed. It
-- succeeds otherwise, and the transaction keeps the key until it ends, so no worker can arm before
-- its rows are visible (or gone, on a rollback), and one that arms afterwards finds them when it
-- claims again. A lock call that raises (out of shared lock memory) is caught, and the producer
-- notifies: it can't tell whether a worker is armed.
--   A deferred trigger runs at commit as the session's role, outside the ripresa_v1 function that
-- wrote the row, and no client role may use the ripresa schema. So it calls only pg_catalog, with
-- the protocol's constants written out, lock_space() (1380536402) and wake_arm_key (1000 +
-- shard), and reads the shard from its queue's entry in ripresa.wake_marks, which wake_queue wrote
-- from the stored shard as the row was written, after this transaction's id. Marks of another
-- transaction, or an entry it can't find or read (the transaction rewrote the setting itself after
-- its rows), decide nothing. e2e/tests/notify/shards.e2e.ts checks the constants
-- and the shards against lock_space() and the stored ones. Its search_path is pinned, so a
-- session's own functions can't stand in for pg_catalog's.
create function ripresa.notify_ready() returns trigger
language plpgsql
set search_path = pg_catalog, pg_temp
as $$
declare
  v_marks text := coalesce(current_setting('ripresa.wake_marks', true), '');
  v_at int := strpos(v_marks, ',' || new.queue || '=');
  v_notify boolean := v_at > 0;
  v_shard text;
  v_quiet boolean;
begin
  if not starts_with(v_marks, pg_current_xact_id()::text || ',') then
    return null;
  end if;
  if not v_notify then
    v_at := strpos(v_marks, ',' || new.queue || '!');
  end if;
  v_shard := btrim(substring(v_marks from v_at + length(new.queue) + 2 for 2), ',');
  if v_at = 0 or v_shard !~ '^[0-9]{1,2}$' then
    return null;
  end if;
  begin
    v_quiet := pg_try_advisory_xact_lock_shared(1380536402, 1000 + v_shard::int);
  exception when others then
    v_quiet := false;
  end;
  if not v_quiet and v_notify then
    perform pg_notify('ripresa_wake_' || v_shard, '');
  end if;
  return null;
end $$;

-- Result notifications are opt-in per task (the coordinator's decision 4): NOTIFY serializes
-- every notifying commit in the cluster, and most results have no one waiting. A task's flag is
-- set by the enqueue option notify_result or later by watch_result (610_notify_api.sql), under the
-- task's row lock, the lock every transition to a final state takes. It lives on the row, so it
-- survives resume (and anything else that keeps the row), and retention deletes it with the task;
-- there's no index on it. The finished trigger's WHEN clause reads it from the row the finishing
-- update already has, so a completion nobody watches costs nothing more.
alter table ripresa.tasks add column notify_result boolean not null default false;

-- Tells a client waiting for this task's result that it finished.
create function ripresa.notify_finished() returns trigger
language plpgsql
as $$
begin
  if ripresa.notify_enabled(new.queue, 'results')
     and pg_notification_queue_usage() < ripresa.notify_queue_limit() then
    perform pg_notify(ripresa.result_channel(new.id), '');
  end if;
  return null;
end $$;

-- A queue's ready tasks become claimable again when it's unpaused: the same decision, written out
-- again for a queues row, for the same reason.
create function ripresa.notify_unpaused() returns trigger
language plpgsql
set search_path = pg_catalog, pg_temp
as $$
declare
  v_marks text := coalesce(current_setting('ripresa.wake_marks', true), '');
  v_at int := strpos(v_marks, ',' || new.name || '=');
  v_notify boolean := v_at > 0;
  v_shard text;
  v_quiet boolean;
begin
  if not starts_with(v_marks, pg_current_xact_id()::text || ',') then
    return null;
  end if;
  if not v_notify then
    v_at := strpos(v_marks, ',' || new.name || '!');
  end if;
  v_shard := btrim(substring(v_marks from v_at + length(new.name) + 2 for 2), ',');
  if v_at = 0 or v_shard !~ '^[0-9]{1,2}$' then
    return null;
  end if;
  begin
    v_quiet := pg_try_advisory_xact_lock_shared(1380536402, 1000 + v_shard::int);
  exception when others then
    v_quiet := false;
  end;
  if not v_quiet and v_notify then
    perform pg_notify('ripresa_wake_' || v_shard, '');
  end if;
  return null;
end $$;

-- The wake triggers are constraint triggers, deferred, so the decision runs just before commit
-- and the shared key is held only through the commit itself; an application's SET CONSTRAINTS ...
-- IMMEDIATE makes it earlier, which holds the key longer and is as safe. Their WHEN clauses run as
-- each row is written, not at commit: wake_undecided first (inlined), then wake_queue, which
-- marks the shard. Every transition into ready fires one: an insert, or an update of state from
-- another state (no update may move a ready row to another queue, task or handler version:
-- docs/design/wake-arming.md, section 3).
create constraint trigger tasks_notify_ready_insert
  after insert on ripresa.tasks
  deferrable initially deferred
  for each row when (new.state = 'ready' and ripresa.wake_undecided(new.queue) and ripresa.wake_queue(new.queue))
  execute function ripresa.notify_ready();

create constraint trigger tasks_notify_ready
  after update of state on ripresa.tasks
  deferrable initially deferred
  for each row when (new.state = 'ready' and old.state <> 'ready'
                     and ripresa.wake_undecided(new.queue) and ripresa.wake_queue(new.queue))
  execute function ripresa.notify_ready();

create trigger tasks_notify_finished
  after update of state on ripresa.tasks
  for each row when (new.notify_result
                     and new.state in ('succeeded', 'failed', 'cancelled')
                     and old.state not in ('succeeded', 'failed', 'cancelled'))
  execute function ripresa.notify_finished();

create constraint trigger queues_notify_unpaused
  after update of paused on ripresa.queues
  deferrable initially deferred
  for each row when (old.paused and not new.paused
                     and ripresa.wake_undecided(new.name) and ripresa.wake_queue(new.name))
  execute function ripresa.notify_unpaused();
