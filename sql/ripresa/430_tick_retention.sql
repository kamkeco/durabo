-- Job 4, retention (T22; E17's row-delete cursor, docs/design/upgrades-and-history.md, B "Retention
-- per queue inside a bucket: the row-delete cursor"): finished tasks are deleted, with their
-- history, once their expire_at has passed: finished_at plus their queue's retention_ms when they
-- finished, which every final transition stores (E17), so a change of a queue's retention applies
-- to tasks that finish afterwards. An expire_at at the value profile's last instant, where a
-- retention running past the profile saturates, never passes: such a task stays. Their idempotency
-- key stays reserved for one more retention period, the one fixed into the task (expire_at -
-- finished_at), from its deletion, stored when the task goes, so a later change of the queue's
-- retention doesn't move it either. Then reservations that have run out are dropped, and so are
-- worker registrations not seen for retention_worker_ms() (a week).
--
-- A finished task is in ripresa.finished's partitions or the overflow table (E17, L2). Most go with
-- their bucket, whose partitions B4's maintainer detaches and tick's bucket job drops
-- (440_tick_buckets.sql). The rest, row_delete (a bucket ending more than the queue's own width
-- after expire_at, the overflow table, a keep-move, a purge's schedule), are in the cursor's due
-- list, ripresa.retention_due (expire_at, task_id), which this job reads:
-- - The deferrals first (ripresa.retention_deferred: set aside by a pass, or registered by a final
--   transition that read the published fence), due ones oldest first.
-- - Then the cursor (ripresa.retention_cursor), from (cursor_expire_at, cursor_id), up to the
--   settled fence: the seek deletes nothing past it. When the first due row past the cursor lies
--   past the settled fence and no publication is pending, the pass publishes the next fence (its
--   now), the mark this transaction's xid, advancing ripresa.retention_signal into the cursor's row;
--   the seal, first in the next autocommit tick, settles it once xact_barrier passes against the
--   mark (440_tick_buckets.sql, tick_seal; B, "The horizon").
-- - Each task taken by key without waiting, asked E06's keep rule over both places
--   (retention_keeps), its reservation taken without waiting, then deleted with every row of its
--   history in every place (purge_finished, 435_purge.sql) when it fits the batch's rows; one whose
--   history doesn't fit loses what fits and is marked deleting (B4-R3: one-way once begun), and
--   comes back at once. Kept: a minute, doubling to an hour; held: a second; history left: now.
-- - Without a maintainer (row zero's maintained_at older than a bucket's width), the retiring
--   buckets are emptied row by row, oldest first, from the bucket's empty_after, and marked emptied
--   when a batch finds nothing (B, "Without a maintainer"); they stay attached, counting against
--   the cap, until a maintainer detaches them.

-- Whether retention must keep a finished task for now. VOLATILE: E06's implementation, which its
-- 500 file puts in place of this one, takes the rows it reads without waiting and keeps the task
-- when it can't. It must not raise.
create function ripresa.retention_keeps(p_task_id uuid) returns boolean
language sql volatile
as $$ select false $$;

-- A kept task's first wait before the keep rule is asked again: a minute, doubling each time it is
-- kept again up to retention_kept_max_ms(), an hour, as 0.1's job.
create function ripresa.retention_recheck_ms() returns int
language sql immutable
as $$ select 60000 $$;

create function ripresa.retention_kept_max_ms() returns int
language sql immutable
as $$ select 3600000 $$;

-- How long a worker registration (ripresa.workers) stays after its worker was last seen: a week.
-- Workers heartbeat every 5 s, so only an exited process's registration gets that old; a worker
-- that comes back registers again (heartbeat_worker registers an unknown worker).
create function ripresa.retention_worker_ms() returns int
language sql immutable
as $$ select 604800000 $$;

-- When the oldest registration falls due for deletion: one probe of workers_seen
-- (935_reads_fleet.sql), whose first entry is the oldest last_seen_at. Every retention call, and
-- every skipped one, asks it afresh: nothing caches it, so a registration that committed after a
-- call, or was made since, or whose clock was set back, is seen by the next call.
create function ripresa.retention_workers_next() returns timestamptz
language sql stable
as $$
  select ripresa.add_ms_saturating(w.last_seen_at, ripresa.retention_worker_ms())
  from ripresa.workers as w order by w.last_seen_at, w.id limit 1
$$;

-- Whether retention has begun deleting the task's history and left the task row for a later batch
-- (contract section 8, "Retention"; B4-R3): written once, by the batch that deletes the task's first
-- row of history without its row, never cleared, so the task is gone from that commit on. A column
-- of the task row, which the finished tables mirror, so every call that locks the row reads it at
-- every isolation level: under READ COMMITTED the lock waits for the deleting transaction and
-- returns the marked row; under REPEATABLE READ or SERIALIZABLE a snapshot that predates the mark
-- gets 40001 on the lock. E18's state-entry trigger doesn't fire on it. No index names it.
alter table ripresa.tasks add column deleting boolean not null default false;

-- Rows one retention batch writes for each candidate besides its history (rule f): its task, its
-- reservation, its due entry and its deferral, at most one each. A batch takes at most 50
-- candidates, so at least 299 of its 500 rows are left for their history, the cursor taking one
-- more.
create function ripresa.retention_unit_rows() returns int
language sql immutable
as $$ select 4 $$;

-- The expire_at that purge (435_purge.sql) brought forward to now, so that this job takes the task
-- at once, kept for the task's key: its reservation is what it would have been had the task kept
-- its expire_at. Written only for a task with a key, and used only while finished_at matches (a
-- task resumed and finished again has an expire_at of its own). Usually empty; deleted with the
-- task.
create table ripresa.purge_expiry (
  task_id uuid primary key,
  finished_at timestamptz not null,
  expire_at timestamptz not null
);

-- The retiring buckets the fallback empties, oldest first (rule g).
create index history_buckets_retiring on ripresa.history_buckets (id) where state = 'retiring';

-- Sets finished tasks p_ids aside in ripresa.retention_deferred (B, "The pass"): 'kept' (and
-- 'failed', a task whose deletion raised) a minute, doubling from the row's last wait to an hour;
-- 'locked' a second; 'history' (history left) now. Returns how many.
create function ripresa.retention_defer(p_ids uuid[], p_now timestamptz, p_kind text) returns int
language plpgsql
as $$
declare
  v_n int;
begin
  if coalesce(cardinality(p_ids), 0) = 0 then
    return 0;
  end if;
  insert into ripresa.retention_deferred as d (task_id, recheck_at, backoff_ms)
  select u.id,
         case when p_kind in ('kept', 'failed') then ripresa.add_ms_saturating(p_now, ripresa.retention_recheck_ms())
              when p_kind = 'locked' then ripresa.add_ms_saturating(p_now, 1000)
              else p_now end,
         case when p_kind in ('kept', 'failed') then ripresa.retention_recheck_ms() else 0 end
  from (select distinct i from unnest(p_ids) as i order by i) as u(id)
  on conflict (task_id) do update
  set backoff_ms = case when p_kind in ('kept', 'failed')
                        then least(ripresa.retention_kept_max_ms(), greatest(ripresa.retention_recheck_ms(), 2 * d.backoff_ms))
                        else d.backoff_ms end,
      recheck_at = case when p_kind in ('kept', 'failed')
                        then ripresa.add_ms_saturating(p_now,
                               least(ripresa.retention_kept_max_ms(), greatest(ripresa.retention_recheck_ms(), 2 * d.backoff_ms)))
                        when p_kind = 'locked' then ripresa.add_ms_saturating(p_now, 1000)
                        else p_now end;
  get diagnostics v_n = row_count;
  return v_n;
end $$;

-- Part of finished task p_id's history, which the caller holds and which doesn't fit one batch:
-- at most p_room rows, the live tables' first (what its move left pending, or all of an overflow
-- task's), then its finished twins', each row taken without waiting; the task marked deleting
-- (B4-R3) in the same transaction once any row went; its history_moves row updated as each place
-- empties (history_pending cleared with the last live row, history_from with the last row in that
-- bucket) and deleted with the last (round 5, B1-R4), so the pins hold while rows are left.
-- Returns the rows deleted. A finished twin's rows are taken by (tableoid, ctid). Only rows members:
-- E22's heads (stream_heads, logs, log_counts) go only with the task row, in purge_finished, after
-- every row member (B, "History tables are a list": deletion with the task only).
create function ripresa.retention_delete_some(p_id uuid, p_room int) returns int
language plpgsql
as $$
declare
  v_n int := 0;
  v_k int;
  v_f record;
  v_b record;
begin
  with d as (delete from ripresa.checkpoints as c where c.ctid = any (array(
               select x.ctid from ripresa.checkpoints as x where x.task_id = p_id
               limit greatest(p_room - v_n, 0) for update skip locked)) returning 1)
  select count(*) into v_k from d;
  v_n := v_n + v_k;
  with d as (delete from ripresa.attempts as c where c.ctid = any (array(
               select x.ctid from ripresa.attempts as x where x.task_id = p_id
               limit greatest(p_room - v_n, 0) for update skip locked)) returning 1)
  select count(*) into v_k from d;
  v_n := v_n + v_k;
  with d as (delete from ripresa.messages as c where c.ctid = any (array(
               select x.ctid from ripresa.messages as x where x.task_id = p_id
               limit greatest(p_room - v_n, 0) for update skip locked)) returning 1)
  select count(*) into v_k from d;
  v_n := v_n + v_k;
  with d as (delete from ripresa.wait_results as c where c.ctid = any (array(
               select x.ctid from ripresa.wait_results as x where x.task_id = p_id
               order by x.task_id, x.seq, x.idx limit greatest(p_room - v_n, 0) for update skip locked)) returning 1)
  select count(*) into v_k from d;
  v_n := v_n + v_k;
  -- E22's rows members, live: a log's entries, a stream's chunks.
  with d as (delete from ripresa.log_entries as c where c.ctid = any (array(
               select x.ctid from ripresa.log_entries as x where x.task_id = p_id
               limit greatest(p_room - v_n, 0) for update skip locked)) returning 1)
  select count(*) into v_k from d;
  v_n := v_n + v_k;
  with d as (delete from ripresa.stream_chunks as c where c.ctid = any (array(
               select x.ctid from ripresa.stream_chunks as x where x.task_id = p_id
               limit greatest(p_room - v_n, 0) for update skip locked)) returning 1)
  select count(*) into v_k from d;
  v_n := v_n + v_k;
  with d as (delete from ripresa.finished_checkpoints as c using (
               select x.tableoid as o, x.ctid as r from ripresa.finished_checkpoints as x where x.task_id = p_id
               limit greatest(p_room - v_n, 0) for update skip locked) as k
             where c.tableoid = k.o and c.ctid = k.r returning 1)
  select count(*) into v_k from d;
  v_n := v_n + v_k;
  with d as (delete from ripresa.finished_attempts as c using (
               select x.tableoid as o, x.ctid as r from ripresa.finished_attempts as x where x.task_id = p_id
               limit greatest(p_room - v_n, 0) for update skip locked) as k
             where c.tableoid = k.o and c.ctid = k.r returning 1)
  select count(*) into v_k from d;
  v_n := v_n + v_k;
  with d as (delete from ripresa.finished_messages as c using (
               select x.tableoid as o, x.ctid as r from ripresa.finished_messages as x where x.task_id = p_id
               limit greatest(p_room - v_n, 0) for update skip locked) as k
             where c.tableoid = k.o and c.ctid = k.r returning 1)
  select count(*) into v_k from d;
  v_n := v_n + v_k;
  with d as (delete from ripresa.finished_wait_results as c using (
               select x.tableoid as o, x.ctid as r from ripresa.finished_wait_results as x where x.task_id = p_id
               limit greatest(p_room - v_n, 0) for update skip locked) as k
             where c.tableoid = k.o and c.ctid = k.r returning 1)
  select count(*) into v_k from d;
  v_n := v_n + v_k;
  with d as (delete from ripresa.finished_log_entries as c using (
               select x.tableoid as o, x.ctid as r from ripresa.finished_log_entries as x where x.task_id = p_id
               limit greatest(p_room - v_n, 0) for update skip locked) as k
             where c.tableoid = k.o and c.ctid = k.r returning 1)
  select count(*) into v_k from d;
  v_n := v_n + v_k;
  with d as (delete from ripresa.finished_stream_chunks as c using (
               select x.tableoid as o, x.ctid as r from ripresa.finished_stream_chunks as x where x.task_id = p_id
               limit greatest(p_room - v_n, 0) for update skip locked) as k
             where c.tableoid = k.o and c.ctid = k.r returning 1)
  select count(*) into v_k from d;
  v_n := v_n + v_k;
  if v_n = 0 then
    return 0;
  end if;
  update ripresa.finished as f set deleting = true where f.id = p_id and not f.deleting;
  update ripresa.finished_overflow as f set deleting = true where f.id = p_id and not f.deleting;
  -- The places as they empty (a bucketed task: its history_moves row's pins).
  select f.history_pending, f.history_from, f.bucket_at into v_f from ripresa.finished as f where f.id = p_id;
  if v_f.bucket_at is null then
    return v_n;
  end if;
  if v_f.history_pending
     and (select 1 from ripresa.checkpoints as c where c.task_id = p_id limit 1) is null
     and (select 1 from ripresa.attempts as a where a.task_id = p_id limit 1) is null
     and (select 1 from ripresa.messages as m where m.task_id = p_id limit 1) is null
     and (select 1 from ripresa.wait_results as r where r.task_id = p_id order by r.seq, r.idx limit 1) is null
     and (select 1 from ripresa.log_entries as e where e.task_id = p_id limit 1) is null
     and (select 1 from ripresa.stream_chunks as s where s.task_id = p_id limit 1) is null then
    update ripresa.finished as f set history_pending = false where f.id = p_id and f.bucket_at = v_f.bucket_at;
    update ripresa.history_moves as m set bucket = null where m.task_id = p_id;
  end if;
  if v_f.history_from is not null then
    select b.lo, b.hi into v_b from ripresa.history_buckets as b where b.id = v_f.history_from;
    if v_b.lo is null
       or ((select 1 from ripresa.finished_checkpoints as x where x.task_id = p_id and x.bucket_at >= v_b.lo and x.bucket_at < v_b.hi limit 1) is null
           and (select 1 from ripresa.finished_attempts as x where x.task_id = p_id and x.bucket_at >= v_b.lo and x.bucket_at < v_b.hi limit 1) is null
           and (select 1 from ripresa.finished_messages as x where x.task_id = p_id and x.bucket_at >= v_b.lo and x.bucket_at < v_b.hi limit 1) is null
           and (select 1 from ripresa.finished_wait_results as x where x.task_id = p_id and x.bucket_at >= v_b.lo and x.bucket_at < v_b.hi limit 1) is null
           and (select 1 from ripresa.finished_log_entries as x where x.task_id = p_id and x.bucket_at >= v_b.lo and x.bucket_at < v_b.hi limit 1) is null
           and (select 1 from ripresa.finished_stream_chunks as x where x.task_id = p_id and x.bucket_at >= v_b.lo and x.bucket_at < v_b.hi limit 1) is null) then
      update ripresa.finished as f set history_from = null where f.id = p_id and f.bucket_at = v_f.bucket_at;
      update ripresa.history_moves as m set from_bucket = null where m.task_id = p_id;
    end if;
  end if;
  delete from ripresa.history_moves as m where m.task_id = p_id and m.bucket is null and m.from_bucket is null;
  return v_n;
end $$;

-- One batch of the pass over finished tasks p_ids (at most 50, from the deferrals, the cursor or the
-- fallback), within p_room rows of history (rule f) and the job's scopes (rule a): each task taken
-- by key without waiting in either place; one gone (resumed, purged) has its deferral deleted; one
-- held waits a second; one whose expire_at hasn't passed as its lock returns the row (resumed and
-- finished again: its new due entry brings it back) has its deferral deleted; then the keep rule
-- (a marked task isn't asked again), the reservation without waiting, and the history counted task
-- by task in id order up to what is left of the room. The tasks that fit are deleted whole in one
-- scope (purge_finished); the first that doesn't loses what fits (retention_delete_some) and comes
-- back at once, as does every task after the room is spent. A scope that raises is redone a task a
-- scope while the budget lasts: a task that raises again is reported (maintenance_error) and set
-- aside as a kept one is, so it costs a minute, doubling to an hour.
create function ripresa.retention_finished_batch(p_run ripresa.tick_run, p_ids uuid[], p_room int)
returns ripresa.tick_run
language plpgsql
as $$
declare
  v_taken uuid[];
  v_gone uuid[];
  v_due uuid[];
  v_kept uuid[];
  v_free uuid[];
  v_res uuid[];
  v_ok uuid[];
  v_fit uuid[] := '{}';
  v_part uuid;
  v_later uuid[] := '{}';
  v_deleted uuid[] := '{}';
  v_id uuid;
  v_n int;
  v_k int;
  v_room int := greatest(p_room, 0);
  v_history int := 0;
  v_one uuid[];
begin
  if coalesce(cardinality(p_ids), 0) = 0 then
    return p_run;
  end if;
  -- A batch: its writes are within one batch's bound (rule f), which the report's batches count.
  p_run.batches := p_run.batches + 1;
  v_taken := array(select f.id from ripresa.finished as f where f.id = any (p_ids) order by f.id for update skip locked)
          || array(select f.id from ripresa.finished_overflow as f where f.id = any (p_ids) order by f.id for update skip locked);
  -- Each probed by its id in both places (rule g).
  v_gone := array(select i.id from unnest(p_ids) as i(id)
                  where i.id <> all (v_taken)
                    and (select f.id from ripresa.finished as f where f.id = i.id) is null
                    and (select f.id from ripresa.finished_overflow as f where f.id = i.id) is null);
  -- Not taken but there, with an expire_at that hasn't passed as a fresh probe reads it (resumed and
  -- finished again since this batch's snapshot, at READ COMMITTED: the version the lock skipped was
  -- the old one): done with as a task gone is; its new due entry brings it back.
  v_gone := v_gone || array(
    select i.id from unnest(p_ids) as i(id)
    where i.id <> all (v_taken) and i.id <> all (v_gone)
      and coalesce((select f.expire_at from ripresa.finished as f where f.id = i.id),
                   (select f.expire_at from ripresa.finished_overflow as f where f.id = i.id)) > p_run.now
       or (i.id <> all (v_taken) and i.id <> all (v_gone)
           and coalesce((select f.expire_at from ripresa.finished as f where f.id = i.id),
                        (select f.expire_at from ripresa.finished_overflow as f where f.id = i.id)) >= ripresa.max_ts()));
  if cardinality(v_gone) > 0 then
    delete from ripresa.retention_deferred as d where d.task_id = any (v_gone);
  end if;
  p_run.locked := p_run.locked + ripresa.retention_defer(
    array(select i.id from unnest(p_ids) as i(id) where i.id <> all (v_taken) and i.id <> all (v_gone)), p_run.now, 'locked');
  -- Due as the lock returns the row (rule c).
  -- Each array sorted by id on its own (the ids, never the finished tables' rows: rule g's no sort
  -- over a table), so the history is counted task by task in id order.
  v_due := array(select r.id from ripresa.purge_rows(v_taken) as r
                 where r.expire_at <= p_run.now and r.expire_at < ripresa.max_ts());
  v_due := array(select i from unnest(v_due) as i order by i);
  if cardinality(v_due) < cardinality(v_taken) then
    delete from ripresa.retention_deferred as d
    where d.task_id = any (array(select i.id from unnest(v_taken) as i(id) where i.id <> all (v_due)));
  end if;
  v_kept := array(select i.id from unnest(v_due) as i(id)
                  where not coalesce((select f.deleting from ripresa.finished as f where f.id = i.id),
                                     (select f.deleting from ripresa.finished_overflow as f where f.id = i.id), false)
                    and ripresa.retention_keeps(i.id));
  if cardinality(v_kept) > 0 then
    perform ripresa.retention_defer(v_kept, p_run.now, 'kept');
    p_run.extra := ripresa.tick_add_counts(p_run.extra, jsonb_build_object('kept', cardinality(v_kept)));
  end if;
  v_free := array(select i.id from unnest(v_due) as i(id) where i.id <> all (v_kept) order by i.id);
  -- Each task's own reservation, without waiting, as purge takes it (435_purge.sql).
  v_res := array(select k.task_id from ripresa.idempotency_keys as k
                 where k.task_id = any (v_free)
                   and (k.queue, k.key) = (select r.queue, r.idempotency_key from ripresa.purge_rows(array[k.task_id]) as r)
                 order by k.task_id for update skip locked);
  v_ok := array(select r.id from ripresa.purge_rows(v_free) as r left join unnest(v_res) as h(id) on h.id = r.id
                where r.idempotency_key is null or h.id is not null
                   or (select k.task_id from ripresa.idempotency_keys as k
                       where k.queue = r.queue and k.key = r.idempotency_key and k.task_id = r.id) is null);
  v_ok := array(select i from unnest(v_ok) as i order by i);
  if cardinality(v_ok) < cardinality(v_free) then
    v_n := ripresa.retention_defer(array(select i.id from unnest(v_free) as i(id) where i.id <> all (v_ok)), p_run.now, 'locked');
    p_run.locked := p_run.locked + v_n;
    p_run.extra := ripresa.tick_add_counts(p_run.extra, jsonb_build_object('reservation_locked', v_n));
  end if;
  -- The history, counted task by task up to what is left, so no count reads past the room.
  foreach v_id in array v_ok loop
    if v_room = 0 or v_part is not null then
      v_later := v_later || v_id;
      continue;
    end if;
    v_n := ripresa.purge_history(v_id, v_room + 1);
    if v_n <= v_room then
      v_fit := v_fit || v_id;
      v_room := v_room - v_n;
      v_history := v_history + v_n;
    else
      v_part := v_id;
    end if;
  end loop;
  if cardinality(v_fit) > 0 or v_part is not null then
    if p_run.used >= p_run.budget then
      v_later := v_later || v_fit || case when v_part is null then '{}'::uuid[] else array[v_part] end;
      v_fit := '{}';
      v_part := null;
      v_history := 0;
      p_run.more := true;
    else
      p_run.used := p_run.used + 1;
      begin
        v_deleted := ripresa.purge_finished(v_fit, p_run.now);
        if v_part is not null then
          v_k := ripresa.retention_delete_some(v_part, v_room);
          v_history := v_history + v_k;
          v_later := v_later || v_part;
        end if;
      exception
        when serialization_failure or deadlock_detected then raise;
        when others then
          if ripresa.tick_error_kind(sqlstate) = 'fatal' then raise; end if;
          -- A task a scope, while the budget lasts.
          v_deleted := '{}';
          v_history := 0;
          foreach v_id in array v_fit || case when v_part is null then '{}'::uuid[] else array[v_part] end loop
            if p_run.used >= p_run.budget then
              v_later := v_later || v_id;
              p_run.more := true;
              continue;
            end if;
            p_run.used := p_run.used + 1;
            begin
              if v_id = v_part then
                v_history := v_history + ripresa.retention_delete_some(v_id, v_room);
                v_later := v_later || v_id;
              else
                v_one := ripresa.purge_finished(array[v_id], p_run.now);
                v_deleted := v_deleted || v_one;
              end if;
            exception
              when serialization_failure or deadlock_detected then raise;
              when others then
                if ripresa.tick_error_kind(sqlstate) = 'fatal' then raise; end if;
                p_run.errors := p_run.errors + 1;
                perform ripresa.maintenance_error('retention', v_id, sqlstate, sqlerrm, p_run.now);
                perform ripresa.retention_defer(array[v_id], p_run.now, 'failed');
            end;
          end loop;
      end;
    end if;
  end if;
  -- History left (the room ran out, or the partial task): due again at once.
  v_later := array(select distinct i from unnest(v_later) as i where i <> all (v_deleted));
  if cardinality(v_later) > 0 then
    perform ripresa.retention_defer(v_later, p_run.now, 'history');
  end if;
  -- A task that fit and is still there: a wait, a lease or a row another transaction holds.
  v_n := ripresa.retention_defer(array(select i from unnest(v_fit) as i
                                      where i <> all (v_deleted)
                                        and (select d.task_id from ripresa.retention_deferred as d
                                             where d.task_id = i and d.backoff_ms > 0) is null), p_run.now, 'locked');
  p_run.locked := p_run.locked + v_n;
  p_run.counts := ripresa.tick_add_counts(p_run.counts,
    jsonb_build_object('deleted', cardinality(v_deleted), 'history', v_history));
  p_run.deferred := p_run.deferred + cardinality(v_later);
  return p_run;
end $$;

-- Whether the retention job empties retiring buckets itself (B, "Without a maintainer"): no
-- maintainer has run within a bucket's width (history_buckets' row zero, maintained_at).
-- PL/pgSQL, as this and the next are on the idle pass: a SQL function with a subquery or a FROM is
-- planned afresh on every call before PostgreSQL 18 (history_attached, 440_tick_buckets.sql).
create function ripresa.retention_fallback(p_now timestamptz) returns boolean
language plpgsql stable
as $$
begin
  return coalesce((select b.maintained_at from ripresa.history_buckets as b where b.id = 0), '-infinity')
         < p_now - ripresa.history_width();
end $$;

-- The oldest retiring bucket, a seek on history_buckets_retiring (rule g); NULL when none.
create function ripresa.retention_retiring() returns ripresa.history_buckets
language plpgsql stable
as $$
begin
  return (select b from ripresa.history_buckets as b where b.state = 'retiring' and b.id > 0 order by b.id limit 1);
end $$;

-- When retention's next item falls due: the first due row past the cursor (unless it lies past
-- the settled fence while a publication waits for the seal to settle it: the seal has no due time
-- of its own, B "The horizon"), the deferrals, a retiring bucket to empty without a maintainer, the
-- oldest reservation and the oldest worker registration. Each a probe by key.
create function ripresa.retention_next_due(p_now timestamptz) returns timestamptz
language plpgsql stable
as $$
declare
  v_c ripresa.retention_cursor;
  v_first timestamptz;
begin
  select * into v_c from ripresa.retention_cursor as c;
  v_first := (select d.expire_at from ripresa.retention_due as d
              where (d.expire_at, d.task_id) > (coalesce(v_c.cursor_expire_at, '-infinity'),
                                                 coalesce(v_c.cursor_id, '00000000-0000-0000-0000-000000000000'))
                and d.expire_at < ripresa.max_ts()
              order by d.expire_at, d.task_id limit 1);
  if v_first > coalesce(v_c.settled_fence, '-infinity')
     and coalesce(v_c.published_fence, '-infinity') > coalesce(v_c.settled_fence, '-infinity') then
    v_first := null;
  end if;
  return least(
    v_first,
    (select d.recheck_at from ripresa.retention_deferred as d order by d.recheck_at, d.task_id limit 1),
    case when ripresa.retention_fallback(p_now) and (ripresa.retention_retiring()).id is not null then p_now end,
    (select k.expires_at from ripresa.idempotency_keys as k
     where k.expires_at is not null order by k.expires_at, k.queue, k.key limit 1),
    ripresa.retention_workers_next());
end $$;

-- The fence's settlement (B, "The horizon"), which tick_seal runs with the barrier's result: by
-- compare-and-set on the mark, the cursor's row taken without waiting (rule c). Passed: the settled
-- fence becomes the published one; waiting with a horizon taken: the horizon recorded, so the next
-- tick resumes at the xid step. Returns {"settled", "waiting_for"}.
create function ripresa.retention_settle(p_mark xid8, p_horizon xid8, p_passed boolean, p_waiting jsonb)
returns jsonb
language plpgsql
as $$
begin
  if (select c.one from ripresa.retention_cursor as c for update skip locked) is null then
    return jsonb_build_object('settled', false, 'waiting_for', null, 'locked', true);
  end if;
  if p_passed then
    update ripresa.retention_cursor as c
    set settled_fence = c.published_fence, horizon = coalesce(c.horizon, p_horizon)
    where c.mark = p_mark and c.published_fence > coalesce(c.settled_fence, '-infinity');
    return jsonb_build_object('settled', found, 'waiting_for', null);
  end if;
  if p_horizon is not null then
    update ripresa.retention_cursor as c set horizon = p_horizon where c.mark = p_mark and c.horizon is null;
  end if;
  return jsonb_build_object('settled', false, 'waiting_for', p_waiting);
end $$;

-- What a barrier waits for now (for operators: maintenance_lag, history_status, `ripresa doctor`),
-- read as xact_barrier reads it (855: step 2's snapshots at or before p_mark while no horizon is
-- recorded, else step 4's xids older than p_horizon, then prepared transactions; p_xids false: the
-- snapshot step alone, the detach's) but taking nothing and writing nothing. {"step" (snapshots or
-- xids), "pid", "backend_type", "xact_age_ms", "xmin_age", "xid_age"}, or {"step", "pid": null,
-- "prepared", "xid_age"} for a prepared transaction; pid null when nothing holds it now (the next
-- call passes). backend_type and xact_age_ms are null where pg_stat_activity hides them: another
-- role's backend, the owner without pg_read_all_stats. Reads this database's backends by its oid,
-- never through pg_database.
create function ripresa.barrier_holder(p_mark xid8, p_horizon xid8, p_xids boolean) returns jsonb
language plpgsql volatile
as $$
declare
  v_db oid := ripresa.database_oid();
  v_a record;
  v_p record;
  v_out jsonb := jsonb_build_object('step', case when p_horizon is null then 'snapshots' else 'xids' end);
begin
  perform pg_stat_clear_snapshot();
  if p_horizon is null then
    select a.pid, a.backend_type, a.xact_start, a.backend_xmin, a.backend_xid into v_a
    from pg_stat_get_activity(null::integer) as a
    where a.datid = v_db and a.pid <> pg_backend_pid()
      and a.backend_xmin is not null and age(a.backend_xmin) >= age(xid(p_mark))
      and a.backend_type is distinct from 'autovacuum worker'
    order by age(a.backend_xmin) desc, a.pid
    limit 1;
  else
    select a.pid, a.backend_type, a.xact_start, a.backend_xmin, a.backend_xid into v_a
    from pg_stat_get_activity(null::integer) as a
    where a.datid = v_db and a.pid <> pg_backend_pid()
      and a.backend_xid is not null and age(a.backend_xid) > age(xid(p_horizon))
      and a.backend_type is distinct from 'autovacuum worker'
    order by age(a.backend_xid) desc, a.pid
    limit 1;
  end if;
  if v_a.pid is not null then
    return v_out || jsonb_build_object('pid', v_a.pid, 'backend_type', v_a.backend_type,
      'xact_age_ms', case when v_a.xact_start is not null then ripresa.ms_between(v_a.xact_start, clock_timestamp()) end,
      'xmin_age', age(v_a.backend_xmin), 'xid_age', age(v_a.backend_xid));
  end if;
  if p_horizon is not null and p_xids then
    select p.gid, p.transaction into v_p
    from pg_prepared_xact() as p
    where p.dbid = v_db and age(p.transaction) > age(xid(p_horizon))
    order by age(p.transaction) desc, p.gid
    limit 1;
    if found then
      return v_out || jsonb_build_object('pid', null, 'prepared', v_p.gid, 'xid_age', age(v_p.transaction));
    end if;
  end if;
  return v_out || jsonb_build_object('pid', null);
end $$;

-- A held fence: with a publication waiting to settle, its time and age (p_now, the database clock)
-- and what the seal's barrier waits for now (barrier_holder, against the cursor's mark and
-- horizon): {"published_at", "age_ms", ...barrier_holder's}. Null when no publication waits.
create function ripresa.retention_fence_holder(p_now timestamptz) returns jsonb
language plpgsql volatile
as $$
declare
  v_c record;
begin
  select c.published_fence, c.settled_fence, c.mark, c.horizon into v_c from ripresa.retention_cursor as c;
  if v_c.mark is null or v_c.published_fence is null
     or v_c.published_fence <= coalesce(v_c.settled_fence, '-infinity') then
    return null;
  end if;
  return jsonb_build_object('published_at', ripresa.iso(v_c.published_fence),
    'age_ms', ripresa.ms_between(v_c.published_fence, p_now))
    || ripresa.barrier_holder(v_c.mark, v_c.horizon, true);
end $$;

-- The held fence as maintenance_lag's retention item says it (940): '' when none is held.
create function ripresa.retention_fence_text(p_now timestamptz) returns text
language plpgsql volatile
as $$
declare
  h jsonb := ripresa.retention_fence_holder(p_now);
begin
  if h is null then
    return '';
  end if;
  return format('; held by the retention fence published at %s (%s ms ago), which waits for %s',
    h ->> 'published_at', h ->> 'age_ms',
    case when h ? 'prepared' then format('prepared transaction %s (xid age %s)', h ->> 'prepared', h ->> 'xid_age')
         when h ->> 'pid' is null then 'nothing now: the next tick settles it'
         else format('backend pid %s (%s, transaction %s, %s %s xids old)', h ->> 'pid',
                coalesce(h ->> 'backend_type', 'type not visible without pg_read_all_stats'),
                coalesce((h ->> 'xact_age_ms') || ' ms old', 'age not visible'),
                case when h ->> 'step' = 'snapshots' then 'its snapshot' else 'its xid' end,
                coalesce(case when h ->> 'step' = 'snapshots' then h ->> 'xmin_age' else h ->> 'xid_age' end, '?'))
    end);
end $$;

create function ripresa.tick_retention(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
set plan_cache_mode = force_generic_plan
as $$
declare
  v_run ripresa.tick_run := ripresa.tick_start(4, 'retention', p_subxacts, false, p_now, '{"deleted": 0, "history": 0}');
  v_c ripresa.retention_cursor;
  -- Rows touched this call (rule f): each candidate counts retention_unit_rows(), each row of
  -- history one, and each cursor batch one for the cursor.
  v_room int := ripresa.tick_batch_size();
  v_ids uuid[];
  v_items ripresa.tick_item[];
  v_at timestamptz;
  v_id uuid;
  v_first timestamptz;
  v_limit timestamptz;
  v_history int;
  v_moved boolean := false;
  v_published boolean := false;
  v_b ripresa.history_buckets;
  v_emptied int := 0;
  v_seek bigint;
  v_deferred timestamptz;
  v_touched boolean := false;
  v_retiring boolean := false;
  v_keys int := 0;
  v_keys_next timestamptz;
  v_workers int := 0;
  v_workers_next timestamptz;
begin
  if not ripresa.tick_lock(4) then
    return ripresa.tick_skipped(ripresa.retention_next_due(p_now));
  end if;
  select * into v_c from ripresa.retention_cursor as c;
  v_at := coalesce(v_c.cursor_expire_at, '-infinity');
  v_id := coalesce(v_c.cursor_id, '00000000-0000-0000-0000-000000000000');
  -- One probe: the first due row past the cursor, which an idle pass reads alone.
  v_first := (select d.expire_at from ripresa.retention_due as d
              where (d.expire_at, d.task_id) > (v_at, v_id) and d.expire_at < ripresa.max_ts()
              order by d.expire_at, d.task_id limit 1);
  -- The publication: a due row past the settled fence, and none pending.
  if v_first <= p_now and v_first > coalesce(v_c.settled_fence, '-infinity')
     and coalesce(v_c.published_fence, '-infinity') <= coalesce(v_c.settled_fence, '-infinity') then
    update ripresa.retention_cursor as c
    set published_fence = p_now, mark = pg_current_xact_id(), horizon = null, signal = nextval('ripresa.retention_signal')
    where c.one;
    v_published := true;
  end if;

  -- 1. The deferrals due, oldest first: one probe of the oldest, which an idle pass reads alone.
  v_deferred := (select d.recheck_at from ripresa.retention_deferred as d order by d.recheck_at, d.task_id limit 1);
  if v_deferred <= p_now then
    v_ids := array(select d.task_id from ripresa.retention_deferred as d where d.recheck_at <= p_now
                   order by d.recheck_at, d.task_id limit 50);
    v_run := ripresa.retention_finished_batch(v_run, v_ids,
      ripresa.tick_batch_size() - ripresa.retention_unit_rows() * cardinality(v_ids));
    v_touched := true;
  end if;

  -- 2. The cursor, up to the settled fence: batches of 50 within one batch's rows each (rule f),
  -- while the call's time and scopes last; the first always runs.
  v_limit := least(p_now, coalesce(v_c.settled_fence, '-infinity'));
  if v_first <= v_limit then
    loop
      exit when v_run.more;
      if v_moved and clock_timestamp() >= p_budget_end then
        v_run.more := true;
        exit;
      end if;
      v_items := array(
        select row(d.expire_at, d.task_id, null)::ripresa.tick_item from ripresa.retention_due as d
        where (d.expire_at, d.task_id) > (v_at, v_id) and d.expire_at <= v_limit and d.expire_at < ripresa.max_ts()
        order by d.expire_at, d.task_id limit 50);
      exit when cardinality(v_items) = 0;
      v_room := ripresa.tick_batch_size() - ripresa.retention_unit_rows() * cardinality(v_items) - 1;
      -- A task with a deferral is the deferrals' (set aside, or registered by its transition): the
      -- cursor passes over it, each probed by its key.
      v_run := ripresa.retention_finished_batch(v_run, array(
        select i.id from unnest(v_items) as i
        where (select d.task_id from ripresa.retention_deferred as d where d.task_id = i.id) is null), v_room);
      v_at := (v_items[cardinality(v_items)]).due;
      v_id := (v_items[cardinality(v_items)]).id;
      v_moved := true;
      v_run.oldest := least(v_run.oldest, (v_items[1]).due);
      exit when cardinality(v_items) < 50;
    end loop;
    if v_moved then
      update ripresa.retention_cursor as c set cursor_expire_at = v_at, cursor_id = v_id where c.one;
      v_touched := true;
      v_first := (select d.expire_at from ripresa.retention_due as d
                  where (d.expire_at, d.task_id) > (v_at, v_id) and d.expire_at < ripresa.max_ts()
                  order by d.expire_at, d.task_id limit 1);
    end if;
  end if;

  -- 3. Without a maintainer, the retiring buckets emptied row by row, oldest first: each bucket's
  -- row taken without waiting, a batch of its tasks by id from empty_after; a bucket a batch finds
  -- empty is marked emptied and the next one looked at, so empty buckets cost a seek each (at most
  -- the cap's), and the first bucket with rows takes the call's one batch.
  -- One seek of the retiring buckets, which an idle pass reads alone (the index is usually empty).
  v_b := ripresa.retention_retiring();
  if v_b.id is not null and ripresa.retention_fallback(p_now) then
    v_retiring := true;
  end if;
  if v_retiring and not v_run.more and not (v_moved and clock_timestamp() >= p_budget_end) then
    v_seek := 0;
    loop
      select b.* into v_b from ripresa.history_buckets as b
      where b.state = 'retiring' and b.id > v_seek order by b.id limit 1;
      if not found then
        v_retiring := false;
        exit;
      end if;
      v_seek := v_b.id;
      continue when (select b.id from ripresa.history_buckets as b where b.id = v_b.id for update skip locked) is null;
      v_ids := array(select f.id from ripresa.finished as f
                     where f.bucket_at >= v_b.lo and f.bucket_at < v_b.hi
                       and f.id > coalesce(v_b.empty_after, '00000000-0000-0000-0000-000000000000')
                     order by f.id limit 50);
      if cardinality(v_ids) = 0 then
        update ripresa.history_buckets as b set state = 'emptied' where b.id = v_b.id and b.state = 'retiring';
        v_emptied := v_emptied + 1;
        continue;
      end if;
      v_run := ripresa.retention_finished_batch(v_run, array(
        select i from unnest(v_ids) as i
        where (select d.task_id from ripresa.retention_deferred as d where d.task_id = i) is null),
        ripresa.tick_batch_size() - ripresa.retention_unit_rows() * cardinality(v_ids) - 1);
      update ripresa.history_buckets as b set empty_after = v_ids[cardinality(v_ids)] where b.id = v_b.id;
      v_touched := true;
      exit;
    end loop;
  end if;

  -- Reservations whose task is gone and whose time ran out, at most one batch a call, in expiry
  -- order and taken without waiting: a producer holding one keeps it until a later pass. One that
  -- saturated to max_ts() runs out at the bound, as a lease does (contract section 4). The oldest
  -- expiry, one probe, says whether any is due and, when none is, is the report's. The task is
  -- gone from every place (E17): live, a bucket's partition or the overflow table.
  v_keys_next := (select k.expires_at from ripresa.idempotency_keys as k
                  where k.expires_at is not null order by k.expires_at, k.queue, k.key limit 1);
  if v_keys_next <= p_now then
    delete from ripresa.idempotency_keys as k
    where k.ctid = any (array(
      select k2.ctid from ripresa.idempotency_keys as k2
      where k2.expires_at <= p_now
        and (select t.id from ripresa.tasks as t where t.id = k2.task_id) is null
        and (select f.id from ripresa.finished as f where f.id = k2.task_id) is null
        and (select f.id from ripresa.finished_overflow as f where f.id = k2.task_id) is null
      order by k2.expires_at, k2.queue, k2.key
      limit 500
      for update skip locked));
    get diagnostics v_keys = row_count;
    if v_keys = 500 then
      v_run.more := true;
    end if;
    v_keys_next := (select k.expires_at from ripresa.idempotency_keys as k
                    where k.expires_at is not null order by k.expires_at, k.queue, k.key limit 1);
  end if;

  -- Worker registrations not seen for retention_worker_ms(), at most one batch a call (rule f), the
  -- oldest first by workers_seen and taken without waiting, then deleted by key (rule g) only while
  -- the row, as its lock returns it, is still that old: a heartbeat that committed since the read
  -- moved last_seen_at, and one that waits on the lock finds the row gone and registers again.
  v_workers_next := ripresa.retention_workers_next();
  -- Due strictly after the week, as the delete's own test has it.
  if v_workers_next < p_now then
    delete from ripresa.workers as w
    where w.id = any (array(
        select w2.id from ripresa.workers as w2
        where w2.last_seen_at < ripresa.add_ms_saturating(p_now, -ripresa.retention_worker_ms())
        order by w2.last_seen_at, w2.id
        limit 500
        for update skip locked))
      and w.last_seen_at < ripresa.add_ms_saturating(p_now, -ripresa.retention_worker_ms());
    get diagnostics v_workers = row_count;
    if v_workers = 500 then
      v_run.more := true;
    end if;
    v_workers_next := ripresa.retention_workers_next();
  end if;

  -- The next due time from what the pass read (retention_next_due's terms, without reading them
  -- again): the first due row past the cursor, unless it lies past the settled fence while a
  -- publication waits for the seal; the oldest deferral, probed again only when the pass wrote
  -- deferrals; a retiring bucket left to empty.
  if v_first > coalesce(v_c.settled_fence, '-infinity')
     and (v_published or coalesce(v_c.published_fence, '-infinity') > coalesce(v_c.settled_fence, '-infinity')) then
    v_first := null;
  end if;
  if v_touched then
    v_deferred := (select d.recheck_at from ripresa.retention_deferred as d order by d.recheck_at, d.task_id limit 1);
  end if;
  return ripresa.tick_report(v_run,
    least(case when v_run.more or v_retiring then p_now end, v_first, v_deferred, v_keys_next, v_workers_next),
    jsonb_build_object('keys_expired', v_keys, 'workers_deleted', v_workers,
      'reservation_locked', coalesce((v_run.extra ->> 'reservation_locked')::int, 0),
      'kept', coalesce((v_run.extra ->> 'kept')::int, 0),
      'fence_published', v_published, 'emptied', v_emptied));
end $$;
