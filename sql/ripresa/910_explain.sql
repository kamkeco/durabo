-- Observability (E18), round 2: ripresa_v1.explain(task), one verdict on why a task is where it is
-- and what happens next (contract "Observability (E18)"; design docs/design/observability.md 2.5).
--
-- The verdict is read from the task's row (its state, entered_by and entered_at, deadlines, lease
-- and cancellation) and its current attempt (the one of tasks.epoch), never from a surviving
-- checkpoint, in the order the engine itself will act: first what tick or the next claim does
-- (a passed deadline; for a running task tick's own precedence, 410_tick_running.sql), then how the
-- task entered its state (entered_by), then whether anything can take it now (a ready task's
-- paused queue, its limit's free slot, a live serving worker, what is ahead of it). It reads what
-- task_detail reads, through the same helpers (932_reads_task_detail.sql), but the task's audit and
-- sleep, which it reads by their own helpers below (its current audit row; its current attempt's
-- sleep), and five bounded probes: the queue's live registrations (to 1,000), its limit's free
-- slot and slots in use (to 1,000), the tasks ahead in tasks_ready (to 1,000), the open children
-- (to 1,000) and one job's due head. No value: no payload, header, result or checkpoint value; of
-- an error its type, its value-free fields and its message cut at 500 characters, and of the
-- fields a reason names (a deadline, a cascade's reason) only the engine's own words.

-- The engine's names for a deadline (200_claim.sql, 410_tick_running.sql, 420_tick_deadlines.sql)
-- and for a cascade's reason (520_children.sql): the field's text when it is one of them, else
-- null, which explain reports as unknown. Whatever else an error holds there (a worker's fail or
-- quarantine writes any JSON, 64 KiB at most) stays out of the facts and the message.
create function ripresa.explain_word(p_value jsonb, p_words text[]) returns text
language sql immutable
as $$
  select case when jsonb_typeof(p_value) = 'string' then
    case when p_value #>> '{}' = any (p_words) then p_value #>> '{}' end end
$$;

-- The task's current administrative event, {"at", "actor", "on_behalf_of", "action"}, or null:
-- the audit row tasks.audit_id names, which the last cancel or resume wrote with the row under the
-- task's row lock (950_admin.sql), one entry of the audit's primary key however many rows the task
-- has (review B2). Never an order of the audit's rows: their at is the calling statement's start,
-- which a call that waited for the lock has from before the transition it then follows, and their
-- ids tie within a millisecond. The row lock orders the transitions, and the pointer is the last
-- one's, in the same snapshot as the task's row. A row gone from the audit (or none) is null.
-- The read is the id alone behind a materialized one-row CTE, and only then the task check (the
-- pointer is always the task's own: it is its guard, not its access path). With both in one
-- WHERE, a generic plan's estimates for id and task_id tie at one row, and after ANALYZE of a
-- skewed audit (one task a quarter of it) the planner took audit_task and filtered by id: every
-- row of the task (review B2 round 3, 5,001 entries). The CTE's fence keeps task_id out of it.
create function ripresa.explain_audit(p_audit_id uuid, p_task_id uuid) returns jsonb
language sql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
  with a as materialized (
    select a.at, a.actor, a.on_behalf_of, a.action, a.task_id from ripresa.audit as a where a.id = p_audit_id
  )
  select jsonb_build_object('at', ripresa.iso(a.at), 'actor', a.actor, 'on_behalf_of', a.on_behalf_of, 'action', a.action)
  from a where a.task_id = p_task_id
$$;

-- The sleep a scheduled task is in (review S1), {"name", "seq"}, or null when it can't be told: the
-- checkpoint the current attempt's sleep wrote (epoch p_epoch, kind sleep), when its wake_at is the
-- task's run_at, never another attempt's surviving checkpoint (task_detail's sleep is the highest
-- seq). A sleep ends its attempt, so it is the last checkpoint its epoch writes, nearly always the
-- task's highest seq, but an earlier attempt's can sit above it: the read walks the task's
-- checkpoints down from the highest seq by primary key, 1,000 at most, and stops at the first of
-- the epoch's sleeps. A replayed sleep (its checkpoint an earlier attempt's: the epoch wrote none)
-- or one beyond the walk is null, and the verdict says the step is unknown. At most 1,001 entries.
create function ripresa.explain_sleep(p_task_id uuid, p_epoch bigint, p_wake_at timestamptz) returns jsonb
language plpgsql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
declare
  c record;
begin
  -- Without the value: a step's may be large, and only the match's wake_at is read.
  for c in select x.seq, x.kind, x.name, x.epoch from ripresa.checkpoints as x where x.task_id = p_task_id
           order by x.seq desc limit 1000 loop
    if c.epoch = p_epoch and c.kind = 'sleep' then
      if (select x.value ->> 'wake_at' from ripresa.checkpoints as x where x.task_id = p_task_id and x.seq = c.seq)
         is distinct from ripresa.iso(p_wake_at) then
        return null;
      end if;
      return jsonb_build_object('name', c.name, 'seq', c.seq);
    end if;
  end loop;
  return null;
end $$;

-- What a live registration is: seen within 30 s, as ready_versions' and worker_health's default.
create function ripresa.explain_live_ms() returns int
language sql immutable
as $$ select 30000 $$;

-- One of tick's jobs' due head, as maintenance_lag() probes it (940_reads_health.sql), for the
-- reasons whose next step is that job's: {"job", "due_at", "lag_ms", "capped"}, due_at and lag_ms
-- null when nothing is due. promote, deadlines and waits read an index head (one entry); running
-- reads the running set as maintenance_lag does, but to 1,000 tasks (two entries each, its lease
-- by its id), capped beyond them, so explain stays within its budget beside task_detail's reads.
-- The flow job has no due head (its admissions are a backstop with no time of their own): it has
-- no branch, and held.limit_removed says how long the task has waited instead.
create function ripresa.explain_lag(p_job text, p_now timestamptz) returns jsonb
language plpgsql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
declare
  v_at timestamptz;
  v_read int := 0;
begin
  if p_job = 'promote' then
    select t.run_at into v_at from ripresa.tasks as t
    where t.state = 'scheduled' order by t.run_at, t.id limit 1;
  elsif p_job = 'deadlines' then
    select least(t.start_deadline_at, t.total_deadline_at) into v_at from ripresa.tasks as t
    where t.state in ('scheduled', 'ready', 'held', 'waiting')
      and (t.start_deadline_at is not null or t.total_deadline_at is not null)
    order by least(t.start_deadline_at, t.total_deadline_at), t.id limit 1;
  elsif p_job = 'waits' then
    select w.deadline_at into v_at from ripresa.waits as w
    where w.deadline_at is not null order by w.deadline_at, w.task_id limit 1;
  elsif p_job = 'running' then
    select min(x.at), count(*) into v_at, v_read
    from (select (select l.expires_at from ripresa.leases as l where l.task_id = t.id) as at
          from ripresa.tasks as t where t.state = 'running' limit 1001) as x;
  end if;
  if v_at > p_now then
    v_at := null;
  end if;
  return jsonb_build_object('job', p_job, 'due_at', ripresa.iso(v_at), 'lag_ms', ripresa.ms_between(v_at, p_now),
    'capped', v_read > 1000);
end $$;

-- A ready task's concurrency limit with no free slot for it, or null: the queue's own limit, then
-- its key's, as the claim takes them (755_flow_claim.sql, flow_claim). A limit has a slot for the
-- task when the task already holds one of it (flow_held, by flow_slots_task) or a token is free
-- (flow_free, one entry: is there one); a key's limit the claim has yet to make has room. Returns
-- {"limit", "key", "max_running", "in_use"}, in_use counted to 1,000. At most about 2,012 entries.
create function ripresa.explain_full_limit(p_task_id uuid, p_queue text, p_key text, p_held boolean)
returns jsonb
language plpgsql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
declare
  v_own boolean;
  v_per_key boolean;
  k record;
begin
  select q.max_running is not null, q.max_running_per_key is not null into v_own, v_per_key
  from ripresa.queues as q where q.name = p_queue;
  for k in select f.id, f.key, f.max_running from ripresa.flow_keys as f
           where v_own and f.queue = p_queue and f.key is null
           union all
           select f.id, f.key, f.max_running from ripresa.flow_keys as f
           where v_per_key and p_key is not null and f.queue = p_queue and f.key = p_key loop
    continue when p_held and exists (select 1 from ripresa.flow_slots as s where s.task_id = p_task_id and s.key_id = k.id);
    continue when exists (select 1 from ripresa.flow_free as f where f.key_id = k.id);
    return jsonb_build_object('limit', case when k.key is null then 'queue' else 'key' end, 'key', k.key,
      'max_running', k.max_running,
      'in_use', ripresa.cli_bounded((select count(*) from (select 1 from ripresa.flow_slots as s where s.key_id = k.id limit 1001) as x)));
  end loop;
  return null;
end $$;

-- The rate bucket a held task's held_by names (E09, contract "Rate limits"; a bucket's id is from
-- flow_keys' sequence, never a flow_keys row: 780_flow_rates.sql), or no row when it names none:
-- o_limit 'queue' (its own bucket, key '') or 'key', o_key the key or NULL, o_named whether the
-- queue's settings still set its rate (false: removed, the bucket waiting for the flow job to
-- retire it and release its tasks), and for a named one its settings as a claim reads them (interval
-- 1,000 ms and burst the limit by default), its tokens now and when the first shard without one
-- gets one (flow_rate_state; NULL with a token now), o_due shard 0's held_due (when the flow job's
-- next admission of its held tasks is due) and its held tasks read to 1,001. Shard 0 by
-- (id, shard), the queue's row, at most 8 shards by the primary key and the held tasks: at most
-- 1,011 entries.
create function ripresa.explain_rate(p_held_by bigint, p_now timestamptz,
  out o_limit text, out o_key text, out o_named boolean, out o_rate_limit int, out o_interval_ms int,
  out o_burst int, out o_tokens int, out o_next timestamptz, out o_due timestamptz, out o_held bigint)
returns setof record
language plpgsql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
declare
  b record;
  q ripresa.queues;
begin
  select r.queue, r.key, r.held_due into b from ripresa.flow_rates as r where r.id = p_held_by and r.shard = 0;
  if not found then
    return;
  end if;
  o_limit := case when b.key = '' then 'queue' else 'key' end;
  o_key := nullif(b.key, '');
  select * into q from ripresa.queues as x where x.name = b.queue;
  if b.key = '' then
    o_rate_limit := q.rate_limit;
    o_interval_ms := q.rate_interval_ms;
    o_burst := q.rate_burst;
  else
    o_rate_limit := q.rate_limit_per_key;
    o_interval_ms := q.rate_interval_ms_per_key;
    o_burst := q.rate_burst_per_key;
  end if;
  o_named := o_rate_limit is not null;
  if o_named then
    o_interval_ms := coalesce(o_interval_ms, 1000);
    o_burst := coalesce(o_burst, o_rate_limit);
    select s.tokens, s.next_token_at into o_tokens, o_next
    from ripresa.flow_rate_state(b.queue, b.key, o_rate_limit, o_interval_ms, o_burst, p_now) as s;
    o_due := b.held_due;
    select count(*) into o_held from (
      select 1 from ripresa.tasks as h where h.state = 'held' and h.held_by = p_held_by limit 1001) as x;
  end if;
  return next;
end $$;

-- The live, non-draining registrations of a queue among the first 1,000 live ones in workers_seen
-- (newest heartbeat first): {"scanned" (entries read), "live_workers" (of the queue, not
-- draining), "serving" (of those, registering (task, version)), "versions" (the versions of the
-- task the others register, up to 10)}. Reaching 1,000 entries proves no absence: the caller says
-- ready.worker_unknown. Draining workers serve nothing, as ready_versions has it.
create function ripresa.explain_workers(p_queue text, p_task text, p_version int, p_now timestamptz)
returns jsonb
language plpgsql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
declare
  v_since timestamptz := p_now - ripresa.explain_live_ms() * interval '1 millisecond';
  v_scanned int := 0;
  v_live int := 0;
  v_serving int := 0;
  v_versions int[] := '{}';
  w record;
  v_v int;
begin
  for w in select x.queues, x.capabilities, x.draining from ripresa.workers as x where x.last_seen_at >= v_since
           order by x.last_seen_at desc, x.id desc limit 1000 loop
    v_scanned := v_scanned + 1;
    continue when w.draining or not (p_queue = any (w.queues));
    v_live := v_live + 1;
    if exists (select 1 from jsonb_array_elements(w.capabilities) as c (cap)
               where c.cap ->> 'task' = p_task and c.cap ->> 'version' = p_version::text) then
      v_serving := v_serving + 1;
    elsif cardinality(v_versions) < 10 then
      for v_v in select (c.cap ->> 'version')::int from jsonb_array_elements(w.capabilities) as c (cap)
                 where c.cap ->> 'task' = p_task loop
        if cardinality(v_versions) < 10 and not (v_v = any (v_versions)) then
          v_versions := v_versions || v_v;
        end if;
      end loop;
    end if;
  end loop;
  return jsonb_build_object('scanned', v_scanned, 'live_workers', v_live, 'serving', v_serving, 'versions', to_jsonb(v_versions));
end $$;

-- An error's value-free fields (design 2.5): its type, the fields that name a place in the history
-- or the engine (seq, kind, name; job, sqlstate), each only as a number or as text cut to 255
-- characters, and its message cut at 500. Whatever else an error holds is left out.
create function ripresa.explain_error(p_error jsonb) returns jsonb
language sql immutable
as $$
  select jsonb_strip_nulls(jsonb_build_object(
    'error_type', left(p_error ->> 'type', 255),
    'seq', case when jsonb_typeof(p_error -> 'seq') = 'number' then p_error -> 'seq' end,
    'kind', case when jsonb_typeof(p_error -> 'kind') = 'string' then left(p_error ->> 'kind', 255) end,
    'name', case when jsonb_typeof(p_error -> 'name') = 'string' then left(p_error ->> 'name', 255) end,
    'job', case when jsonb_typeof(p_error -> 'job') = 'string' then left(p_error ->> 'job', 255) end,
    'sqlstate', case when jsonb_typeof(p_error -> 'sqlstate') = 'string' then left(p_error ->> 'sqlstate', 5) end,
    'error_message', left(p_error ->> 'message', 500)))
$$;

-- The verdict on one task: {"task_id", "state", "reason", "since", "facts", "next": {"at", "what",
-- "actions"}, "message"}, or NULL for an unknown task (or one retention deleted). reason is one of
-- design 2.5's codes, <state>.<cause>, covered by docs/versioning.md like a metric name; since is
-- entered_at; facts holds what the reason rests on, by name; next says when and what happens on its
-- own (what: fail, promote, claim, park, admit, cancel, recover, quarantine, retry, timeout, wake,
-- run, expire, nothing) and what an operator can do (actions: resume, cancel, resume_queue,
-- raise_limit, start_worker, run_tick); message is one English sentence from the rest, which the
-- versioning policy doesn't cover. An observer's read (960_roles.sql). Every probe is bounded: at
-- most about 4,100 entries, a few dozen in practice, within ripresa.cli_scan_rows().
--
-- A place left for later reasons: E22's engine adds its own waits in waiting's branch, before the
-- reasons that follow them. A held task's rate reasons (held.rate_limit, held.rate_removed: the
-- 1.0 re-audit's G1) read its bucket through explain_rate.
create function ripresa_v1.explain(p_task_id uuid)
returns jsonb
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
set plan_cache_mode = force_generic_plan
as $$
declare
  v_now timestamptz := ripresa.now();
  r record;
  v_by text;
  v_paused boolean;
  v_audit jsonb;
  v_request jsonb;
  v_att jsonb;
  v_err jsonb;
  v_reason text;
  v_facts jsonb := '{}';
  v_at timestamptz;
  v_what text;
  v_actions text[] := '{}';
  v_msg text;
  v_dl text;
  v_dl_at timestamptz;
  v_lease timestamptz;
  v_x jsonb;
  v_n bigint;
  v_word text;
  v_h record;
  v_t ripresa.tasks;
  v_rate record;
  v_bucket bigint := 0;
  v_from bigint;
begin
  -- The row without its values: no payload, headers or result. Over both places (E17, P1, Read), as
  -- task_detail reads it (932_reads_task_detail.sql): the live row first, else the finished one
  -- (ripresa.history_read), whose audit pointer moved with it, and the bucket and history_from its
  -- attempts are read through.
  select t.id, t.queue, t.task, t.state, t.handler_version, t.run_at, t.epoch, t.failures, t.max_attempts,
         t.losses, t.max_losses, t.run, t.entered_by, t.entered_at, t.worker_id, t.cancel_requested,
         t.cancel_requested_at, t.cancel_lease_ms, t.error, t.finished_at, t.expire_at, t.start_deadline_at,
         t.total_deadline_at, t.attempt_deadline_at, t.progress_at, t.progress_ms, t.parent_id, t.flow_key,
         t.flow_held, t.held_by, t.claim_rank, t.deleting, t.audit_id
  into r from ripresa.tasks as t where t.id = p_task_id;
  if not found then
    select h.o_task, h.o_bucket, h.o_from into v_h from ripresa.history_read(p_task_id) as h;
    if v_h.o_task is null then
      return null;
    end if;
    v_t := v_h.o_task;
    v_bucket := v_h.o_bucket;
    v_from := v_h.o_from;
    select t.id, t.queue, t.task, t.state, t.handler_version, t.run_at, t.epoch, t.failures, t.max_attempts,
           t.losses, t.max_losses, t.run, t.entered_by, t.entered_at, t.worker_id, t.cancel_requested,
           t.cancel_requested_at, t.cancel_lease_ms, t.error, t.finished_at, t.expire_at, t.start_deadline_at,
           t.total_deadline_at, t.attempt_deadline_at, t.progress_at, t.progress_ms, t.parent_id, t.flow_key,
           t.flow_held, t.held_by, t.claim_rank, t.deleting, t.audit_id
    into r from (select (v_t).*) as t;
  end if;
  v_by := ripresa.entered_name(r.entered_by);
  v_paused := coalesce(ripresa.cli_detail_paused(r.queue), false);
  -- The task's current administrative event, and the cancellation request it is: a cancel is
  -- audited at the request, a repeated request becomes the current event, and only a resume (an
  -- event too) ends the cancellation's cycle, so a cancel that isn't the current event is a past
  -- cycle's, never the current one's.
  v_audit := ripresa.explain_audit(r.audit_id, r.id);
  if v_audit ->> 'action' = 'cancel' then
    v_request := v_audit;
  end if;
  -- The current attempt, the one of tasks.epoch: the newest task_detail reads, when it is that one.
  if r.epoch > 0 then
    v_att := ripresa.cli_detail_attempts(r.id, v_bucket, v_from) -> 0;
    if (v_att ->> 'epoch')::bigint is distinct from r.epoch then
      v_att := null;
    end if;
  end if;
  -- A start or total deadline passed, for a task that isn't running: the total one first, as the
  -- claim and the deadlines job name it.
  if r.total_deadline_at <= v_now then
    v_dl := 'total'; v_dl_at := r.total_deadline_at;
  elsif r.start_deadline_at <= v_now then
    v_dl := 'start'; v_dl_at := r.start_deadline_at;
  end if;

  if r.state = 'scheduled' then
    v_at := r.run_at;
    v_what := 'promote';
    v_actions := array['cancel'];
    if v_dl is not null then
      v_reason := 'scheduled.past_deadline';
      v_facts := jsonb_build_object('deadline', v_dl, 'at', ripresa.iso(v_dl_at), 'lag', ripresa.explain_lag('deadlines', v_now));
      v_at := v_dl_at; v_what := 'fail'; v_actions := array['run_tick', 'cancel'];
      v_msg := format('Its %s deadline passed at %s: tick''s deadlines job fails it.', v_dl, ripresa.iso(v_dl_at));
    elsif r.run_at <= v_now then
      v_reason := 'scheduled.overdue';
      v_facts := jsonb_build_object('due_at', ripresa.iso(r.run_at), 'lag', ripresa.explain_lag('promote', v_now));
      v_actions := array['run_tick'];
      v_msg := format('It was due at %s: only tick''s promotion is missing.', ripresa.iso(r.run_at));
    elsif v_by = 'failed' then
      v_reason := 'scheduled.retry';
      v_facts := jsonb_build_object('retry_at', ripresa.iso(r.run_at), 'attempt', r.epoch, 'failures', r.failures,
        'max_attempts', r.max_attempts, 'outcome', v_att ->> 'outcome', 'error_type', v_att ->> 'error_type',
        'error_message', v_att ->> 'error_message');
      v_what := 'retry';
      v_msg := format('Attempt %s failed (%s of %s attempts used): it retries at %s.', r.epoch, r.failures, r.max_attempts, ripresa.iso(r.run_at));
    elsif v_by = 'lost' then
      v_reason := 'scheduled.recovery';
      v_facts := jsonb_build_object('retry_at', ripresa.iso(r.run_at), 'attempt', r.epoch, 'losses', r.losses,
        'max_losses', r.max_losses, 'outcome', v_att ->> 'outcome');
      v_what := 'recover';
      v_msg := format('Attempt %s lost its lease (%s of %s losses): its recovery retry is at %s.', r.epoch, r.losses, r.max_losses, ripresa.iso(r.run_at));
    elsif v_by = 'suspended' then
      -- The wake time is run_at, which the sleep set; the step, the current attempt's sleep, or
      -- null (unknown) when no checkpoint of its own says which.
      v_x := ripresa.explain_sleep(r.id, r.epoch, r.run_at);
      v_reason := 'scheduled.sleep';
      v_facts := jsonb_build_object('step', v_x -> 'name', 'seq', v_x -> 'seq', 'wake_at', ripresa.iso(r.run_at));
      v_msg := format('It sleeps until %s%s.', ripresa.iso(r.run_at),
        case when v_x is null then '; which of its sleeps is unknown' else '' end);
    elsif v_by = 'succeeded' then
      v_reason := 'scheduled.continued';
      v_facts := jsonb_build_object('run', r.run, 'run_at', ripresa.iso(r.run_at));
      v_msg := format('It continued as new into run %s, which starts at %s.', r.run, ripresa.iso(r.run_at));
    elsif v_by = 'create' and r.epoch = 0 then
      v_reason := 'scheduled.delayed';
      v_facts := jsonb_build_object('run_at', ripresa.iso(r.run_at), 'start_deadline_at', ripresa.iso(r.start_deadline_at));
      v_msg := format('It was enqueued to start at %s.', ripresa.iso(r.run_at));
    else
      -- A row from before provenance: every scheduled reason needs it.
      v_reason := 'scheduled.unknown';
      v_facts := jsonb_build_object('run_at', ripresa.iso(r.run_at));
      v_msg := format('It is scheduled for %s; how it got there is unknown.', ripresa.iso(r.run_at));
    end if;

  elsif r.state = 'ready' then
    if v_dl is not null then
      v_reason := 'ready.past_deadline';
      v_facts := jsonb_build_object('deadline', v_dl, 'at', ripresa.iso(v_dl_at));
      v_at := v_dl_at; v_what := 'fail'; v_actions := array['run_tick', 'cancel'];
      v_msg := format('Its %s deadline passed at %s: the next claim fails it, not runs it.', v_dl, ripresa.iso(v_dl_at));
    elsif v_paused then
      v_reason := 'ready.queue_paused';
      v_facts := jsonb_build_object('queue', r.queue);
      v_what := 'nothing'; v_actions := array['resume_queue', 'cancel'];
      v_msg := format('Its queue %s is paused: nothing claims from it.', r.queue);
    else
      v_x := ripresa.explain_full_limit(r.id, r.queue, r.flow_key, r.flow_held);
      if v_x is not null then
        v_reason := 'ready.limit_full';
        v_facts := v_x;
        v_what := 'park'; v_actions := array['raise_limit', 'cancel'];
        v_msg := format('Its %s''s concurrency limit (%s) has no free slot: the next claim parks it as held.',
          v_x ->> 'limit', v_x ->> 'max_running');
      else
        v_x := ripresa.explain_workers(r.queue, r.task, r.handler_version, v_now);
        if (v_x ->> 'serving')::int = 0 and (v_x ->> 'scanned')::int >= 1000 then
          v_reason := 'ready.worker_unknown';
          v_facts := jsonb_build_object('scanned', v_x -> 'scanned', 'capped', true);
          v_what := 'claim'; v_actions := array['start_worker'];
          v_msg := format('None of the first %s live workers registers %s version %s; whether another does is unknown.',
            v_x ->> 'scanned', r.task, r.handler_version);
        elsif (v_x ->> 'serving')::int = 0 then
          v_reason := 'ready.no_worker';
          v_facts := jsonb_build_object('task', r.task, 'version', r.handler_version, 'versions', v_x -> 'versions',
            'live_workers', v_x -> 'live_workers');
          v_what := 'nothing'; v_actions := array['start_worker', 'cancel'];
          v_msg := format('No live worker of queue %s registers %s version %s (%s live workers of the queue).',
            r.queue, r.task, r.handler_version, v_x ->> 'live_workers');
        else
          select count(*) into v_n from (
            select 1 from ripresa.tasks as a
            where a.state = 'ready' and a.queue = r.queue and a.task = r.task and a.handler_version = r.handler_version
              and (a.claim_rank, a.run_at, a.id) < (r.claim_rank, r.run_at, r.id)
            limit 1001) as x;
          v_what := 'claim';
          if v_n > 0 then
            v_reason := 'ready.behind';
            v_facts := jsonb_build_object('ahead', ripresa.cli_bounded(v_n), 'live_workers', v_x -> 'live_workers');
            v_actions := array['start_worker'];
            v_msg := format('%s%s ready tasks of its kind are ahead of it in claim order.',
              least(v_n, 1000), case when v_n > 1000 then ' or more' else '' end);
          else
            v_reason := 'ready.next';
            v_facts := jsonb_build_object('live_workers', v_x -> 'live_workers', 'waiting_ms',
              greatest(0, ripresa.ms_between(r.run_at, v_now)), 'entered_by', v_by);
            v_msg := format('Nothing is ahead of it: the next claim of one of %s serving workers takes it.', v_x ->> 'serving');
          end if;
        end if;
      end if;
    end if;

  elsif r.state = 'held' then
    if v_dl is not null then
      v_reason := 'held.past_deadline';
      v_facts := jsonb_build_object('deadline', v_dl, 'at', ripresa.iso(v_dl_at), 'lag', ripresa.explain_lag('deadlines', v_now));
      v_at := v_dl_at; v_what := 'fail'; v_actions := array['run_tick', 'cancel'];
      v_msg := format('Its %s deadline passed at %s: tick''s deadlines job fails it.', v_dl, ripresa.iso(v_dl_at));
    else
      -- held_by names a slot limit (flow_keys) or a rate bucket (flow_rates), never both (one
      -- sequence), or nothing any more: a removed limit's id, or a retired bucket's late hold.
      v_x := ripresa.cli_detail_flow(r.state, r.held_by);
      if v_x is null then
        select * into v_rate from ripresa.explain_rate(r.held_by, v_now);
      end if;
      if v_x is not null then
        v_reason := 'held.concurrency';
        v_facts := jsonb_build_object('limit', v_x -> 'limit', 'key', v_x -> 'key', 'max_running', v_x -> 'max_running',
          'in_use', v_x -> 'in_use', 'owed', v_x -> 'owed', 'held', v_x -> 'held');
        v_what := 'admit'; v_actions := array['raise_limit', 'cancel'];
        v_msg := format('It waits for a slot of its %s''s concurrency limit (%s): the next slot freed admits it.',
          v_x ->> 'limit', v_x ->> 'max_running');
      elsif v_rate.o_named then
        -- Admitted by tick's flow job when its bucket's next admission is due (held_due), else by the
        -- next token's time; a claim of the queue admits due buckets too (780_flow_rates.sql).
        v_reason := 'held.rate_limit';
        v_facts := jsonb_build_object('limit', v_rate.o_limit, 'key', v_rate.o_key, 'rate_limit', v_rate.o_rate_limit,
          'rate_interval_ms', v_rate.o_interval_ms, 'rate_burst', v_rate.o_burst, 'tokens', v_rate.o_tokens,
          'next_token_at', ripresa.iso(v_rate.o_next), 'held', ripresa.cli_bounded(v_rate.o_held));
        v_at := coalesce(v_rate.o_due, v_rate.o_next); v_what := 'admit'; v_actions := array['raise_limit', 'cancel'];
        v_msg := format('It waits for a token of its %s''s rate limit (%s per %s ms, burst %s): %s.',
          v_rate.o_limit, v_rate.o_rate_limit, v_rate.o_interval_ms, v_rate.o_burst,
          case when v_at is null then 'tick''s flow job admits it when a token is free'
               else 'tick''s flow job admits it at ' || ripresa.iso(v_at) end);
      elsif v_rate.o_limit is not null then
        v_reason := 'held.rate_removed';
        v_facts := jsonb_build_object('limit', v_rate.o_limit, 'key', v_rate.o_key,
          'waiting_ms', greatest(0, ripresa.ms_between(r.entered_at, v_now)));
        v_what := 'admit'; v_actions := array['run_tick'];
        v_msg := format('The rate limit of its %s it waits for was removed: tick''s flow job releases it.', v_rate.o_limit);
      else
        v_reason := 'held.limit_removed';
        v_facts := jsonb_build_object('waiting_ms', greatest(0, ripresa.ms_between(r.entered_at, v_now)));
        v_what := 'admit'; v_actions := array['run_tick'];
        v_msg := case when exists (select 1 from ripresa.flow_removed as x where x.key_id = r.held_by)
          then 'The concurrency limit it waits for was removed: tick''s flow job admits it.'
          else 'The limit it waits for, a concurrency limit or a rate, was removed: tick''s flow job admits it.' end;
      end if;
    end if;

  elsif r.state = 'running' then
    v_lease := ripresa.cli_detail_lease(r.id);
    if v_lease is null or v_lease <= v_now then
      -- tick's precedence with the lease gone (410_tick_running.sql): a pending cancellation, then a
      -- passed total deadline, then the loss, which quarantines when it exhausts max_losses and
      -- fails when its recovery retry would fall at or after the total deadline.
      v_what := case
        when r.cancel_requested then 'cancel'
        when r.total_deadline_at <= v_now then 'fail'
        when r.losses + 1 >= r.max_losses then 'quarantine'
        when ripresa.add_ms_saturating(v_now, ripresa.recovery_delay_ms(r.losses + 1)) >= r.total_deadline_at then 'fail'
        else 'recover' end;
      v_reason := 'running.lease_expired';
      v_facts := jsonb_build_object('worker_id', r.worker_id, 'expired_at', ripresa.iso(v_lease), 'will', v_what,
        'losses', r.losses, 'max_losses', r.max_losses, 'lag', ripresa.explain_lag('running', v_now));
      v_at := coalesce(v_lease, v_now); v_actions := array['run_tick'];
      v_msg := format('Its lease expired at %s: tick will %s it.', coalesce(ripresa.iso(v_lease), 'an unknown time'), v_what);
    elsif ripresa.cancel_due_at(r.cancel_requested, r.cancel_requested_at, r.cancel_lease_ms) <= v_now then
      v_at := ripresa.cancel_due_at(r.cancel_requested, r.cancel_requested_at, r.cancel_lease_ms);
      v_reason := 'running.cancel_due';
      v_facts := jsonb_build_object('requested_at', ripresa.iso(r.cancel_requested_at), 'enforced_at', ripresa.iso(v_at));
      v_what := 'cancel'; v_actions := array['run_tick'];
      v_msg := format('Its cancellation was requested at %s and is due: tick cancels it.', ripresa.iso(r.cancel_requested_at));
    elsif r.total_deadline_at <= v_now or r.attempt_deadline_at <= v_now
          or (r.progress_ms is not null and ripresa.add_ms_saturating(r.progress_at, r.progress_ms) <= v_now) then
      if r.total_deadline_at <= v_now then
        v_dl := 'total'; v_at := r.total_deadline_at;
      elsif r.attempt_deadline_at <= v_now then
        v_dl := 'run'; v_at := r.attempt_deadline_at;
      else
        v_dl := 'progress'; v_at := ripresa.add_ms_saturating(r.progress_at, r.progress_ms);
      end if;
      v_reason := 'running.past_deadline';
      v_facts := jsonb_build_object('deadline', v_dl, 'at', ripresa.iso(v_at), 'lag', ripresa.explain_lag('running', v_now));
      v_what := 'fail'; v_actions := array['run_tick', 'cancel'];
      v_msg := format('Its %s deadline passed at %s: tick fails the attempt.', v_dl, ripresa.iso(v_at));
    elsif r.cancel_requested then
      v_at := ripresa.cancel_due_at(r.cancel_requested, r.cancel_requested_at, r.cancel_lease_ms);
      v_reason := 'running.cancel_requested';
      v_facts := jsonb_build_object('requested_at', ripresa.iso(r.cancel_requested_at), 'enforced_at', ripresa.iso(v_at));
      v_what := 'cancel';
      v_msg := format('Its cancellation was requested at %s: its worker stops it, or tick cancels it at %s.',
        ripresa.iso(r.cancel_requested_at), ripresa.iso(v_at));
    else
      select jsonb_build_object('host', w.host, 'sdk', w.sdk, 'draining', w.draining,
                                'seen_ms_ago', greatest(0, ripresa.ms_between(w.last_seen_at, v_now)))
      into v_x from ripresa.workers as w where w.id = r.worker_id;
      v_reason := 'running.active';
      v_facts := jsonb_build_object('worker_id', r.worker_id, 'host', v_x -> 'host', 'sdk', v_x -> 'sdk',
        'draining', v_x -> 'draining', 'seen_ms_ago', v_x -> 'seen_ms_ago', 'attempt', r.epoch,
        'started_at', ripresa.iso(r.entered_at), 'lease_expires_at', ripresa.iso(v_lease),
        'deadline_at', ripresa.iso(least(r.attempt_deadline_at, r.total_deadline_at,
          case when r.progress_ms is not null then ripresa.add_ms_saturating(r.progress_at, r.progress_ms) end)));
      v_at := v_lease; v_what := 'run'; v_actions := array['cancel'];
      v_msg := format('Attempt %s runs on worker %s, its lease until %s.', r.epoch, r.worker_id, ripresa.iso(v_lease));
    end if;

  elsif r.state = 'waiting' then
    v_x := ripresa.cli_detail_wait(r.id);
    if v_dl is not null then
      v_reason := 'waiting.past_deadline';
      v_facts := jsonb_build_object('deadline', v_dl, 'at', ripresa.iso(v_dl_at));
      v_at := v_dl_at; v_what := 'fail'; v_actions := array['run_tick', 'cancel'];
      v_msg := format('Its %s deadline passed at %s: tick''s deadlines job fails it.', v_dl, ripresa.iso(v_dl_at));
    elsif v_x is null then
      v_reason := 'waiting.unknown';
      v_what := 'nothing'; v_actions := array['cancel'];
      v_msg := 'It is waiting without a wait.';
    elsif (v_x ->> 'deadline_at')::timestamptz <= v_now then
      v_reason := 'waiting.overdue';
      v_facts := jsonb_build_object('deadline_at', v_x -> 'deadline_at', 'lag', ripresa.explain_lag('waits', v_now));
      v_at := (v_x ->> 'deadline_at')::timestamptz; v_what := 'timeout'; v_actions := array['run_tick'];
      v_msg := format('Its wait timed out at %s: tick''s waits job resolves it.', v_x ->> 'deadline_at');
    -- E22's engine: its own waits' reasons go here, before the message and child waits.
    elsif v_x ->> 'kind' = 'receive' then
      v_reason := 'waiting.message';
      v_facts := jsonb_build_object('topic', v_x -> 'topic', 'step', v_x -> 'name', 'seq', v_x -> 'seq',
        'since', v_x -> 'since', 'deadline_at', v_x -> 'deadline_at');
      v_at := (v_x ->> 'deadline_at')::timestamptz; v_what := 'wake'; v_actions := array['cancel'];
      v_msg := format('It waits for a message on topic %s%s.', v_x ->> 'topic',
        case when v_x ->> 'deadline_at' is not null then format(', until %s', v_x ->> 'deadline_at') else '' end);
    else
      select count(*) into v_n from (
        select 1 from ripresa.tasks as c
        where c.parent_id = r.id and c.state not in ('succeeded', 'failed', 'cancelled') limit 1001) as x;
      v_reason := 'waiting.children';
      v_facts := jsonb_build_object('mode', v_x -> 'mode', 'children', v_x -> 'children', 'open', ripresa.cli_bounded(v_n),
        'child_ids', v_x -> 'child_ids', 'deadline_at', v_x -> 'deadline_at');
      v_at := (v_x ->> 'deadline_at')::timestamptz; v_what := 'wake'; v_actions := array['cancel'];
      v_msg := format('It waits for %s of its %s children (%s%s open).', v_x ->> 'mode', v_x ->> 'children',
        least(v_n, 1000), case when v_n > 1000 then ' or more' else '' end);
    end if;

  elsif r.state = 'quarantined' then
    v_err := ripresa.explain_error(r.error);
    v_what := 'nothing'; v_actions := array['resume', 'cancel'];
    if v_err ->> 'error_type' in ('nondeterminism', 'undecodable_checkpoint', 'value_profile', 'unknown_task',
                                   'maintenance_error', 'recovery_budget_exhausted') then
      v_reason := 'quarantined.' || (v_err ->> 'error_type');
      v_facts := v_err - 'error_type';
      if v_err ->> 'error_type' = 'recovery_budget_exhausted' then
        v_facts := v_facts || jsonb_build_object('losses', r.losses, 'max_losses', r.max_losses);
      end if;
    else
      v_reason := 'quarantined.other';
      v_facts := jsonb_build_object('error_type', v_err -> 'error_type', 'error_message', v_err -> 'error_message');
    end if;
    v_msg := format('It is quarantined (%s) until an operator resumes or cancels it.', coalesce(v_err ->> 'error_type', 'no error type'));

  else
    -- Final states: retention deletes the task at expire_at.
    v_at := r.expire_at; v_what := 'expire';
    v_err := ripresa.explain_error(r.error);
    if r.state = 'succeeded' then
      v_reason := 'succeeded';
      v_facts := jsonb_build_object('finished_at', ripresa.iso(r.finished_at), 'attempts', r.epoch, 'run', r.run,
        'expire_at', ripresa.iso(r.expire_at));
      v_msg := format('It succeeded at %s after %s attempts.', ripresa.iso(r.finished_at), r.epoch);
    elsif r.state = 'failed' then
      v_actions := array['resume'];
      if v_err ->> 'error_type' = 'deadline_exceeded' then
        -- The engine's deadline names only (review B1): a worker's fail may write this type with
        -- any deadline field, which is its data, not a deadline.
        v_word := ripresa.explain_word(r.error -> 'deadline', array['start', 'run', 'progress', 'total']);
        v_reason := 'failed.deadline';
        v_facts := jsonb_build_object('deadline', v_word, 'finished_at', ripresa.iso(r.finished_at));
        v_msg := format('It failed at %s: it passed its %s deadline.', ripresa.iso(r.finished_at), coalesce(v_word, 'unknown'));
      elsif r.failures >= r.max_attempts then
        v_reason := 'failed.exhausted';
        v_facts := jsonb_build_object('attempts', r.epoch, 'failures', r.failures, 'max_attempts', r.max_attempts,
          'error_type', v_err -> 'error_type', 'error_message', v_err -> 'error_message');
        v_msg := format('It failed at %s: its handler failed %s of %s attempts.', ripresa.iso(r.finished_at), r.failures, r.max_attempts);
      else
        v_reason := 'failed.not_retried';
        v_facts := jsonb_build_object('error_type', v_err -> 'error_type', 'error_message', v_err -> 'error_message',
          'attempts', r.epoch, 'max_attempts', r.max_attempts);
        v_msg := format('It failed at %s and was not retried (%s).', ripresa.iso(r.finished_at), coalesce(v_err ->> 'error_type', 'no error type'));
      end if;
    else
      v_actions := array['resume'];
      v_x := case when v_request is not null then jsonb_build_object('actor', v_request -> 'actor',
        'on_behalf_of', v_request -> 'on_behalf_of', 'at', v_request -> 'at') end;
      if v_by = 'cancel' and v_audit ->> 'action' = 'cancel' then
        -- An administrator's cancel, the current event: a cascade writes none, and the error a
        -- cascade left survives resume, so only the audit tells a later cancel from it.
        v_reason := 'cancelled.requested';
        v_facts := v_x;
        v_msg := format('It was cancelled by %s at %s, before it ran again.', v_x ->> 'actor', v_x ->> 'at');
      elsif v_by = 'cancel' and v_err ->> 'error_type' = 'cancelled' then
        -- The cascade's reasons only: resume keeps a worker's error, which may have this type.
        v_word := ripresa.explain_word(r.error -> 'reason', array['parent_finished', 'abandoned']);
        v_reason := 'cancelled.cascade';
        v_facts := jsonb_build_object('reason', v_word, 'parent_id', r.parent_id);
        v_msg := format('It was cancelled because %s.', case v_word
          when 'parent_finished' then 'its parent finished first' when 'abandoned' then 'the task that started it stopped waiting for it'
          else 'of a cascade whose reason is unknown' end);
      elsif v_by = 'cancelled' and v_att ->> 'outcome' = 'cancelled' and v_att ->> 'error_type' = 'cancel_enforced'
            and (select a.operation from ripresa.cli_detail_attempt_rows(r.id, v_bucket, v_from, 1) as a
                 where a.epoch = r.epoch) is null then
        -- Enforced by tick: the current attempt's error and its operation (tick records none), never
        -- tasks.error, which resume keeps (950_admin.sql).
        v_reason := 'cancelled.enforced';
        v_facts := jsonb_build_object('requested_at', ripresa.iso(r.cancel_requested_at), 'finished_at', ripresa.iso(r.finished_at));
        v_msg := format('Tick cancelled it at %s: its worker did not stop within one lease of the request.', ripresa.iso(r.finished_at));
      elsif v_by = 'cancelled' then
        v_reason := 'cancelled.acknowledged';
        v_facts := jsonb_build_object('requested_at', ripresa.iso(r.cancel_requested_at), 'finished_at', ripresa.iso(r.finished_at),
          'request', v_x);
        v_msg := format('Its worker stopped it at %s, as requested.', ripresa.iso(r.finished_at));
      elsif v_by in ('failed', 'released', 'suspended', 'succeeded', 'lost', 'waiting', 'quarantined') then
        v_reason := 'cancelled.at_end';
        v_facts := jsonb_build_object('outcome', v_by, 'requested_at', ripresa.iso(r.cancel_requested_at), 'request', v_x);
        v_msg := format('Its attempt ended (%s) while a cancellation was pending, so it ended cancelled.', v_by);
      else
        v_reason := 'cancelled.other';
        v_facts := jsonb_build_object('finished_at', ripresa.iso(r.finished_at));
        v_msg := format('It was cancelled at %s.', ripresa.iso(r.finished_at));
      end if;
    end if;
  end if;

  if v_paused and r.state in ('scheduled', 'ready', 'held', 'waiting') then
    v_facts := v_facts || jsonb_build_object('queue_paused', true);
  end if;
  if v_audit ->> 'action' = 'resume' then
    v_facts := v_facts || jsonb_build_object('resumed', jsonb_build_object('actor', v_audit -> 'actor', 'at', v_audit -> 'at'));
  end if;
  if r.deleting then
    v_facts := v_facts || jsonb_build_object('deleting', true);
  end if;
  return jsonb_build_object('task_id', r.id, 'state', r.state, 'reason', v_reason, 'since', ripresa.iso(r.entered_at),
    'facts', coalesce(v_facts, '{}'), 'next', jsonb_build_object('at', ripresa.iso(v_at), 'what', v_what, 'actions', to_jsonb(v_actions)),
    'message', v_msg);
end $$;
