-- Child workflows (E06): spawn, waits for children, and continue_as_new. Locks are always taken
-- child first, then parent: these functions lock only the caller's row and read children without
-- locking them, and a child reaching a final state locks its parent (500_waits.sql).

-- spawn's options, validated before anything is locked, whether or not the seq is already stored,
-- with the engine's value-profile checks and the rules enqueue_one applies (it checks them again
-- when it creates the child). Returns them, queue included.
create function ripresa.check_spawn_options(p_options jsonb) returns jsonb
language plpgsql stable
as $$
declare
  v_opts jsonb;
  v_deadlines jsonb;
  v_key text;
begin
  v_opts := ripresa.check_options('options', p_options, array[
    'queue', 'run_at', 'delay_ms', 'priority', 'max_attempts', 'retry', 'handler_version',
    'idempotency_key', 'headers', 'deadlines', 'concurrency_key', 'budgets']);
  -- A child's own budgets (E22, 340_budgets.sql); its tree's are its root's.
  if ripresa.opt(v_opts, 'budgets') is not null then
    perform ripresa.check_budgets_option('options.budgets', v_opts -> 'budgets', false);
  end if;
  if ripresa.opt(v_opts, 'queue') is not null then
    perform ripresa.json_name('options.queue', v_opts -> 'queue');
  end if;
  -- The child's concurrency key (contract: "Flow control (E09)").
  if ripresa.opt(v_opts, 'concurrency_key') is not null then
    perform ripresa.json_text('options.concurrency_key', v_opts -> 'concurrency_key', 255);
  end if;
  if ripresa.opt(v_opts, 'run_at') is not null and ripresa.opt(v_opts, 'delay_ms') is not null then
    perform ripresa.invalid('options', 'set run_at or delay_ms, not both');
  end if;
  if ripresa.opt(v_opts, 'run_at') is not null then
    perform ripresa.json_timestamp('options.run_at', v_opts -> 'run_at');
  end if;
  if ripresa.opt(v_opts, 'delay_ms') is not null then
    perform ripresa.json_int('options.delay_ms', v_opts -> 'delay_ms', 0, ripresa.max_duration_ms());
  end if;
  if ripresa.opt(v_opts, 'priority') is not null then
    perform ripresa.json_int('options.priority', v_opts -> 'priority', -32768, 32767);
  end if;
  if ripresa.opt(v_opts, 'max_attempts') is not null then
    perform ripresa.json_int('options.max_attempts', v_opts -> 'max_attempts', 1, 1000);
  end if;
  if ripresa.opt(v_opts, 'retry') is not null then
    perform ripresa.check_retry('options.retry', v_opts -> 'retry');
  end if;
  if ripresa.opt(v_opts, 'handler_version') is not null then
    perform ripresa.json_int('options.handler_version', v_opts -> 'handler_version', 1, 2147483647);
  end if;
  -- The engine's reserved prefixes (schedule occurrences' keys and headers), as check_enqueue
  -- refuses them, here too so a replay and a stale lease's call are refused before any lock.
  if ripresa.opt(v_opts, 'idempotency_key') is not null then
    if starts_with(ripresa.json_text('options.idempotency_key', v_opts -> 'idempotency_key', 512), 'ripresa:') then
      perform ripresa.invalid('options.idempotency_key', 'keys starting with ripresa: are reserved');
    end if;
  end if;
  if ripresa.opt(v_opts, 'headers') is not null then
    if exists (select 1 from jsonb_object_keys(ripresa.check_headers('options.headers', v_opts -> 'headers')) as h (name)
               where starts_with(h.name, 'ripresa-')) then
      perform ripresa.invalid('options.headers', 'names starting with ripresa- are reserved');
    end if;
  end if;
  if ripresa.opt(v_opts, 'deadlines') is not null then
    v_deadlines := ripresa.check_options('options.deadlines', v_opts -> 'deadlines',
      array['start_ms', 'run_ms', 'total_ms', 'progress_ms']);
    foreach v_key in array array['start_ms', 'run_ms', 'total_ms', 'progress_ms'] loop
      if ripresa.opt(v_deadlines, v_key) is not null then
        perform ripresa.json_int('options.deadlines.' || v_key, v_deadlines -> v_key, 0, ripresa.max_duration_ms());
      end if;
    end loop;
  end if;
  return v_opts;
end $$;

-- Starts a child workflow as durable operation p_seq (kind spawn): creates the child and stores
-- {"task_id", "created"} as the checkpoint in one transaction, so a replay finds the same child.
-- p_options: what enqueue accepts, plus queue (default: the caller's queue, so children may run
-- where their parent runs). The child gets parent_id = the caller and root_id = the caller's root.
-- With an idempotency_key that a task already holds, that task is recorded (created false) and is
-- not adopted as a child. Status: stored, exists (a replay: the stored child), conflict or
-- lease_lost.
create function ripresa_v1.spawn(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_seq int, p_name text, p_task text,
  p_payload jsonb, p_options jsonb default '{}')
returns table (status text, child_id uuid, created boolean)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_now timestamptz;
  v_lock record;
  v_recorded record;
  v_hash bytea;
  v_opts jsonb;
  v_queue text;
  v_task ripresa.tasks;
  v_replay record;
  v_child record;
begin
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  perform ripresa.check_seq(p_seq);
  perform ripresa.check_text('name', p_name, 255);
  perform ripresa.check_name('task', p_task);
  perform ripresa.check_json('payload', p_payload);
  v_opts := ripresa.check_spawn_options(p_options);
  if ripresa.opt(v_opts, 'queue') is not null then
    v_queue := ripresa.json_name('options.queue', v_opts -> 'queue');
  end if;

  v_hash := ripresa.request_hash(jsonb_build_array(p_seq, p_name, p_task, p_payload, p_options));
  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  v_now := v_lock.o_now;
  if v_task.id is null then
    -- A repeat of the call that ended this attempt gets its response again (OI-15).
    v_recorded := ripresa.recorded_response(p_task_id, p_epoch, p_lease_token, 'spawn', v_hash);
    status := coalesce(v_recorded.o_status, 'lease_lost');
    return next;
    return;
  end if;
  v_replay := ripresa.replayed(p_task_id, p_seq, 'spawn', p_name);
  if v_replay.o_status = 'corrupt' then
    perform ripresa.quarantine_corrupt(v_task, v_replay.o_error, v_now, p_lease_token, 'spawn', v_hash);
    status := 'quarantined';
    return next;
    return;
  end if;
  if v_replay.o_status is not null then
    status := v_replay.o_status;
    if v_replay.o_status = 'exists' then
      child_id := (v_replay.o_value ->> 'task_id')::uuid;
      created := (v_replay.o_value ->> 'created')::boolean;
    end if;
    return next;
    return;
  end if;
  -- The bound on children that aren't final (RP003), per the caller's queue. The lock protocol
  -- (500_waits.sql) holds for the bound too: every operation that adds an open child (spawn, and
  -- resume through the trigger in 500_waits.sql) writes the parent's row before it counts, so a
  -- spawn whose snapshot predates another's commit gets 40001 under REPEATABLE READ and
  -- SERIALIZABLE instead of counting without the other's child, and under READ COMMITTED it
  -- counts in a new statement after the other committed. A retry counts again.
  update ripresa.tasks as t set wait_version = t.wait_version + 1 where t.id = p_task_id;
  -- The bound itself is the one in force: queue_fresh, as send's (contract section 3, "Snapshots").
  perform ripresa.queue_fresh(v_task.queue);
  perform ripresa.check_task_bound('children', p_task_id,
    (select count(*) from (select 1 from ripresa.tasks as c
                           where c.parent_id = p_task_id and c.state not in ('succeeded', 'failed', 'cancelled')
                           limit (select q.max_task_children from ripresa.queues as q where q.name = v_task.queue)) as s),
    (select q.max_task_children from ripresa.queues as q where q.name = v_task.queue));
  -- enqueue_one validates the remaining options against the value profile; an invalid request
  -- raises and the whole call rolls back.
  v_child := ripresa.enqueue_one('', coalesce(v_queue, v_task.queue), p_task, p_payload,
    v_opts - 'queue', v_now);
  if v_child.o_created then
    update ripresa.tasks as t set parent_id = v_task.id, root_id = coalesce(v_task.root_id, v_task.id)
    where t.id = v_child.o_task_id;
    if not v_task.cascade_pending then
      update ripresa.tasks as t set cascade_pending = true where t.id = v_task.id;
    end if;
  end if;
  perform ripresa.store_checkpoint(v_task, p_seq, 'spawn', p_name,
    jsonb_build_object('task_id', v_child.o_task_id, 'created', v_child.o_created), v_now);
  status := 'stored';
  child_id := v_child.o_task_id;
  created := v_child.o_created;
  return next;
end $$;

-- Waits for children as durable operation p_seq (kind wait). p_children are the caller's
-- children (1 to 1,000, each once) in spawn order. p_mode all: the outcome's value is every
-- child's {"task_id", "state", "result", "error"} in that order, once all are final. first: the
-- first child to finish, with its "index" in p_children; the winner is recorded, so a replay gets
-- the same one however the others end. p_timeout_ms (NULL: none) from the post-lock time; a timeout
-- cancels the children that haven't finished unless options.cancel_on_timeout is false.
-- Status as for receive: resolved, exists, waiting, cancelled, conflict or lease_lost.
create function ripresa_v1.wait_tasks(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_seq int, p_name text,
  p_children uuid[], p_mode text default 'all', p_timeout_ms bigint default null,
  p_options jsonb default '{}')
returns table (status text, outcome jsonb, deadline_at timestamptz)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_now timestamptz;
  v_lock record;
  v_recorded record;
  v_hash bytea;
  v_opts jsonb;
  v_cancel boolean := true;
  v_task ripresa.tasks;
  v_replay record;
  v_stranger uuid;
  v_value jsonb;
  v_deadline timestamptz;
begin
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  perform ripresa.check_seq(p_seq);
  perform ripresa.check_text('name', p_name, 255);
  if p_children is null or array_ndims(p_children) is distinct from 1
     or cardinality(p_children) not between 1 and 1000
     or array_position(p_children, null) is not null then
    perform ripresa.invalid('children', 'must hold 1 to 1000 task ids');
  end if;
  if cardinality(p_children) <> (select count(distinct c) from unnest(p_children) as c) then
    perform ripresa.invalid('children', 'must not name a task twice');
  end if;
  if p_mode is null or p_mode not in ('all', 'first') then
    perform ripresa.invalid('mode', 'must be all or first');
  end if;
  perform ripresa.check_timeout('timeout_ms', p_timeout_ms);
  v_opts := ripresa.check_options('options', p_options, array['cancel_on_timeout']);
  if ripresa.opt(v_opts, 'cancel_on_timeout') is not null then
    v_cancel := ripresa.json_bool('options.cancel_on_timeout', v_opts -> 'cancel_on_timeout');
  end if;

  v_hash := ripresa.request_hash(jsonb_build_array(p_seq, p_name, p_children, p_mode, p_timeout_ms, v_opts));
  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  v_now := v_lock.o_now;
  if v_task.id is null then
    -- A repeat of the call that ended this attempt gets its response again (OI-15).
    v_recorded := ripresa.recorded_response(p_task_id, p_epoch, p_lease_token, 'wait_tasks', v_hash);
    status := coalesce(v_recorded.o_status, 'lease_lost');
    outcome := case when v_recorded.o_status = 'cancelled' then '{"outcome": "cancelled"}'::jsonb end;
    deadline_at := v_recorded.o_at;
    return next;
    return;
  end if;
  v_replay := ripresa.replayed(p_task_id, p_seq, 'wait', p_name);
  if v_replay.o_status = 'corrupt' then
    perform ripresa.quarantine_corrupt(v_task, v_replay.o_error, v_now, p_lease_token, 'wait_tasks', v_hash);
    status := 'quarantined';
    return next;
    return;
  end if;
  if v_replay.o_status is not null then
    status := v_replay.o_status;
    outcome := v_replay.o_value;
    return next;
    return;
  end if;
  -- Only the caller's own children wake it: their final transition looks at their parent. A child
  -- retention deleted after an earlier wait of this task recorded it still counts, as recorded.
  -- Each child over both places (E17, P1, Read): live, else finished, else in the overflow table.
  select c.id into v_stranger
  from unnest(p_children) as c(id)
  left join lateral (
    select x.* from (
      select t.id, t.parent_id from ripresa.tasks as t where t.id = c.id
      union all select t.id, t.parent_id from ripresa.finished as t where t.id = c.id
      union all select t.id, t.parent_id from ripresa.finished_overflow as t where t.id = c.id
    ) as x limit 1) as t on true
  where t.parent_id is distinct from p_task_id
    and not (t.id is null and exists (select 1 from ripresa.wait_results as r
                                      where r.child_id = c.id and r.task_id = p_task_id))
  limit 1;
  if v_stranger is not null then
    perform ripresa.invalid('children', format('%s is not a child of this task', v_stranger));
  end if;
  if v_task.cancel_requested then
    perform ripresa.cancel_at_wait(v_task, p_seq, 'wait', p_name, v_now, p_lease_token, 'wait_tasks', v_hash);
    status := 'cancelled';
    outcome := '{"outcome": "cancelled"}';
    return next;
    return;
  end if;
  -- A new statement under the row lock: children that finished before the lock was granted.
  v_value := ripresa.resolve_children(p_task_id, p_seq, p_children, p_mode);
  if v_value ? 'missing' then
    perform ripresa.invalid('children', format('%s is not a child of this task', v_value ->> 'missing'));
  end if;
  if v_value is not null then
    outcome := v_value;
    perform ripresa.store_checkpoint(v_task, p_seq, 'wait', p_name, outcome, v_now);
    status := 'resolved';
    return next;
    return;
  end if;
  if p_timeout_ms is not null then
    v_deadline := ripresa.add_ms(v_now, p_timeout_ms);
    if v_deadline <= v_now then
      outcome := '{"outcome": "timeout"}';
      perform ripresa.store_checkpoint(v_task, p_seq, 'wait', p_name, outcome, v_now);
      if v_cancel then
        perform ripresa.abandon_children(p_task_id, p_children, v_now);
      end if;
      status := 'resolved';
      return next;
      return;
    end if;
  end if;
  -- A wait without a timeout that would deadlock a concurrency limit the task keeps the only slot
  -- of raises RP005 before anything is stored (775_flow_waits.sql).
  if v_deadline is null then
    perform ripresa.flow_check_wait(v_task, p_children, p_mode);
  end if;
  perform ripresa.suspend(v_task, p_seq, 'wait', p_name, null, p_children, p_mode, v_cancel,
    v_deadline, v_now, p_lease_token, 'wait_tasks', v_hash);
  status := 'waiting';
  deadline_at := v_deadline;
  return next;
end $$;

-- The rows a child wait recorded when it resolved (see ripresa.wait_results), in the caller's
-- order: every child for mode all, the winner for mode first. idx is the child's position in the
-- list the wait was given. Pages of p_limit (1 to 1,000) rows after p_after_idx. Read without a
-- lease, like checkpoints; the rows never change.
create function ripresa_v1.wait_results(
  p_task_id uuid, p_seq int, p_after_idx int default -1, p_limit int default 1000)
returns table (idx int, task_id uuid, state text, result jsonb, error jsonb)
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
begin
  perform ripresa.check_seq(p_seq);
  perform ripresa.check_int('limit', p_limit, 1, 1000);
  -- Over both places (E17, P1, Read): a finished task's rows are in its bucket's twin, or still
  -- live while its move left them pending (or it is in the overflow table); a row is in one place.
  return query
    select r.idx, r.child_id, r.state, r.result, r.error from (
      select r.idx, r.child_id, r.state, r.result, r.error
      from ripresa.wait_results as r
      where r.task_id = p_task_id and r.seq = p_seq and r.idx > coalesce(p_after_idx, -1)
      union all
      select r.idx, r.child_id, r.state, r.result, r.error
      from ripresa.finished_wait_results as r
      where r.task_id = p_task_id and r.seq = p_seq and r.idx > coalesce(p_after_idx, -1)
    ) as r
    order by r.idx
    limit p_limit;
end $$;

-- Ends the current run and starts a fresh history for the same logical workflow: the same task
-- (id, mailbox, idempotency key, parent), the new payload, no checkpoints, a fresh attempt budget
-- and the next run number (tasks.run, which the claim returns). The attempt ends succeeded; the old
-- run's open children are queued for cancellation.
-- Options: handler_version (default: unchanged) and delay_ms (default 0: ready now). Status:
-- continued (with the new run_at), cancelled (cancellation was requested: the task is cancelled
-- instead) or lease_lost.
create function ripresa_v1.continue_as_new(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_payload jsonb, p_options jsonb default '{}')
returns table (status text, run_at timestamptz)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_now timestamptz;
  v_lock record;
  v_recorded record;
  v_hash bytea;
  v_payload jsonb;
  v_opts jsonb;
  v_version int;
  v_delay bigint := 0;
  v_run_at timestamptz;
  v_task ripresa.tasks;
begin
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  v_payload := ripresa.check_json('payload', p_payload);
  v_opts := ripresa.check_options('options', p_options, array['handler_version', 'delay_ms']);
  if ripresa.opt(v_opts, 'handler_version') is not null then
    v_version := ripresa.json_int('options.handler_version', v_opts -> 'handler_version', 1, 2147483647);
  end if;
  if ripresa.opt(v_opts, 'delay_ms') is not null then
    v_delay := ripresa.json_int('options.delay_ms', v_opts -> 'delay_ms', 0, ripresa.max_duration_ms());
  end if;

  v_hash := ripresa.request_hash(jsonb_build_array(v_payload, v_opts));
  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  v_now := v_lock.o_now;
  if v_task.id is null then
    -- A repeat of the call that ended this attempt gets its response again (OI-15).
    v_recorded := ripresa.recorded_response(p_task_id, p_epoch, p_lease_token, 'continue_as_new', v_hash);
    status := coalesce(v_recorded.o_status, 'lease_lost');
    run_at := v_recorded.o_at;
    return next;
    return;
  end if;
  if v_task.cancel_requested then
    perform ripresa.end_running(p_task_id, p_epoch, 'cancelled', 'cancelled', null, v_now, null, null, null,
      p_lease_token, 'continue_as_new', v_hash, 'cancelled', null);
    status := 'cancelled';
    return next;
    return;
  end if;
  perform ripresa.drain_check(v_task.queue, v_task.task, coalesce(v_version, v_task.handler_version)); -- RP004 (E11)
  v_run_at := ripresa.add_ms(v_now, v_delay);
  delete from ripresa.checkpoints as c where c.task_id = p_task_id;
  delete from ripresa.wait_results as r where r.task_id = p_task_id;
  insert into ripresa.cancel_queue (task_id, reason, owner_id, queued_at)
  select t.id, 'abandoned', p_task_id, v_now from ripresa.tasks as t
  where t.parent_id = p_task_id and t.state not in ('succeeded', 'failed', 'cancelled')
  on conflict (task_id) do nothing;
  -- The next run (payload, version, no failures, result or error, run + 1) in the transition's one
  -- update (E18): one delta, or out of the old routing key and into the new one.
  perform ripresa.end_running(p_task_id, p_epoch, 'succeeded',
    case when v_run_at <= v_now then 'ready' else 'scheduled' end, v_run_at, v_now, null, null, null,
    p_lease_token, 'continue_as_new', v_hash, 'continued', v_run_at, v_payload, v_version);
  status := 'continued';
  run_at := v_run_at;
  return next;
end $$;
