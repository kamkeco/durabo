-- Mailboxes (E06): send, from a producer or as a workflow's durable operation, and receive.
-- Both follow the lock protocol in 500_waits.sql.

-- A send's target: {"task_id"}, or {"queue", "idempotency_key"} so a webhook can reach the task
-- that holds the key. Returns it normalized.
create function ripresa.check_target(p_field text, p_target jsonb) returns jsonb
language plpgsql stable
as $$
declare
  v_opts jsonb;
begin
  if p_target is null or jsonb_typeof(p_target) <> 'object' then
    perform ripresa.invalid(p_field, 'must be {"task_id"} or {"queue", "idempotency_key"}');
  end if;
  v_opts := ripresa.check_options(p_field, p_target, array['task_id', 'queue', 'idempotency_key']);
  if ripresa.opt(v_opts, 'task_id') is not null then
    if ripresa.opt(v_opts, 'queue') is not null or ripresa.opt(v_opts, 'idempotency_key') is not null then
      perform ripresa.invalid(p_field, 'set task_id, or queue and idempotency_key, not both');
    end if;
    return jsonb_build_object('task_id', ripresa.json_uuid(p_field || '.task_id', v_opts -> 'task_id'));
  end if;
  return jsonb_build_object(
    'queue', ripresa.json_name(p_field || '.queue', ripresa.opt(v_opts, 'queue')),
    'idempotency_key', ripresa.json_text(p_field || '.idempotency_key',
      ripresa.opt(v_opts, 'idempotency_key'), 512));
end $$;

-- The task a checked target names: by id, or the holder of the idempotency key. NULL when the key
-- is reserved by nobody.
create function ripresa.resolve_target(p_target jsonb) returns uuid
language sql stable
as $$
  select case when p_target ? 'task_id' then (p_target ->> 'task_id')::uuid
              else (select k.task_id from ripresa.idempotency_keys as k
                    where k.queue = p_target ->> 'queue' and k.key = p_target ->> 'idempotency_key')
         end
$$;

-- Sends a message to a task under the lock protocol. Status: delivered (it resolved the task's
-- receive on p_topic, waking the task), queued (kept in order until a receive takes it), finished
-- (the task is final: nothing is stored) or not_found.
create function ripresa.send_to(
  p_task_id uuid, p_topic text, p_payload jsonb, p_sender_id uuid, p_now timestamptz)
returns text
language plpgsql
as $$
declare
  v_state text;
  v_queue text;
  v_position bigint;
  v_wait ripresa.waits;
begin
  -- 1. Lock the target's row, explicitly.
  -- A final task has left ripresa.tasks (E17, P1, LeaseCall): answered from its finished row,
  -- found by one statement over both places; nothing is stored, and its unreceived messages moved
  -- with it. One that moved back meanwhile (resume) is locked again (review F13).
  loop
    select t.state, t.queue into v_state, v_queue from ripresa.tasks as t where t.id = p_task_id for no key update;
    exit when found;
    case ripresa.history_place(p_task_id)
      when 'finished' then return 'finished';
      when 'live' then null;
      else return 'not_found';
    end case;
  end loop;
  if v_state in ('succeeded', 'failed', 'cancelled') then
    return 'finished';
  end if;
  -- The resolution's time: sampled after the target's row lock (contract section 3).
  p_now := ripresa.fence_now();
  -- 2. Write the row: the message's position in the task's mailbox.
  update ripresa.tasks as t set mailbox_seq = t.mailbox_seq + 1 where t.id = p_task_id
  returning t.mailbox_seq into v_position;
  -- 3. In a new statement, which sees every wait committed before the lock was granted: a receive
  --    on this topic takes the message now. No older message on the topic can be queued, or the
  --    receive would have taken it instead of waiting.
  if v_state = 'waiting' then
    select * into v_wait from ripresa.waits as w where w.task_id = p_task_id;
    if found and v_wait.kind = 'receive' and v_wait.topic = p_topic then
      perform ripresa.resolve_wait(v_wait, ripresa.outcome_value(p_payload), p_now);
      return 'delivered';
    end if;
  end if;
  -- The bound on unconsumed messages (RP003), per the target's queue: the bound in force, which
  -- queue_fresh makes it at REPEATABLE READ and SERIALIZABLE (40001 when a put_queue changed the
  -- queue since the snapshot or is changing it; contract section 3, "Snapshots").
  perform ripresa.queue_fresh(v_queue);
  perform ripresa.check_task_bound('messages', p_task_id,
    (select count(*) from (select 1 from ripresa.messages as m where m.task_id = p_task_id
                           limit (select q.max_task_messages from ripresa.queues as q
                                  join ripresa.tasks as t on t.queue = q.name where t.id = p_task_id)) as s),
    (select q.max_task_messages from ripresa.queues as q
     join ripresa.tasks as t on t.queue = q.name where t.id = p_task_id));
  insert into ripresa.messages (task_id, topic, position, payload, sent_at, sender_id)
  values (p_task_id, p_topic, v_position, p_payload, p_now, p_sender_id);
  return 'queued';
end $$;

-- Topics starting ripresa: are reserved (E22: approvals receive on ripresa:approval:<name>, and only
-- decide sends there), so both forms of send refuse them with 22023 before writing anything or, for
-- the durable form, taking a seq. A receive on such a topic stays allowed.
create function ripresa.check_send_topic(p_topic text) returns void
language plpgsql stable parallel safe
as $$
begin
  if p_topic like 'ripresa:%' then
    perform ripresa.invalid('topic', 'must not start with ripresa: (reserved for the engine)');
  end if;
end $$;

-- A producer's send, from outside any workflow: a webhook, an API handler, another service.
-- Callable inside the caller's own transaction. Returns the status and the task it reached.
create function ripresa_v1.send(p_target jsonb, p_topic text, p_payload jsonb)
returns table (status text, task_id uuid)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_target jsonb;
  v_payload jsonb;
  v_id uuid;
begin
  v_target := ripresa.check_target('target', p_target);
  perform ripresa.check_text('topic', p_topic, 255);
  perform ripresa.check_send_topic(p_topic);
  v_payload := ripresa.check_message('payload', p_payload);
  v_id := ripresa.resolve_target(v_target);
  task_id := v_id;
  if v_id is null then
    status := 'not_found';
  else
    status := ripresa.send_to(v_id, p_topic, v_payload, null, ripresa.now());
  end if;
  return next;
end $$;

-- A send from inside a workflow: a durable operation of kind send, so a replay finds the
-- checkpoint and doesn't send twice. The checkpoint's value is {"task_id", "delivery"}, delivery
-- being the producer send's status. Status: stored, exists (this seq already sent; nothing is sent
-- again), conflict (the seq holds another operation) or lease_lost. Locks the sender's row and the
-- target's in one statement: a direct child before its parent, the order a child's final
-- transition takes them (child, then parent), so a send to a child of the sender that is finishing
-- at that moment doesn't deadlock with it; otherwise the higher id first. That doesn't make send
-- deadlock-free: ids made in the same millisecond sort at random, renew locks a batch in id order,
-- and a caller's transaction can hold rows in any order. A deadlock aborts one transaction with
-- 40P01, retried as a whole transaction like 40001 (contract section "Waits, mailboxes and child
-- workflows (E06)").
create function ripresa_v1.send(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_seq int, p_name text,
  p_target jsonb, p_topic text, p_payload jsonb)
returns table (status text, value jsonb)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_now timestamptz;
  v_lock record;
  v_recorded record;
  v_hash bytea;
  v_target jsonb;
  v_payload jsonb;
  v_task ripresa.tasks;
  v_replay record;
  v_id uuid;
  v_value jsonb;
begin
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  perform ripresa.check_seq(p_seq);
  perform ripresa.check_text('name', p_name, 255);
  v_target := ripresa.check_target('target', p_target);
  perform ripresa.check_text('topic', p_topic, 255);
  perform ripresa.check_send_topic(p_topic);
  v_payload := ripresa.check_message('payload', p_payload);

  v_id := ripresa.resolve_target(v_target);
  if v_id is not null and v_id <> p_task_id then
    perform 1 from ripresa.tasks as t
    where t.id in (p_task_id, v_id)
    order by t.parent_id is not distinct from (case when t.id = p_task_id then v_id else p_task_id end) desc,
             t.id desc
    for no key update;
  end if;
  v_hash := ripresa.request_hash(jsonb_build_array(p_seq, p_name, v_target, p_topic, v_payload));
  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  v_now := v_lock.o_now;
  if v_task.id is null then
    -- A repeat of the call that ended this attempt gets its response again (OI-15).
    v_recorded := ripresa.recorded_response(p_task_id, p_epoch, p_lease_token, 'send', v_hash);
    status := coalesce(v_recorded.o_status, 'lease_lost');
    return next;
    return;
  end if;
  v_replay := ripresa.replayed(p_task_id, p_seq, 'send', p_name);
  if v_replay.o_status = 'corrupt' then
    perform ripresa.quarantine_corrupt(v_task, v_replay.o_error, v_now, p_lease_token, 'send', v_hash);
    status := 'quarantined';
    return next;
    return;
  end if;
  if v_replay.o_status is not null then
    status := v_replay.o_status;
    value := v_replay.o_value;
    return next;
    return;
  end if;
  v_value := jsonb_build_object('task_id', v_id, 'delivery',
    case when v_id is null then 'not_found'
         else ripresa.send_to(v_id, p_topic, v_payload, p_task_id, v_now) end);
  perform ripresa.store_checkpoint(v_task, p_seq, 'send', p_name, v_value, v_now);
  status := 'stored';
  value := v_value;
  return next;
end $$;

-- An approval's decision (E22; contract section "Durable AI agents (E22)", agents.md 2.5): delivers
-- {"decision": "approve" | "reject", "by", "on_behalf_of", "reason", "data", "decided_at"} to the
-- task only while its one wait is a receive of ripresa:approval:<p_name>, exactly as send delivers
-- to a waiting receiver (send_to: the wait resolved, its checkpoint written and the task woken, in
-- this transaction), and audits it (action approve or reject, the name and the reason; never data).
-- Otherwise it delivers and queues nothing: not_waiting (no such wait is open: before the wait,
-- after its timeout or a first decision resolved it, or another name), finished or not_found. The
-- task row is locked first, and the wait read in a later statement, as send does, so a decision
-- racing tick's timeout or another decision finds the wait open or resolved, never both. The
-- reserved topic's only writer: send refuses it (check_send_topic), and this calls send_to itself.
-- by is the authenticated role (session_user), as the audit's actor is; on_behalf_of the option,
-- else the session's ripresa.on_behalf_of, as for the audit row. Options: on_behalf_of (1 to 255
-- bytes), reason (1 to 1,000), data (a JSON value of at most 64 KiB).
create function ripresa_v1.decide(p_task_id uuid, p_name text, p_decision text, p_options jsonb default '{}')
returns text
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_opts jsonb;
  v jsonb;
  v_on_behalf_of text;
  v_reason text;
  v_data jsonb;
  v_topic text;
  v_state text;
  v_wait ripresa.waits;
  v_now timestamptz;
  v_message jsonb;
  v_status text;
begin
  if p_task_id is null then
    perform ripresa.invalid('task_id', 'must not be null');
  end if;
  -- The topic, ripresa:approval:<name>, is a topic of at most 255 bytes.
  perform ripresa.check_text('name', p_name, 255 - octet_length('ripresa:approval:'));
  if p_decision is null or p_decision not in ('approve', 'reject') then
    perform ripresa.invalid('decision', 'must be approve or reject');
  end if;
  v_opts := ripresa.check_options('options', p_options, array['on_behalf_of', 'reason', 'data']);
  v := ripresa.opt(v_opts, 'on_behalf_of');
  if v is not null then
    v_on_behalf_of := ripresa.json_text('options.on_behalf_of', v, 255);
  else
    v_on_behalf_of := nullif(current_setting('ripresa.on_behalf_of', true), '');
    if v_on_behalf_of is not null then
      perform ripresa.check_text('ripresa.on_behalf_of', v_on_behalf_of, 255);
    end if;
  end if;
  v := ripresa.opt(v_opts, 'reason');
  if v is not null then
    v_reason := ripresa.json_text('options.reason', v, 1000);
  end if;
  v := ripresa.opt(v_opts, 'data');
  if v is not null then
    v_data := ripresa.check_json('options.data', v, 65536);
    -- Its depth as the receive will store it, inside the message and its outcome, before the task
    -- is read, so a decision too deep is refused whether or not a wait is open (data at most 62
    -- levels deep; 64 KiB keeps the message far below the size bound).
    perform ripresa.check_message('options.data', jsonb_build_object('data', v_data));
  end if;
  v_topic := 'ripresa:approval:' || p_name;

  -- A finished task is in ripresa.finished or the overflow table (E17, L2): where it is, in one
  -- statement, as send_to reads it; locked again when a Resume moved it back meanwhile.
  loop
    select t.state into v_state from ripresa.tasks as t where t.id = p_task_id for no key update;
    exit when found;
    case ripresa.history_place(p_task_id)
      when 'finished' then return 'finished';
      when 'live' then null;
      else return 'not_found';
    end case;
  end loop;
  if v_state in ('succeeded', 'failed', 'cancelled') then
    return 'finished';
  end if;
  -- A new statement under the row lock: every wait committed or resolved before it was granted.
  if v_state = 'waiting' then
    select * into v_wait from ripresa.waits as w where w.task_id = p_task_id;
  end if;
  if v_wait.task_id is null or v_wait.kind <> 'receive' or v_wait.topic is distinct from v_topic then
    return 'not_waiting';
  end if;
  v_now := ripresa.fence_now();
  v_message := jsonb_build_object('decision', p_decision, 'by', session_user::text,
    'on_behalf_of', v_on_behalf_of, 'reason', v_reason, 'data', v_data, 'decided_at', ripresa.iso(v_now));
  -- What the receive stores must fit the value profile, data's depth included.
  v_message := ripresa.check_message('options.data', v_message);
  v_status := ripresa.send_to(p_task_id, v_topic, v_message, null, v_now);
  if v_status is distinct from 'delivered' then
    raise exception 'ripresa: internal error: decide found task % waiting on its approval, but send_to answered %', p_task_id, v_status;
  end if;
  perform ripresa.audit(p_decision, p_task_id, v_on_behalf_of,
    jsonb_build_object('name', p_name, 'reason', v_reason));
  return 'delivered';
end $$;

-- Takes the oldest message on p_topic as the outcome of durable operation p_seq (kind receive):
-- {"outcome": "value", "value": <payload>}. When none is queued, the task waits for one (T10): it
-- registers the wait, moves to waiting and gives up its lease, in this transaction; a send, the
-- timeout (from the time sampled after the row lock, resolved by tick) or a cancel later writes the outcome and wakes it.
-- Status: resolved (the outcome is known now and the lease is kept: a message, or a timeout of 0),
-- exists (a replay: the stored outcome), waiting (suspended; deadline_at is the timeout, or NULL),
-- cancelled (cancellation was requested: the outcome is cancelled and the task is cancelled
-- instead, as sleep does), conflict (the seq holds another operation) or lease_lost.
create function ripresa_v1.receive(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_seq int, p_name text, p_topic text,
  p_timeout_ms bigint default null)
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
  v_task ripresa.tasks;
  v_replay record;
  v_position bigint;
  v_payload jsonb;
  v_deadline timestamptz;
begin
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  perform ripresa.check_seq(p_seq);
  perform ripresa.check_text('name', p_name, 255);
  perform ripresa.check_text('topic', p_topic, 255);
  perform ripresa.check_timeout('timeout_ms', p_timeout_ms);

  v_hash := ripresa.request_hash(jsonb_build_array(p_seq, p_name, p_topic, p_timeout_ms));
  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  v_now := v_lock.o_now;
  if v_task.id is null then
    -- A repeat of the call that ended this attempt gets its response again (OI-15).
    v_recorded := ripresa.recorded_response(p_task_id, p_epoch, p_lease_token, 'receive', v_hash);
    status := coalesce(v_recorded.o_status, 'lease_lost');
    outcome := case when v_recorded.o_status = 'cancelled' then '{"outcome": "cancelled"}'::jsonb end;
    deadline_at := v_recorded.o_at;
    return next;
    return;
  end if;
  v_replay := ripresa.replayed(p_task_id, p_seq, 'receive', p_name);
  if v_replay.o_status = 'corrupt' then
    perform ripresa.quarantine_corrupt(v_task, v_replay.o_error, v_now, p_lease_token, 'receive', v_hash);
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
  if v_task.cancel_requested then
    perform ripresa.cancel_at_wait(v_task, p_seq, 'receive', p_name, v_now, p_lease_token, 'receive', v_hash);
    status := 'cancelled';
    outcome := '{"outcome": "cancelled"}';
    return next;
    return;
  end if;
  -- A new statement under the row lock: every message committed before the lock was granted.
  select m.position into v_position from ripresa.messages as m
  where m.task_id = p_task_id and m.topic = p_topic
  order by m.position
  limit 1;
  if v_position is not null then
    delete from ripresa.messages as m
    where m.task_id = p_task_id and m.topic = p_topic and m.position = v_position
    returning m.payload into v_payload;
    outcome := ripresa.outcome_value(v_payload);
    perform ripresa.store_checkpoint(v_task, p_seq, 'receive', p_name, outcome, v_now);
    status := 'resolved';
    return next;
    return;
  end if;
  if p_timeout_ms is not null then
    v_deadline := ripresa.add_ms(v_now, p_timeout_ms);
    if v_deadline <= v_now then
      outcome := '{"outcome": "timeout"}';
      perform ripresa.store_checkpoint(v_task, p_seq, 'receive', p_name, outcome, v_now);
      status := 'resolved';
      return next;
      return;
    end if;
  end if;
  perform ripresa.suspend(v_task, p_seq, 'receive', p_name, p_topic, null, null, true, v_deadline, v_now,
    p_lease_token, 'receive', v_hash);
  status := 'waiting';
  deadline_at := v_deadline;
  return next;
end $$;
