-- Push wake-ups, continued: what SDKs call. Contract: docs/design/core-contract.md, "Notifications".

-- The wake channel to LISTEN on for each queue, its stored shard's (600_notify.sql), in request
-- order (a queue may repeat), and whether wake-ups are on for it now. Queues needn't exist yet: a
-- name with no shard gets one now, the one a queue created now would get, and keeps it when the
-- queue is created. New names are assigned in name order, whatever the request's: each
-- assignment's row stays locked to the end of the call's transaction, and an assignment of the
-- same name waits for it, so two calls at once that named new queues in opposite orders deadlocked
-- (40P01). An application transaction that creates queues in another order can still meet a call,
-- as it can meet another such transaction on ripresa.queues. At most 1,000 names.
create function ripresa_v1.queue_channels(p_queues text[])
returns table (queue text, channel text, enabled boolean)
language plpgsql volatile security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  r record;
begin
  if p_queues is null or array_ndims(p_queues) > 1 or cardinality(p_queues) > 1000 then
    perform ripresa.invalid('queues', 'must be an array of at most 1000 queue names');
  end if;
  for r in select u.name, u.ord from unnest(p_queues) with ordinality as u (name, ord) loop
    perform ripresa.check_name(format('queues[%s]', r.ord - 1), r.name);
  end loop;
  for r in select u.name from unnest(p_queues) as u (name) order by u.name loop
    perform ripresa.wake_assign(r.name);
  end loop;
  return query
    select u.name, 'ripresa_wake_' || ripresa.wake_shard(u.name)::text, ripresa.notify_enabled(u.name, 'wake')
    from unnest(p_queues) with ordinality as u (name, ord)
    order by u.ord;
end $$;

-- The channel to LISTEN on before reading a task's result, and whether result notifications are
-- on for its queue now (for an unknown task, for the installation).
create function ripresa_v1.result_channel(p_task_id uuid)
returns table (channel text, enabled boolean)
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
begin
  if p_task_id is null then
    perform ripresa.invalid('task_id', 'must not be null');
  end if;
  return query
    select ripresa.result_channel(p_task_id),
           ripresa.notify_enabled((select x.queue from (
             select t.queue from ripresa.tasks as t where t.id = p_task_id
             union all select t.queue from ripresa.finished as t where t.id = p_task_id
             union all select t.queue from ripresa.finished_overflow as t where t.id = p_task_id) as x limit 1), 'results');
end $$;

-- Asks for a task's result notification (contract, "Notifications"): sets the task's notify_result
-- flag under the task's row lock, which every transition to a final state takes, so the protocol
-- below can't lose a completion. A client that waits for a result LISTENs on result_channel and
-- commits that, calls watch_result, then reads the task with a fresh snapshot: a completion that
-- committed before the flag is in that read, and one after it notifies. Returns the task's state
-- (a final one when there's nothing left to wait for, which sets no flag), or not_found.
create function ripresa_v1.watch_result(p_task_id uuid)
returns text
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_state text;
  v_watched boolean;
begin
  if p_task_id is null then
    perform ripresa.invalid('task_id', 'must not be null');
  end if;
  -- A finished task has left ripresa.tasks (E17, P1, LeaseCall): its state from its finished row,
  -- nothing to wait for; one that moved back meanwhile is locked again (review F13). The finished
  -- tables are read before history_place, which reads ripresa.tasks again (its relations under a
  -- second lock mode: sixteen locks more), so a finished task's path is the lock and that read, 22
  -- + 3P relations (B, "Partitions and reads"); only a miss in both asks where the task is.
  loop
    select t.state, t.notify_result into v_state, v_watched
    from ripresa.tasks as t where t.id = p_task_id for no key update;
    exit when found;
    select x.state into v_state from (
      select t.state from ripresa.finished as t where t.id = p_task_id
      union all select t.state from ripresa.finished_overflow as t where t.id = p_task_id) as x limit 1;
    if v_state is not null then
      return v_state;
    end if;
    if ripresa.history_place(p_task_id) is null then
      return 'not_found';
    end if;
  end loop;
  if not v_watched and v_state not in ('succeeded', 'failed', 'cancelled') then
    update ripresa.tasks as t set notify_result = true where t.id = p_task_id;
  end if;
  return v_state;
end $$;

-- Listener health: notifies p_channel ('ripresa_ping_' and 1–48 of [a-z0-9_]) with an empty
-- payload when the transaction commits, whatever the switches say. An SDK LISTENs on a ping
-- channel of its own on its listener connection, pings it from another connection, and
-- reconnects the listener when the notification doesn't arrive in time. Returns the share of
-- PostgreSQL's notification queue in use (0–1): above 0.5 Ripresa sends no wake-ups or result
-- notifications, and the SDK should warn and rely on polling.
create function ripresa_v1.ping_listener(p_channel text)
returns table (channel text, queue_usage double precision)
language plpgsql volatile security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
begin
  if p_channel is null or p_channel !~ '^ripresa_ping_[a-z0-9_]{1,48}$' then
    perform ripresa.invalid('channel', 'must match ^ripresa_ping_[a-z0-9_]{1,48}$');
  end if;
  perform pg_notify(p_channel, '');
  channel := p_channel;
  queue_usage := pg_notification_queue_usage();
  return next;
end $$;

-- E22's third switch: stream notifications (330_streams.sql, streams_enabled), on unless turned off,
-- like the others.
alter table ripresa.notify_settings add column streams boolean not null default true;

-- Turns notifications on or off for the installation (p_queue NULL) or for one queue, which
-- needn't exist yet. Options: wake, results and streams (booleans; an absent key keeps the current
-- value), on_behalf_of (1–255 bytes) and reason (1–1,000 bytes). Audited when it sets a switch.
-- Returns the scope's own switches after the call (queue NULL for the installation).
create function ripresa_v1.configure_notifications(p_queue text, p_options jsonb default '{}')
returns table (queue text, wake boolean, results boolean, streams boolean)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_now timestamptz := ripresa.now();
  v_scope text := coalesce(p_queue, '*');
  v_opts jsonb;
  v jsonb;
  v_wake boolean;
  v_results boolean;
  v_streams boolean;
  v_on_behalf_of text;
  v_reason text;
  v_before ripresa.notify_settings;
  v_after ripresa.notify_settings;
begin
  if p_queue is not null then
    perform ripresa.check_name('queue', p_queue);
  end if;
  v_opts := ripresa.check_options('options', p_options, array['wake', 'results', 'streams', 'on_behalf_of', 'reason']);
  v := ripresa.opt(v_opts, 'wake');
  if v is not null then
    v_wake := ripresa.json_bool('options.wake', v);
  end if;
  v := ripresa.opt(v_opts, 'results');
  if v is not null then
    v_results := ripresa.json_bool('options.results', v);
  end if;
  v := ripresa.opt(v_opts, 'streams');
  if v is not null then
    v_streams := ripresa.json_bool('options.streams', v);
  end if;
  v := ripresa.opt(v_opts, 'on_behalf_of');
  if v is not null then
    v_on_behalf_of := ripresa.json_text('options.on_behalf_of', v, 255);
  end if;
  v := ripresa.opt(v_opts, 'reason');
  if v is not null then
    v_reason := ripresa.json_text('options.reason', v, 1000);
  end if;

  if v_wake is not null or v_results is not null or v_streams is not null then
    -- The scope's row exists (with the defaults a missing row means) and is locked before this
    -- call reads the state it replaces: a call racing another call's first configuration of the
    -- same scope waits for it, and audits what it committed, not the defaults.
    insert into ripresa.notify_settings as s (scope, wake, results, streams, updated_at)
    values (v_scope, true, true, true, v_now)
    on conflict (scope) do nothing;
    select * into v_before from ripresa.notify_settings as s where s.scope = v_scope for update;
    update ripresa.notify_settings as s
    set wake = coalesce(v_wake, s.wake), results = coalesce(v_results, s.results),
        streams = coalesce(v_streams, s.streams), updated_at = v_now
    where s.scope = v_scope
    returning s.* into v_after;
    perform ripresa.audit('configure_notifications', null, v_on_behalf_of, jsonb_build_object(
      'queue', p_queue,
      'from', jsonb_build_object('wake', coalesce(v_before.wake, true), 'results', coalesce(v_before.results, true),
                                 'streams', coalesce(v_before.streams, true)),
      'to', jsonb_build_object('wake', v_after.wake, 'results', v_after.results, 'streams', v_after.streams),
      'reason', v_reason));
  else
    select * into v_after from ripresa.notify_settings as s where s.scope = v_scope;
  end if;
  queue := p_queue;
  wake := coalesce(v_after.wake, true);
  results := coalesce(v_after.results, true);
  streams := coalesce(v_after.streams, true);
  return next;
end $$;
