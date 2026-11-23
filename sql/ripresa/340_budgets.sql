-- Budgets (E22's Engine C; contract section "Durable AI agents (E22)", "Budgets"; design
-- docs/design/agents.md 2.4; model specs/AgentBudget.tla). A budget is one row, (budget_limit,
-- spent, reserved), for one unit and one scope: a task's own (scope task, owner the task), a
-- tree's (scope tree, owner the root: the root and every descendant) or a key's (scope key, shared
-- by the tasks whose calls name it). Before a call budget_reserve locks every budget the call is
-- under, in id order, and adds the call's amount to each only if all have room, writing a hold
-- owned by the attempt; budget_settle, fenced, moves the call's holds to spent at the usage the
-- provider reported; whatever ends an attempt charges its holds in full (tasks_budget_end), summed
-- by budget, in that transaction. So no reservation takes spent + reserved past the limit, every
-- hold is settled or charged once, and a crash never spends for free.
--
-- Task and tree budgets exist only from their task's enqueue or spawn (the budgets option,
-- 110_enqueue.sql; STATUS, "Task and tree budgets exist only from their task's enqueue or spawn"):
-- a repeat answered by an idempotency key creates none, and nothing creates one later, so a
-- finished task never gains one. A task that owns one leaves by E17's row-delete cursor: its final
-- transition sets row_delete and pins its bucket (ripresa.budget_owners, 070_history.sql), a
-- keep-move carries the pin, Resume deletes it, and the cursor's batch (or purge) that deletes the
-- task deletes its budgets and the pin, so its bucket retires only after (upgrades-and-history.md,
-- B, "The owner's pin"). Key budgets are never deleted with a task.

create table ripresa.budgets (
  id bigint generated always as identity primary key,
  scope text not null check (scope in ('task', 'tree', 'key')),
  owner uuid,
  key text check (octet_length(key) between 1 and 255),
  unit text not null check (unit in ('tokens', 'cost', 'model_calls', 'tool_calls')),
  budget_limit bigint not null check (budget_limit between 0 and 9007199254740991),
  spent bigint not null default 0 check (spent between 0 and 9007199254740991),
  reserved bigint not null default 0 check (reserved between 0 and 9007199254740991),
  overrun bigint not null default 0 check (overrun between 0 and 9007199254740991),
  currency text check (octet_length(currency) between 1 and 16),
  created_at timestamptz not null,
  updated_at timestamptz not null,
  constraint budgets_scope check ((scope = 'key') = (key is not null) and (scope = 'key') = (owner is null))
);
-- A task's or a root's budgets by owner (the reservation's probes, the move's owner probe, the
-- deletion with the task), a key's by key.
create unique index budgets_owner on ripresa.budgets (owner, scope, unit) where owner is not null;
create unique index budgets_key on ripresa.budgets (key, unit) where key is not null;

-- A call's reservation on one budget, owned by the attempt (epoch) that made it.
create table ripresa.budget_holds (
  task_id uuid not null,
  seq int not null,
  budget_id bigint not null references ripresa.budgets (id),
  epoch bigint not null,
  amount bigint not null check (amount between 0 and 9007199254740991),
  primary key (task_id, seq, budget_id)
);
create index budget_holds_budget on ripresa.budget_holds (budget_id);

-- Whether the task's current attempt holds a reservation, so the attempt-end charge costs other
-- tasks nothing (as E09's flow_held). No index holds it: setting it is a HOT update.
alter table ripresa.tasks add column budget_held boolean not null default false;

-- Whether the task owns task or tree budgets: set by the enqueue or spawn that created them
-- (110_enqueue.sql), never after, so its final transition (history_move_out, 070) sets row_delete
-- and writes the owner's pin without probing the budgets, and no other task pays for it.
alter table ripresa.tasks add column budget_owner boolean not null default false;

-- The units, and one amount or usage: an object of units, each an integer 0 to 2^53 - 1.
create function ripresa.check_budget_amounts(p_field text, p_value jsonb, p_empty_ok boolean) returns jsonb
language plpgsql stable parallel safe
as $$
declare
  v_unit text;
begin
  if jsonb_typeof(p_value) is distinct from 'object' or (not p_empty_ok and p_value = '{}'::jsonb) then
    perform ripresa.invalid(p_field, 'must be an object of units (tokens, cost, model_calls, tool_calls) and integers');
  end if;
  for v_unit in select jsonb_object_keys(p_value) loop
    if v_unit not in ('tokens', 'cost', 'model_calls', 'tool_calls') then
      perform ripresa.invalid(p_field, format('unknown unit %s: tokens, cost, model_calls or tool_calls', left(v_unit, 40)));
    end if;
    perform ripresa.json_int(p_field || '.' || v_unit, p_value -> v_unit, 0, 9007199254740991);
  end loop;
  return p_value;
end $$;

-- The enqueue and spawn option budgets, [{"scope": "task" | "tree", "unit", "limit"}], at most one
-- a scope and unit (8 in all); tree only where p_tree (enqueue: the task is a root; a spawned
-- child's tree is its root's). Returns it normalized, or NULL for an empty list.
create function ripresa.check_budgets_option(p_field text, p_value jsonb, p_tree boolean) returns jsonb
language plpgsql stable parallel safe
as $$
declare
  v_item record;
  v jsonb;
  v_out jsonb := '[]';
  v_scope text;
  v_unit text;
begin
  if jsonb_typeof(p_value) is distinct from 'array' or jsonb_array_length(p_value) > 8 then
    perform ripresa.invalid(p_field, 'must be an array of at most 8 {"scope", "unit", "limit"}');
  end if;
  for v_item in select e.value, e.n from jsonb_array_elements(p_value) with ordinality as e (value, n) loop
    v := ripresa.check_options(format('%s[%s]', p_field, v_item.n - 1), v_item.value, array['scope', 'unit', 'limit']);
    v_scope := ripresa.json_text(format('%s[%s].scope', p_field, v_item.n - 1), v -> 'scope', 16);
    if v_scope not in ('task', 'tree') or (v_scope = 'tree' and not p_tree) then
      perform ripresa.invalid(format('%s[%s].scope', p_field, v_item.n - 1),
        case when p_tree then 'must be task or tree' else 'must be task (a child''s tree budget is its root''s)' end);
    end if;
    v_unit := ripresa.json_text(format('%s[%s].unit', p_field, v_item.n - 1), v -> 'unit', 16);
    if v_unit not in ('tokens', 'cost', 'model_calls', 'tool_calls') then
      perform ripresa.invalid(format('%s[%s].unit', p_field, v_item.n - 1), 'must be tokens, cost, model_calls or tool_calls');
    end if;
    if exists (select 1 from jsonb_array_elements(v_out) as o where o ->> 'scope' = v_scope and o ->> 'unit' = v_unit) then
      perform ripresa.invalid(format('%s[%s]', p_field, v_item.n - 1), 'one budget a scope and unit');
    end if;
    v_out := v_out || jsonb_build_array(jsonb_build_object('scope', v_scope, 'unit', v_unit,
      'limit', ripresa.json_int(format('%s[%s].limit', p_field, v_item.n - 1), v -> 'limit', 0, 9007199254740991)));
  end loop;
  return nullif(v_out, '[]'::jsonb);
end $$;

-- The budgets of a task its enqueue (or spawn) creates, in that transaction, owned by it. Only for
-- the task row this transaction inserts (enqueue_checked's created path): an idempotent repeat
-- inserts none (upgrades-and-history.md, B, "The handoff to E22's Engine C").
create function ripresa.budgets_create(p_task_id uuid, p_budgets jsonb, p_now timestamptz) returns void
language plpgsql
as $$
begin
  if p_budgets is null then
    return;
  end if;
  insert into ripresa.budgets (scope, owner, unit, budget_limit, created_at, updated_at)
  select b ->> 'scope', p_task_id, b ->> 'unit', (b ->> 'limit')::bigint, p_now, p_now
  from jsonb_array_elements(p_budgets) as b;
end $$;

-- Whether task p_id owns a task or tree budget: one probe of budgets_owner. Its final transition
-- (history_move_out) asks it to set row_delete and write the owner's pin.
create function ripresa.budget_owner(p_id uuid) returns boolean
language plpgsql stable
as $$
begin
  return (select b.id from ripresa.budgets as b where b.owner = p_id limit 1) is not null;
end $$;

-- A key budget, created or its limit changed: one INSERT ... ON CONFLICT DO UPDATE SET budget_limit
-- under the row's lock, which keeps spent, reserved and the holds (agents.md 2.4: never a delete
-- and insert; AgentBudget.tla's LimitResets breaks ReservedMatchesHolds). A limit lowered below
-- spent + reserved makes every reservation exhausted until settlements or a raise make room.
-- Options: limit (0 to 2^53 - 1; required to create), currency (1 to 16 bytes), on_behalf_of,
-- reason (1 to 1,000). Audited (put_budget): the key, unit, limit and reason.
create function ripresa_v1.put_budget(p_key text, p_unit text, p_options jsonb default '{}')
returns table (key text, unit text, budget_limit bigint, spent bigint, reserved bigint, overrun bigint,
               currency text, updated_at timestamptz)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_opts jsonb;
  v jsonb;
  v_limit bigint;
  v_currency text;
  v_on_behalf_of text;
  v_reason text;
  v_now timestamptz;
  b ripresa.budgets;
begin
  perform ripresa.check_text('key', p_key, 255);
  if p_unit is null or p_unit not in ('tokens', 'cost', 'model_calls', 'tool_calls') then
    perform ripresa.invalid('unit', 'must be tokens, cost, model_calls or tool_calls');
  end if;
  v_opts := ripresa.check_options('options', p_options, array['limit', 'currency', 'on_behalf_of', 'reason']);
  v := ripresa.opt(v_opts, 'limit');
  if v is not null then
    v_limit := ripresa.json_int('options.limit', v, 0, 9007199254740991);
  end if;
  v := ripresa.opt(v_opts, 'currency');
  if v is not null then
    v_currency := ripresa.json_text('options.currency', v, 16);
  end if;
  v := ripresa.opt(v_opts, 'on_behalf_of');
  if v is not null then
    v_on_behalf_of := ripresa.json_text('options.on_behalf_of', v, 255);
  end if;
  v := ripresa.opt(v_opts, 'reason');
  if v is not null then
    v_reason := ripresa.json_text('options.reason', v, 1000);
  end if;
  v_now := ripresa.fence_now();
  if v_limit is null then
    -- Without a limit the call changes only an existing budget's currency, under its lock.
    update ripresa.budgets as x set currency = coalesce(v_currency, x.currency), updated_at = v_now
    where x.key = p_key and x.unit = p_unit
    returning x.* into b;
    if b.id is null then
      perform ripresa.invalid('options.limit', 'is required to create a budget');
    end if;
  else
    insert into ripresa.budgets as x (scope, key, unit, budget_limit, currency, created_at, updated_at)
    values ('key', p_key, p_unit, v_limit, v_currency, v_now, v_now)
    on conflict (key, unit) where key is not null do update
      set budget_limit = excluded.budget_limit, currency = coalesce(excluded.currency, x.currency),
          updated_at = excluded.updated_at
    returning x.* into b;
  end if;
  perform ripresa.audit('put_budget', null, v_on_behalf_of,
    jsonb_build_object('key', p_key, 'unit', p_unit, 'limit', b.budget_limit, 'reason', v_reason));
  key := b.key;
  unit := b.unit;
  budget_limit := b.budget_limit;
  spent := b.spent;
  reserved := b.reserved;
  overrun := b.overrun;
  currency := b.currency;
  updated_at := b.updated_at;
  return next;
end $$;

-- The budgets a call of task p_task (its row as lock_lease returned it) is under for the units in
-- p_units: its own task budgets, its root's tree budgets and the key budgets in p_keys, each found
-- by its index (rule g), locked FOR NO KEY UPDATE in id order, so two reservations can't deadlock.
-- At READ COMMITTED the lock returns each row's latest version; at REPEATABLE READ and SERIALIZABLE
-- a budget changed since the snapshot raises 40001 (contract section 3). A key budget committed
-- after the snapshot isn't among them: it applies from the next call.
create function ripresa.budgets_locked(p_task ripresa.tasks, p_units text[], p_keys text[])
returns setof ripresa.budgets
language plpgsql
as $$
begin
  return query
    select b.* from ripresa.budgets as b
    where b.id = any (array(
      select x.id from ripresa.budgets as x where x.owner = p_task.id and x.scope = 'task' and x.unit = any (p_units)
      union all
      select x.id from ripresa.budgets as x
      where x.owner = coalesce(p_task.root_id, p_task.id) and x.scope = 'tree' and x.unit = any (p_units)
      union all
      select x.id from unnest(p_keys) as k(key)
      cross join lateral (select x.id from ripresa.budgets as x where x.key = k.key and x.unit = any (p_units)) as x))
    order by b.id
    for no key update;
end $$;

-- Reserves p_amounts ({"<unit>": n}) for the call at p_seq of the attempt (p_epoch, p_lease_token)
-- on every budget it is under (budgets_locked), all or nothing. Status: reserved (each budget's
-- reserved grew by its unit's amount and a hold names it), exhausted (unit and key of the first
-- budget in id order whose spent + reserved + amount passes its limit, key NULL for a task's or a
-- tree's; nothing is reserved anywhere), exists (this seq already holds this epoch's reservation of
-- these amounts: a repeat after a lost reply; nothing changes) or lease_lost. A call under no
-- budget reserves nothing and answers reserved. 22023 when the seq holds other amounts. p_keys: at
-- most 16 keys of 1 to 255 bytes.
create function ripresa_v1.budget_reserve(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_seq int, p_amounts jsonb, p_keys text[] default '{}')
returns table (status text, unit text, key text)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_lock record;
  v_task ripresa.tasks;
  v_units text[];
  v_keys text[];
  v_held jsonb;
  b record;
  v_ids bigint[] := '{}';
  v_amounts bigint[] := '{}';
begin
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  perform ripresa.check_seq(p_seq);
  perform ripresa.check_budget_amounts('amounts', p_amounts, false);
  if p_keys is not null and (cardinality(p_keys) > 16 or exists (
       select 1 from unnest(p_keys) as k where k is null or octet_length(k) not between 1 and 255)) then
    perform ripresa.invalid('keys', 'must be at most 16 keys of 1 to 255 bytes');
  end if;
  v_units := array(select jsonb_object_keys(p_amounts));
  v_keys := array(select distinct k from unnest(coalesce(p_keys, '{}')) as k order by k);

  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  v_task := v_lock.o_task;
  if v_task.id is null then
    status := 'lease_lost';
    return next;
    return;
  end if;
  -- A repeat: this seq's holds of this epoch, by unit (a later statement under the row lock), read
  -- FOR SHARE at REPEATABLE READ and SERIALIZABLE (contract section 3, "Snapshots"; FD-A's
  -- re-review, RFD1). A hold inserted after such a snapshot wrote the task row lock_lease just
  -- locked (below), and one an attempt's end removed did too (the trigger runs on the row's own
  -- update); a hold a budget_settle deleted after the snapshot is still visible to it, and locking it
  -- raises 40001 (concurrent delete) instead of answering exists with nothing held. The settle
  -- doesn't write the task row for this, which would cost every settle a row update: the lock costs
  -- only a repeat, which meets the rows; the first call finds none. It waits for no one a lease
  -- holder doesn't already wait for: whatever deletes holds holds the task row lock_lease took
  -- first. At READ COMMITTED this statement's snapshot comes after that lock, so a hold a settle
  -- deleted is invisible already, and it locks nothing new (as ripresa.queue_fresh decides).
  if current_setting('transaction_isolation') in ('read committed', 'read uncommitted') then
    v_held := (select jsonb_object_agg(x.unit, y.amount)
               from ripresa.budget_holds as y join ripresa.budgets as x on x.id = y.budget_id
               where y.task_id = p_task_id and y.seq = p_seq and y.epoch = p_epoch);
  else
    v_held := (select jsonb_object_agg(x.unit, h.amount)
               from (select y.budget_id, y.amount from ripresa.budget_holds as y
                     where y.task_id = p_task_id and y.seq = p_seq and y.epoch = p_epoch
                     for share) as h
               join ripresa.budgets as x on x.id = h.budget_id);
  end if;
  if v_held is not null then
    if exists (select 1 from jsonb_each(v_held) as e where (p_amounts ->> e.key)::bigint is distinct from (e.value)::bigint) then
      perform ripresa.invalid('amounts', format('seq %s already holds another reservation', p_seq));
    end if;
    status := 'exists';
    return next;
    return;
  end if;
  for b in select * from ripresa.budgets_locked(v_task, v_units, v_keys) loop
    if b.spent + b.reserved + (p_amounts ->> b.unit)::bigint > b.budget_limit then
      status := 'exhausted';
      unit := b.unit;
      key := b.key;
      return next;
      return;
    end if;
    v_ids := v_ids || b.id;
    v_amounts := v_amounts || (p_amounts ->> b.unit)::bigint;
  end loop;
  if cardinality(v_ids) > 0 then
    update ripresa.budgets as x set reserved = x.reserved + u.amount
    from unnest(v_ids, v_amounts) as u(id, amount) where x.id = u.id;
    insert into ripresa.budget_holds (task_id, seq, budget_id, epoch, amount)
    select p_task_id, p_seq, u.id, p_epoch, u.amount from unnest(v_ids, v_amounts) as u(id, amount);
    -- Every reservation writes the task row, even with budget_held already true: it is the witness
    -- of the attempt's holds (contract section 3, "Snapshots"; review D5). budget_settle decides
    -- from which holds its seq has, and a hold inserted after a REPEATABLE READ or SERIALIZABLE
    -- settle's snapshot is invisible to it; its lock_lease locks this row FOR NO KEY UPDATE, which
    -- raises 40001 when the row changed since the snapshot. A removal is caught by the repeat check's
    -- lock above (a settle's delete) or by this row (the attempt's end). A HOT update (no index holds
    -- budget_held), one per reservation, under the row lock already held.
    update ripresa.tasks as t set budget_held = true where t.id = p_task_id;
  end if;
  status := 'reserved';
  return next;
end $$;

-- Moves holds to spent: each budget of p_holds (budget_id, amount, used) locked in id order and
-- updated once by the sum of its holds (agents.md 2.4, round 2's S1: AgentBudget.tla's ChargeOnce
-- breaks ReservedMatchesHolds), used past amount added to overrun too. The holds are the caller's
-- to delete. Shared by budget_settle (used: the usage reported) and the attempt-end charge (used:
-- the amount, in full).
create function ripresa.budgets_charge(p_ids bigint[], p_amounts bigint[], p_used bigint[]) returns void
language plpgsql
as $$
begin
  perform 1 from ripresa.budgets as x where x.id = any (p_ids) order by x.id for no key update;
  update ripresa.budgets as x
  set reserved = x.reserved - s.amount, spent = least(x.spent + s.used, 9007199254740991),
      overrun = least(x.overrun + s.over, 9007199254740991)
  from (select u.id, sum(u.amount)::bigint as amount, sum(u.used)::bigint as used,
               sum(greatest(u.used - u.amount, 0))::bigint as over
        from unnest(p_ids, p_amounts, p_used) as u(id, amount, used) group by u.id) as s
  where x.id = s.id;
end $$;

-- Settles the call at p_seq of the attempt: its holds of this epoch go to spent at p_usage
-- ({"<unit>": n}; a unit it doesn't name at its whole reservation), usage past the reservation also
-- to overrun; the holds deleted. Status: settled (also when nothing is held: a repeat, or a call
-- under no budget) or lease_lost (a stale attempt's: its holds were charged in full when it ended).
-- SDKs send it with the call's put_checkpoint in one transaction, so a recorded call is settled.
create function ripresa_v1.budget_settle(
  p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_seq int, p_usage jsonb)
returns text
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
declare
  v_lock record;
  v_ids bigint[];
  v_amounts bigint[];
  v_used bigint[];
begin
  perform ripresa.check_lease_args(p_task_id, p_epoch, p_lease_token);
  perform ripresa.check_seq(p_seq);
  perform ripresa.check_budget_amounts('usage', coalesce(p_usage, '{}'), true);
  v_lock := ripresa.lock_lease(p_task_id, p_epoch, p_lease_token);
  if (v_lock.o_task).id is null then
    return 'lease_lost';
  end if;
  select array_agg(h.budget_id order by h.budget_id), array_agg(h.amount order by h.budget_id),
         array_agg(coalesce((p_usage ->> x.unit)::bigint, h.amount) order by h.budget_id)
  into v_ids, v_amounts, v_used
  from ripresa.budget_holds as h join ripresa.budgets as x on x.id = h.budget_id
  where h.task_id = p_task_id and h.seq = p_seq and h.epoch = p_epoch;
  if v_ids is null then
    return 'settled';
  end if;
  perform ripresa.budgets_charge(v_ids, v_amounts, v_used);
  -- A repeated budget_reserve whose snapshot predates this delete locks the deleted holds and
  -- raises 40001 (its repeat check, RFD1).
  delete from ripresa.budget_holds as h where h.task_id = p_task_id and h.seq = p_seq and h.epoch = p_epoch;
  return 'settled';
end $$;

-- Whatever ends an attempt charges its holds in full (agents.md 2.4, "When the attempt ends
-- first"): BEFORE an update that takes a task with budget_held out of running, or to another epoch
-- (a completion, a failure, a release, a suspension, quarantine, cancellation, continue_as_new,
-- tick's reaping of an expired lease), every hold of the ending epoch is charged at its amount,
-- summed by budget, the budgets locked in id order, and the flag cleared on the row being written,
-- in the transaction that ends the attempt. Before E17's move (tasks_zz_final_move, AFTER), so a
-- final task moves with no hold left. Other tasks pay nothing (the WHEN clause).
create function ripresa.tasks_budget_end() returns trigger
language plpgsql
as $$
declare
  v_ids bigint[];
  v_amounts bigint[];
begin
  select array_agg(h.budget_id order by h.budget_id), array_agg(h.amount order by h.budget_id)
  into v_ids, v_amounts
  from ripresa.budget_holds as h where h.task_id = old.id and h.epoch = old.epoch;
  if v_ids is not null then
    perform ripresa.budgets_charge(v_ids, v_amounts, v_amounts);
    delete from ripresa.budget_holds as h where h.task_id = old.id and h.epoch = old.epoch;
  end if;
  new.budget_held := false;
  return new;
end $$;
create trigger tasks_budget_end before update of state, epoch on ripresa.tasks
for each row
when (old.budget_held and old.state = 'running' and (new.state <> 'running' or new.epoch <> old.epoch))
execute function ripresa.tasks_budget_end();

-- A key's budgets, one row a unit, by unit: limit, spent, reserved, overrun, currency. Numbers, not
-- payloads. Observer, administrator.
create function ripresa_v1.budget_status(p_key text)
returns table (unit text, budget_limit bigint, spent bigint, reserved bigint, overrun bigint, currency text)
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
begin
  perform ripresa.check_text('key', p_key, 255);
  return query
    select b.unit, b.budget_limit, b.spent, b.reserved, b.overrun, b.currency
    from ripresa.budgets as b where b.key = p_key
    order by b.unit;
end $$;

-- A task's budgets for task_detail (932): its own (task, and tree for a root) and, for a
-- descendant, its root's tree budgets, as {"scope", "unit", "limit", "spent", "reserved", "overrun",
-- "currency"}, by scope and unit: at most 8 rows, read in that order from budgets_owner (owner,
-- scope, unit), never sorted (the plan guard: no sort over a growing table). Its own only when
-- p_owner (the row's budget_owner, set by the enqueue or spawn that created them), its root's only
-- for a descendant, so the detail of a root without budgets doesn't read or lock ripresa.budgets.
-- A descendant's own are task budgets only (check_budgets_option), so its own, then its root's
-- tree budgets, are in scope order.
create function ripresa.task_budgets(p_id uuid, p_root uuid, p_owner boolean) returns jsonb
language plpgsql stable
as $$
declare
  v jsonb := '[]';
begin
  if p_owner then
    v := coalesce((select jsonb_agg(jsonb_build_object('scope', b.scope, 'unit', b.unit, 'limit', b.budget_limit,
                     'spent', b.spent, 'reserved', b.reserved, 'overrun', b.overrun, 'currency', b.currency))
                   from (select x.* from ripresa.budgets as x where x.owner = p_id
                         order by x.scope, x.unit) as b), '[]');
  end if;
  if p_root is not null and p_root <> p_id then
    v := v || coalesce((select jsonb_agg(jsonb_build_object('scope', b.scope, 'unit', b.unit, 'limit', b.budget_limit,
                          'spent', b.spent, 'reserved', b.reserved, 'overrun', b.overrun, 'currency', b.currency))
                        from (select x.* from ripresa.budgets as x where x.owner = p_root and x.scope = 'tree'
                              order by x.unit) as b), '[]');
  end if;
  return v;
end $$;
