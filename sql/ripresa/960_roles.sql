-- Roles and grants (E20). Contract: docs/design/core-contract.md, "Roles, privileges and audit".
--
-- Ripresa defines five roles but creates no database roles: roles are cluster-wide, and an
-- install touches nothing outside its database. configure_grants maps each Ripresa role onto
-- roles the deployment already has, granting them exactly that role's functions:
--
--   owner          the installing role: owns every object, runs migrations, calls configure_grants
--   producer       enqueues, sends messages, reads results, declares schedules
--   worker         claims, the lease-owned transitions, tick, declares schedules
--   observer       the read-only functions, and every view in ripresa_v1 (E18)
--   administrator  cancels, resumes, reruns, purges, configures queues and notifications, pauses schedules
--
-- Clients never touch tables: every ripresa_v1 function is SECURITY DEFINER with a fixed
-- search_path, and no role but the owner has any privilege in the ripresa schema.

-- The role map, the one place a public function is given to a role: one row per role and
-- function signature in ripresa_v1, written as ripresa.signature_of writes it (the name, then
-- the argument types as format_type names them, comma-separated without spaces). Overloads are
-- separate functions with separate rows: a name gives nothing. A function without a row is
-- callable by the owner only. To place a new function, add its rows here, update the matrix in
-- e2e/tests/security/access.e2e.ts (which fails on any function it doesn't know), and run
-- configure_grants('{}') after installing. Rows for functions that don't exist are inert: the
-- E06 signatures below are placed ahead of that stream's merge.
create table ripresa.role_functions (
  role text not null check (role in ('producer', 'worker', 'observer', 'administrator')),
  signature text not null,
  primary key (role, signature)
);

insert into ripresa.role_functions (role, signature)
select r.role, f.signature
from (values
  -- Every role that connects.
  ('producer,worker,observer,administrator', 'hello(integer,jsonb)'),
  ('producer,worker,observer,administrator', 'protocol_range()'),
  -- Which database a connection reaches, so an SDK refuses a transactional step on another one.
  ('producer,worker,observer,administrator', 'engine_database()'),                       -- E08
  -- Producers, and observers for the reads.
  ('producer', 'enqueue(text,text,jsonb,jsonb)'),
  ('producer', 'enqueue_many(jsonb)'),
  ('producer,observer', 'task(uuid)'),
  ('producer,administrator', 'cancel(uuid,jsonb)'),
  ('producer', 'result_channel(uuid)'),
  ('producer', 'watch_result(uuid)'),
  ('producer,worker', 'ping_listener(text)'),
  ('producer', 'send(jsonb,text,jsonb)'),                                                -- E06
  -- A child wait's per-child results: workers page them when they replay the wait, and they're
  -- task results, which producers and observers read like task's.
  ('producer,worker,observer', 'wait_results(uuid,integer,integer,integer)'),            -- E06
  -- Workers.
  ('worker', 'register_worker(uuid,jsonb)'),
  ('worker', 'heartbeat_worker(uuid,boolean)'),
  ('worker', 'claim(uuid,text,jsonb,integer,integer)'),
  ('worker', 'renew(uuid,jsonb,integer)'),
  ('worker', 'complete(uuid,bigint,uuid,jsonb)'),
  ('worker', 'fail(uuid,bigint,uuid,jsonb,boolean)'),
  ('worker', 'release(uuid,bigint,uuid)'),
  ('worker', 'acknowledge_cancel(uuid,bigint,uuid)'),
  ('worker', 'quarantine(uuid,bigint,uuid,jsonb)'),
  ('worker,observer', 'checkpoints(uuid,integer,integer)'),
  ('worker', 'put_checkpoint(uuid,bigint,uuid,integer,text,text,jsonb)'),
  ('worker', 'transaction_checkpoint(uuid,bigint,uuid,integer,text,jsonb,xid8)'),        -- E08
  ('worker', 'sleep(uuid,bigint,uuid,integer,text,timestamp with time zone,bigint)'),
  ('worker', 'tick(uuid,integer)'),
  ('worker', 'queue_channels(text[])'),
  -- Wake arming (E07): the listener session's calls. Advisory keys need no privilege, so this
  -- grants the protocol, not the keys (docs/security/threat-model.md, T29).
  ('worker', 'wake_arm(text[],jsonb)'),
  ('worker', 'wake_check(text[],jsonb)'),
  ('worker', 'wake_release(text[],text[])'),
  ('worker', 'wake_handover(text[])'),
  -- E06's durable operations, lease-owned: the durable send is a worker's, not a producer's.
  ('worker', 'send(uuid,bigint,uuid,integer,text,jsonb,text,jsonb)'),                   -- E06
  ('worker', 'receive(uuid,bigint,uuid,integer,text,text,bigint)'),                      -- E06
  ('worker', 'spawn(uuid,bigint,uuid,integer,text,text,jsonb,jsonb)'),                   -- E06
  ('worker', 'wait_tasks(uuid,bigint,uuid,integer,text,uuid[],text,bigint,jsonb)'),      -- E06
  ('worker', 'continue_as_new(uuid,bigint,uuid,jsonb,jsonb)'),                           -- E06
  -- E11: a patch is lease-owned; a replay's outline is read without a lease, like checkpoints.
  ('worker', 'patched(uuid,bigint,uuid,integer,text)'),                                  -- E11
  ('worker,observer', 'replay_outline(uuid)'),                                           -- E11
  -- E22: a log or stream append is lease-owned; logs and streams are read without a lease, by a
  -- UI's backend (producer), a dashboard (observer) and a parent agent (worker), as wait_results.
  ('worker', 'log_append(uuid,bigint,uuid,integer,text,jsonb)'),                         -- E22
  ('producer,worker,observer', 'log_entries(uuid,text,bigint,integer)'),                 -- E22
  ('producer,worker,observer', 'log_tail(uuid,text,integer)'),                           -- E22
  ('producer,worker,observer', 'log_head(uuid,text)'),                                   -- E22
  ('worker', 'stream_append(uuid,bigint,uuid,integer,integer,jsonb)'),                   -- E22
  ('producer,worker,observer', 'stream_read(uuid,bigint,integer)'),                      -- E22
  ('producer,worker,observer', 'stream_channel(uuid)'),                                  -- E22
  ('producer,worker,observer', 'watch_stream(uuid,integer)'),                            -- E22
  -- E22: an approval's decision, audited: an application's approval endpoint or an operator.
  ('producer,administrator', 'decide(uuid,text,text,jsonb)'),                            -- E22
  -- E22's budgets: a key budget is an application's or an operator's (audited); reservations and
  -- settlements are lease-owned; the status is numbers, an observer's and an operator's read.
  ('producer,administrator', 'put_budget(text,text,jsonb)'),                             -- E22
  ('worker', 'budget_reserve(uuid,bigint,uuid,integer,jsonb,text[])'),                   -- E22
  ('worker', 'budget_settle(uuid,bigint,uuid,integer,jsonb)'),                           -- E22
  ('observer,administrator', 'budget_status(text)'),                                     -- E22
  -- E11: draining a version, undoing it and its report are an operator's, audited.
  ('administrator', 'drain_version(text,text,integer,jsonb)'),                           -- E11
  ('administrator', 'undrain_version(text,text,integer,jsonb)'),                         -- E11
  ('administrator', 'drain_status(text,text,integer)'),                                  -- E11
  -- E11: the version inventory is an operator read, of counts and ids, without values.
  ('observer,administrator', 'version_inventory(text,integer,jsonb,integer)'),           -- E11
  -- E11: the export returns payloads, values and results: the observer's, never the
  -- administrator's alone (operators act on tasks without reading the data in them).
  ('observer', 'export_page(jsonb,jsonb,integer)'),                                       -- E11
  -- Administrators.
  ('administrator', 'resume(uuid,jsonb)'),
  -- A finished task run again as a new one (CLI slice 6, item 10): an operator's, audited.
  ('administrator', 'rerun(uuid,jsonb)'),
  -- Deleting finished tasks before their time (E17): an operator's, audited.
  ('administrator', 'purge(uuid[],text)'),
  ('administrator', 'put_queue(text,jsonb)'),
  ('administrator', 'configure_notifications(text,jsonb)'),
  -- Schedules (E10). Declaring them is the application's, from whichever process starts it, so
  -- producers and workers both; the owner column scopes reconcile_schedules to the application's
  -- own set.
  ('producer,worker,administrator', 'put_schedule(text,jsonb)'),
  ('producer,worker,administrator', 'reconcile_schedules(text,jsonb)'),
  ('producer,worker,administrator', 'delete_schedule(text,jsonb)'),
  -- Pausing and resuming a schedule is an operator's job.
  ('administrator', 'pause_schedule(text,jsonb)'),
  ('administrator', 'resume_schedule(text,jsonb)'),
  ('producer,observer,administrator', 'schedule(text)'),
  ('producer,observer,administrator', 'schedules(text)'),
  ('producer,observer,administrator', 'next_fire_times(text,integer)'),
  -- Flow control (E09): a queue's limits and what they hold, a read.
  ('producer,observer,administrator', 'flow_status(text,text)'),
  -- A definition's fire times: it stores no schedule and reads no task or schedule (only the
  -- cached time-zone names), so every role that connects.
  ('producer,worker,observer,administrator', 'preview_schedule(jsonb,integer,timestamp with time zone)'),
  -- The CLI and the web UI (E19, 930-940): keyset pages, bounded counts and doctor's reads, for
  -- the operators who watch (observer) and act (administrator).
  ('observer,administrator', 'task_counts(text,integer)'),
  ('observer,administrator', 'list_tasks(text,text,text,jsonb,integer,jsonb)'),
  ('observer,administrator', 'task_detail(uuid)'),
  -- The lookup by idempotency key is the application's read (CLI Astra review 3, B5): it confirms a
  -- guessed business key and names its task, which only a producer's enqueue already admits
  -- (docs/security/threat-model.md, T26); no operator role gets it.
  ('producer', 'find_tasks_by_key(text,text,text)'),
  ('observer,administrator', 'list_queues(text,integer,integer)'),
  ('observer,administrator', 'queue(text)'),
  ('observer,administrator', 'list_workers(boolean,integer,jsonb,integer)'),
  ('observer,administrator', 'list_schedules(text,integer)'),
  ('observer,administrator', 'ready_versions(integer,integer,jsonb)'),
  ('observer,administrator', 'maintenance_lag(integer)'),
  ('observer,administrator', 'schema_migrations(integer,integer)'),
  ('observer,administrator', 'worker_health(integer,integer,integer)'),
  -- E18 (observability): the scrape and the demand read are an observer's (decided).
  ('observer,administrator', 'metrics(text,boolean,boolean)'),
  ('observer,administrator', 'demand(text,integer)'),
  -- E18 round 2: the verdict on one task is an observer's read (design Part 4, Q1).
  ('observer,administrator', 'explain(uuid)'),
  ('administrator', 'recount_metrics(text,jsonb)'),
  -- E17 (B4): the history layout's status, the maintainer's due buckets and what its barriers wait
  -- for, an operator's read (upgrades-and-history.md, B "The status function").
  ('observer,administrator', 'history_status()'),
  -- doctor's check of the caller's own privileges against this map: every role that connects.
  ('producer,worker,observer,administrator', 'role_map()')
) as f (roles, signature)
cross join lateral unnest(string_to_array(f.roles, ',')) as r (role);

-- A function's key in the role map: its name and argument types, the same whatever the session's
-- search_path.
create function ripresa.signature_of(p_function oid) returns text
language sql stable
set search_path = pg_catalog, pg_temp
as $$
  select p.proname || '(' || coalesce((
           select string_agg(format_type(a.type, null), ',' order by a.ord)
           from unnest(p.proargtypes::oid[]) with ordinality as a (type, ord)), '') || ')'
  from pg_proc as p
  where p.oid = p_function
$$;

-- The deployment roles each Ripresa role is mapped onto: configure_grants's state.
create table ripresa.role_grantees (
  role text not null check (role in ('producer', 'worker', 'observer', 'administrator')),
  grantee name not null,
  updated_at timestamptz not null,
  primary key (role, grantee)
);

-- configure_grants's lock: its one row, which every call updates before it reads or changes the
-- mapping or any privilege, so concurrent calls run one after the other and each converges from
-- what the previous one committed. An update, not just a row lock: a call whose snapshot is older
-- than another call's commit (REPEATABLE READ or SERIALIZABLE) then fails with 40001, which the
-- caller reruns, instead of replacing a mapping it can't see.
create table ripresa.grants_lock (
  one boolean primary key default true check (one),
  calls bigint not null default 0
);
insert into ripresa.grants_lock default values;

-- The privileges each kind of object in Ripresa's schemas can carry, as aclexplode names them: the
-- fixed list set_privilege writes into GRANT and REVOKE.
create function ripresa.privileges_of(p_kind text) returns text[]
language sql immutable parallel safe
as $$
  select case p_kind
    when 'schema' then array['USAGE', 'CREATE']
    when 'function' then array['EXECUTE']
    when 'table' then array['SELECT', 'INSERT', 'UPDATE', 'DELETE', 'TRUNCATE', 'REFERENCES', 'TRIGGER', 'MAINTAIN']
    when 'sequence' then array['USAGE', 'SELECT', 'UPDATE']
    when 'type' then array['USAGE']
  end
$$;

-- The one place Ripresa runs dynamic SQL, allow-listed by name in scripts/check-sql.mjs. GRANT and
-- REVOKE take no parameters, so the object, the privilege and the role must be written into the
-- statement, and none of them is text a client supplied: the object is the text PostgreSQL itself
-- produces from an OID (regnamespace, regprocedure, regclass or regtype: quoted, and qualified
-- unless the fixed search_path finds that very object), the privilege a keyword checked against
-- the fixed list of the object's kind, and the role an existing role's name quoted with %I, or
-- PUBLIC (only ever revoked from) when p_grantee is 0. Every other word comes from a fixed list.
-- apply_grants, its only caller, passes OIDs and privilege names it read from the catalogs.
create function ripresa.set_privilege(p_action text, p_kind text, p_object oid, p_privilege text, p_grantee oid)
returns void
language plpgsql
as $$
declare
  v_role text;
  v_target text;
begin
  if p_grantee = 0 then
    if p_action = 'grant' then
      raise exception 'ripresa.set_privilege: never grants to PUBLIC';
    end if;
    v_role := 'public';
  else
    select format('%I', r.rolname) into v_role from pg_roles as r where r.oid = p_grantee;
    if v_role is null then
      raise exception 'ripresa.set_privilege: no role with oid %', p_grantee;
    end if;
  end if;
  if not coalesce(p_privilege = any (ripresa.privileges_of(p_kind)), false) then
    raise exception 'ripresa.set_privilege: % is not a privilege of a %', p_privilege, p_kind;
  end if;
  v_target := case p_kind
    when 'schema' then 'schema ' || p_object::regnamespace::text
    when 'function' then 'routine ' || p_object::regprocedure::text
    when 'table' then 'table ' || p_object::regclass::text
    when 'sequence' then 'sequence ' || p_object::regclass::text
    when 'type' then 'type ' || p_object::regtype::text
  end;
  case p_action
    when 'grant' then
      execute format('grant %s on %s to %s', p_privilege, v_target, v_role);
    when 'revoke' then
      execute format('revoke %s on %s from %s cascade', p_privilege, v_target, v_role);
    when 'revoke grant option' then
      execute format('revoke grant option for %s on %s from %s cascade', p_privilege, v_target, v_role);
    else
      raise exception 'ripresa.set_privilege: unknown action %', p_action;
  end case;
end $$;

-- Every privilege held on an object in Ripresa's schemas: schemas, functions and procedures,
-- relations, sequences, columns (kind 'column', object the relation) and types. An object whose
-- ACL is NULL has PostgreSQL's default for its kind (acldefault), which gives PUBLIC EXECUTE on
-- functions and USAGE on types: those count as held, since PostgreSQL applies them. Array and
-- multirange types are left out: PostgreSQL checks their element's or range's privileges instead.
create function ripresa.present_privileges()
returns table (kind text, object oid, owner oid, grantor oid, grantee oid, privilege text, grantable boolean)
language sql stable
as $$
  select 'schema', n.oid, n.nspowner, a.grantor, a.grantee, a.privilege_type, a.is_grantable
  from pg_namespace as n
  cross join lateral aclexplode(coalesce(n.nspacl, acldefault('n', n.nspowner))) as a
  where n.nspname in ('ripresa', 'ripresa_v1')
  union all
  select 'function', p.oid, p.proowner, a.grantor, a.grantee, a.privilege_type, a.is_grantable
  from pg_proc as p
  cross join lateral aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) as a
  where p.pronamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
  union all
  select case when c.relkind = 'S' then 'sequence' else 'table' end, c.oid, c.relowner,
         a.grantor, a.grantee, a.privilege_type, a.is_grantable
  from pg_class as c
  cross join lateral aclexplode(coalesce(c.relacl, acldefault(case when c.relkind = 'S' then 's'::"char" else 'r'::"char" end, c.relowner))) as a
  where c.relnamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
    and c.relkind in ('r', 'p', 'v', 'm', 'f', 'S')
  union all
  select 'column', c.oid, c.relowner, a.grantor, a.grantee, a.privilege_type, a.is_grantable
  from pg_class as c
  join pg_attribute as att on att.attrelid = c.oid and att.attnum > 0 and not att.attisdropped
  cross join lateral aclexplode(att.attacl) as a
  where c.relnamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
  union all
  select 'type', t.oid, t.typowner, a.grantor, a.grantee, a.privilege_type, a.is_grantable
  from pg_type as t
  cross join lateral aclexplode(coalesce(t.typacl, acldefault('T', t.typowner))) as a
  where t.typnamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
    and t.typtype <> 'm'
    and not (t.typelem <> 0 and t.typsubscript = 'array_subscript_handler'::regproc)
$$;

-- How configure_grants names an object: schema-qualified, whatever the search_path.
create function ripresa.object_label(p_kind text, p_object oid) returns text
language sql stable
set search_path = pg_catalog, pg_temp
as $$
  select case p_kind
    when 'schema' then 'schema ' || p_object::regnamespace::text
    when 'function' then 'function ' || p_object::regprocedure::text
    when 'type' then 'type ' || p_object::regtype::text
    when 'sequence' then 'sequence ' || p_object::regclass::text
    else (select case c.relkind when 'v' then 'view ' when 'm' then 'materialized view '
                                when 'f' then 'foreign table ' else 'table ' end
          from pg_class as c where c.oid = p_object) || p_object::regclass::text
  end
$$;

-- What makes the privileges in Ripresa's schemas exactly what the mapping says, in three stages
-- that apply_grants runs one after the other, reading the catalogs again before each:
--   1. no one but an object's owner keeps a grant option: revoking one cascades to whatever its
--      holder granted with it, so every privilege left was granted by the owner;
--   2. no one but the owner keeps a column privilege: revoking the relation's privilege of the
--      same type revokes it on every column (stage 3 grants back a wanted relation privilege);
--   3. each mapped role holds USAGE on ripresa_v1, EXECUTE on its Ripresa roles' functions and,
--      for observers, SELECT on the views there; every other privilege anyone but the owner
--      holds, PUBLIC's included, is revoked, and every wanted one that's missing is granted.
-- When it returns nothing, the privileges are exact.
create function ripresa.privilege_changes()
returns table (stage int, action text, kind text, object oid, privilege text, grantee oid, grantee_name text, label text)
language sql stable
as $$
  with present as (
    select * from ripresa.present_privileges() as x where x.grantee <> x.owner
  ),
  mapped as (
    select g.role, ro.oid as grantee
    from ripresa.role_grantees as g join pg_roles as ro on ro.rolname = g.grantee
  ),
  wanted as (
    select m.grantee, 'function'::text as kind, p.oid as object, 'EXECUTE'::text as privilege
    from mapped as m
    join ripresa.role_functions as f on f.role = m.role
    join pg_proc as p on p.pronamespace = 'ripresa_v1'::regnamespace and ripresa.signature_of(p.oid) = f.signature
    union
    select m.grantee, 'table', c.oid, 'SELECT'
    from mapped as m
    join pg_class as c on c.relnamespace = 'ripresa_v1'::regnamespace and c.relkind in ('v', 'm')
    where m.role = 'observer'
    union
    select m.grantee, 'schema', 'ripresa_v1'::regnamespace::oid, 'USAGE' from mapped as m
  ),
  changes as (
    select 1 as stage, 'revoke grant option' as action,
           case when p.kind = 'column' then 'table' else p.kind end as kind, p.object, p.privilege, p.grantee
    from present as p where p.grantable
    union
    select 2, 'revoke', 'table', p.object, p.privilege, p.grantee
    from present as p where p.kind = 'column'
    union
    select 3, 'revoke', p.kind, p.object, p.privilege, p.grantee
    from present as p
    where p.kind <> 'column'
      and not exists (select 1 from wanted as w
                      where (w.grantee, w.kind, w.object, w.privilege) = (p.grantee, p.kind, p.object, p.privilege))
    union
    select 3, 'grant', w.kind, w.object, w.privilege, w.grantee
    from wanted as w
    where not exists (select 1 from present as p
                      where (p.grantee, p.kind, p.object, p.privilege) = (w.grantee, w.kind, w.object, w.privilege))
  )
  select c.stage, c.action, c.kind, c.object, c.privilege, c.grantee,
         case when c.grantee = 0 then 'PUBLIC'
              else (select ro.rolname::text from pg_roles as ro where ro.oid = c.grantee) end,
         case when c.stage = 2 then 'columns of ' else '' end || ripresa.object_label(c.kind, c.object)
  from changes as c
$$;

-- The owner check: every object in Ripresa's schemas belongs to the schemas' owner (the owner of
-- ripresa), or this fails (42501) naming each one that doesn't, with its owner, ten at most. Every
-- kind of object a schema holds that has an owner: both schemas themselves, relations of every kind
-- (indexes and composite types included), routines, types (arrays and multiranges included),
-- operators, operator classes and families, collations, conversions, text search configurations
-- and dictionaries, statistics objects, and extensions whose objects live there. Another role's
-- object there is that role's to replace or alter, and its privileges only that role can change, so
-- no convergence can make them exact. Its callers: apply_grants (configure_grants, migration_finish),
-- and every migration report that converges, before anything else (migration_converge, 973), so a
-- step that gives an object away commits nothing even when every ACL is as it found it.
-- p_caller names the caller in the message.
create function ripresa.owner_check(p_caller text) returns void
language plpgsql stable
set search_path = pg_catalog, pg_temp
as $$
declare
  v_owner oid;
  v_wrong text[];
begin
  select n.nspowner into v_owner from pg_namespace as n where n.nspname = 'ripresa';
  with objects (class, object, owner) as (
    select 'pg_namespace'::regclass, n.oid, n.nspowner from pg_namespace as n where n.nspname in ('ripresa', 'ripresa_v1')
    union all
    select 'pg_class'::regclass, c.oid, c.relowner from pg_class as c
    where c.relnamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
    union all
    select 'pg_proc'::regclass, p.oid, p.proowner from pg_proc as p
    where p.pronamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
    union all
    select 'pg_type'::regclass, t.oid, t.typowner from pg_type as t
    where t.typnamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
    union all
    select 'pg_operator'::regclass, o.oid, o.oprowner from pg_operator as o
    where o.oprnamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
    union all
    select 'pg_opclass'::regclass, o.oid, o.opcowner from pg_opclass as o
    where o.opcnamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
    union all
    select 'pg_opfamily'::regclass, o.oid, o.opfowner from pg_opfamily as o
    where o.opfnamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
    union all
    select 'pg_collation'::regclass, o.oid, o.collowner from pg_collation as o
    where o.collnamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
    union all
    select 'pg_conversion'::regclass, o.oid, o.conowner from pg_conversion as o
    where o.connamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
    union all
    select 'pg_ts_config'::regclass, o.oid, o.cfgowner from pg_ts_config as o
    where o.cfgnamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
    union all
    select 'pg_ts_dict'::regclass, o.oid, o.dictowner from pg_ts_dict as o
    where o.dictnamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
    union all
    select 'pg_statistic_ext'::regclass, o.oid, o.stxowner from pg_statistic_ext as o
    where o.stxnamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
    union all
    select 'pg_extension'::regclass, o.oid, o.extowner from pg_extension as o
    where o.extnamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
  ),
  labels (label) as (
    select format('%s (%s)', pg_describe_object(x.class, x.object, 0), coalesce(r.rolname::text, x.owner::text))
    from objects as x left join pg_roles as r on r.oid = x.owner
    where x.owner <> v_owner
  )
  select array_agg(l.label order by l.label) into v_wrong from labels as l;
  if v_wrong is not null then
    raise exception using errcode = '42501',
      message = format('%s: these objects in Ripresa''s schemas belong to another role than their owner %s, so their privileges '
                       'can''t be made exact: %s%s', p_caller, v_owner::regrole, array_to_string(v_wrong[1:10], ', '),
                       case when cardinality(v_wrong) > 10 then format(', and %s more', cardinality(v_wrong) - 10) else '' end),
      hint = 'Give them to the owner (ALTER ... OWNER TO), or drop them, then try again.';
  end if;
end $$;

-- Makes every privilege in Ripresa's schemas exactly what the mapping says (privilege_changes),
-- and fails (42501) when it can't: an object there that the owner doesn't own (owner_check), whose
-- privileges only its own owner can change, or anything left over afterwards. Rows for roles that
-- no longer exist are forgotten first. Returns each change: action (grant, revoke, revoke grant
-- option or forget), grantee, privilege (lowercase; null for forget), and the object.
create function ripresa.apply_grants()
returns table (action text, grantee text, privilege text, object text)
language plpgsql
as $$
#variable_conflict use_column
declare
  v_problem text;
  r record;
begin
  perform ripresa.owner_check('configure_grants');

  for r in
    delete from ripresa.role_grantees as g
    where not exists (select 1 from pg_roles as ro where ro.rolname = g.grantee)
    returning g.grantee, g.role
  loop
    action := 'forget';
    grantee := r.grantee;
    privilege := null;
    object := 'role ' || r.role;
    return next;
  end loop;

  for v_stage in 1 .. 3 loop
    for r in
      select * from ripresa.privilege_changes() as c where c.stage = v_stage
      -- Revokes before grants, the schema's last, then by grantee and object.
      order by c.action = 'grant', c.kind = 'schema', c.grantee_name, c.label, c.privilege
    loop
      perform ripresa.set_privilege(r.action, r.kind, r.object, r.privilege, r.grantee);
      action := r.action;
      grantee := r.grantee_name;
      privilege := lower(r.privilege);
      object := r.label;
      return next;
    end loop;
  end loop;

  select string_agg(format('%s %s on %s for %s', c.action, lower(c.privilege), c.label, c.grantee_name), '; ')
  into v_problem from ripresa.privilege_changes() as c;
  if v_problem is not null then
    raise exception using errcode = '42501',
      message = format('configure_grants: the privileges in Ripresa''s schemas did not converge: %s', v_problem);
  end if;
end $$;

-- Maps Ripresa's roles onto the deployment's roles and applies the result (contract, "Roles,
-- privileges and audit").
-- p_mapping: {"producer": [role names], "worker": [...], "observer": [...], "administrator":
-- [...]}; a key that's present replaces that role's list, an absent key keeps it, so
-- configure_grants('{}') re-applies the current mapping after an upgrade. A role name must be an
-- existing role, not the owner and not a predefined pg_ role; at most 100 per Ripresa role.
-- Options: on_behalf_of (1–255 bytes) and reason (1–1,000 bytes). Audited. Owner only.
create function ripresa_v1.configure_grants(p_mapping jsonb, p_options jsonb default '{}')
returns table (action text, grantee text, privilege text, object text)
language plpgsql security definer
set search_path = pg_catalog, ripresa, pg_temp
as $$
#variable_conflict use_column
declare
  v_now timestamptz := ripresa.now();
  v_mapping jsonb;
  v_opts jsonb;
  v jsonb;
  v_on_behalf_of text;
  v_reason text;
  v_owner oid;
  v_role text;
  v_list jsonb;
  v_name text;
  v_found record;
  v_changes int := 0;
  r record;
begin
  select n.nspowner into v_owner from pg_namespace as n where n.nspname = 'ripresa_v1';
  v_mapping := ripresa.check_options('mapping', p_mapping, array['producer', 'worker', 'observer', 'administrator']);
  v_opts := ripresa.check_options('options', p_options, array['on_behalf_of', 'reason']);
  v := ripresa.opt(v_opts, 'on_behalf_of');
  if v is not null then
    v_on_behalf_of := ripresa.json_text('options.on_behalf_of', v, 255);
  end if;
  v := ripresa.opt(v_opts, 'reason');
  if v is not null then
    v_reason := ripresa.json_text('options.reason', v, 1000);
  end if;
  -- Everything is checked before anything changes.
  for v_role, v_list in select e.key, e.value from jsonb_each(v_mapping) as e where e.value <> 'null' loop
    if jsonb_typeof(v_list) <> 'array' or jsonb_array_length(v_list) > 100 then
      perform ripresa.invalid('mapping.' || v_role, 'must be an array of at most 100 role names');
    end if;
    for i in 0 .. jsonb_array_length(v_list) - 1 loop
      v_name := ripresa.json_text(format('mapping.%s[%s]', v_role, i), v_list -> i, 63);
      select ro.oid, ro.rolname into v_found from pg_roles as ro where ro.rolname = v_name;
      if v_found.oid is null then
        perform ripresa.invalid(format('mapping.%s[%s]', v_role, i), 'must name an existing role');
      elsif v_found.oid = v_owner then
        perform ripresa.invalid(format('mapping.%s[%s]', v_role, i), 'is the owner, which can already call everything');
      elsif v_found.rolname like 'pg\_%' then
        perform ripresa.invalid(format('mapping.%s[%s]', v_role, i), 'must not be a predefined role');
      end if;
    end loop;
  end loop;

  -- One call at a time, from here to its commit (see ripresa.grants_lock).
  update ripresa.grants_lock set calls = calls + 1;

  for v_role, v_list in select e.key, e.value from jsonb_each(v_mapping) as e where e.value <> 'null' loop
    delete from ripresa.role_grantees as g where g.role = v_role;
    insert into ripresa.role_grantees (role, grantee, updated_at)
    select distinct v_role, x.name, v_now from jsonb_array_elements_text(v_list) as x (name);
  end loop;

  for r in select * from ripresa.apply_grants() loop
    action := r.action;
    grantee := r.grantee;
    privilege := r.privilege;
    object := r.object;
    v_changes := v_changes + 1;
    return next;
  end loop;

  perform ripresa.audit('configure_grants', null, v_on_behalf_of, jsonb_build_object(
    'mapping', (select coalesce(jsonb_object_agg(m.role, m.grantees), '{}') from (
                  select g.role, jsonb_agg(g.grantee order by g.grantee) as grantees
                  from ripresa.role_grantees as g group by g.role) as m),
    'changes', v_changes, 'reason', v_reason));
end $$;
