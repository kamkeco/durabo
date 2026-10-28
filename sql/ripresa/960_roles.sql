-- Roles and grants (E20). Contract: docs/design/core-contract.md, "Roles, privileges and audit".
--
-- Ripresa defines five roles but creates no database roles: roles are cluster-wide, and an
-- install touches nothing outside its database. configure_grants maps each Ripresa role onto
-- roles the deployment already has, granting them exactly that role's functions:
--
--   owner          the installing role: owns every object, runs migrations, calls configure_grants
--   producer       enqueues, sends messages, reads results
--   worker         claims, the lease-owned transitions, tick
--   observer       the read-only functions, and every view in ripresa_v1 (E18)
--   administrator  cancels, resumes, configures queues and notifications
--
-- Clients never touch tables: every ripresa_v1 function is SECURITY DEFINER with a fixed
-- search_path, and no role but the owner has any privilege in the ripresa schema.

-- The role map, the one place a public function is given to a role: one row per role and
-- function name in ripresa_v1 (every overload of the name). A function without a row is callable
-- by the owner only. To place a new function, add its rows here, update the matrix in
-- e2e/tests/security/access.e2e.ts (which fails on any function it doesn't know), and run
-- configure_grants('{}') after installing. Rows for functions that don't exist are inert: the
-- E06 names below are placed ahead of that stream's merge.
create table ripresa.role_functions (
  role text not null check (role in ('producer', 'worker', 'observer', 'administrator')),
  function_name text not null,
  primary key (role, function_name)
);

insert into ripresa.role_functions (role, function_name)
select r.role, f.name
from (values
  -- Every role that connects.
  ('producer,worker,observer,administrator', 'hello'),
  ('producer,worker,observer,administrator', 'protocol_range'),
  -- Producers.
  ('producer', 'enqueue'),
  ('producer', 'enqueue_many'),
  ('producer,observer', 'task'),
  ('producer,administrator', 'cancel'),
  ('producer', 'result_channel'),
  ('producer,worker', 'ping_listener'),
  ('producer,worker', 'send'),                 -- E06
  -- Workers.
  ('worker', 'register_worker'),
  ('worker', 'heartbeat_worker'),
  ('worker', 'claim'),
  ('worker', 'renew'),
  ('worker', 'complete'),
  ('worker', 'fail'),
  ('worker', 'release'),
  ('worker', 'acknowledge_cancel'),
  ('worker', 'quarantine'),
  ('worker,observer', 'checkpoints'),
  ('worker', 'put_checkpoint'),
  ('worker', 'sleep'),
  ('worker', 'tick'),
  ('worker', 'queue_channels'),
  ('worker', 'receive'),                       -- E06
  ('worker', 'spawn'),                         -- E06
  ('worker', 'wait_tasks'),                    -- E06
  ('worker', 'continue_as_new'),               -- E06
  -- Administrators.
  ('administrator', 'resume'),
  ('administrator', 'put_queue'),
  ('administrator', 'configure_notifications')
) as f (roles, name)
cross join lateral unnest(string_to_array(f.roles, ',')) as r (role);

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

-- The one place Ripresa runs dynamic SQL, allow-listed by name in scripts/check-sql.sh. GRANT and
-- REVOKE take no parameters, so the object and the role must be written into the statement: the
-- object as the text PostgreSQL itself produces from an OID (regprocedure or regclass:
-- schema-qualified and quoted), the role as an existing role's name quoted with %I, or PUBLIC
-- (only ever revoked) when p_grantee is 0. Every keyword comes from a fixed list.
create function ripresa.set_privilege(p_grant boolean, p_kind text, p_object oid, p_grantee oid)
returns void
language plpgsql
as $$
declare
  v_role name;
  v_privilege text;
  v_target text;
begin
  if p_grantee = 0 and p_grant then
    raise exception 'ripresa.set_privilege: never grants to PUBLIC';
  end if;
  if p_grantee <> 0 then
    select r.rolname into v_role from pg_roles as r where r.oid = p_grantee;
    if v_role is null then
      raise exception 'ripresa.set_privilege: no role with oid %', p_grantee;
    end if;
  end if;
  case p_kind
    when 'function' then
      v_privilege := 'execute';
      v_target := 'function ' || p_object::regprocedure::text;
    when 'view' then
      v_privilege := 'select';
      v_target := 'table ' || p_object::regclass::text;
    when 'schema' then
      v_privilege := 'usage';
      v_target := 'schema ' || p_object::regnamespace::text;
    else
      raise exception 'ripresa.set_privilege: unknown kind %', p_kind;
  end case;
  if p_grant then
    execute format('grant %s on %s to %I', v_privilege, v_target, v_role);
  elsif p_grantee = 0 then
    execute format('revoke %s on %s from public', v_privilege, v_target);
  else
    execute format('revoke %s on %s from %I', v_privilege, v_target, v_role);
  end if;
end $$;

-- Makes the privileges on ripresa_v1 exactly what the mapping says: each mapped role gets USAGE
-- on the schema and EXECUTE on its Ripresa roles' functions, observers SELECT on every view, and
-- everything else granted there to anyone but the owner, PUBLIC included, is revoked. Rows for
-- roles that no longer exist are forgotten. Returns each change: action (grant, revoke or
-- forget), grantee, and the object.
create function ripresa.apply_grants()
returns table (action text, grantee text, object text)
language plpgsql
as $$
#variable_conflict use_column
declare
  v_schema oid := 'ripresa_v1'::regnamespace;
  v_owner oid;
  r record;
begin
  select n.nspowner into v_owner from pg_namespace as n where n.oid = v_schema;
  for r in
    delete from ripresa.role_grantees as g
    where not exists (select 1 from pg_roles as ro where ro.rolname = g.grantee)
    returning g.grantee, g.role
  loop
    action := 'forget';
    grantee := r.grantee;
    object := 'role ' || r.role;
    return next;
  end loop;

  for r in
    with mapped as (
      select g.role, ro.oid as grantee
      from ripresa.role_grantees as g join pg_roles as ro on ro.rolname = g.grantee
    ),
    wanted as (
      select m.grantee, 'function' as kind, p.oid as object
      from mapped as m
      join ripresa.role_functions as f on f.role = m.role
      join pg_proc as p on p.pronamespace = v_schema and p.proname = f.function_name
      union
      select m.grantee, 'view', c.oid
      from mapped as m join pg_class as c on c.relnamespace = v_schema and c.relkind in ('v', 'm')
      where m.role = 'observer'
      union
      select m.grantee, 'schema', v_schema from mapped as m
    ),
    present as (
      select a.grantee, 'function' as kind, p.oid as object
      from pg_proc as p cross join lateral aclexplode(p.proacl) as a
      where p.pronamespace = v_schema and a.privilege_type = 'EXECUTE'
      union
      select a.grantee, 'view', c.oid
      from pg_class as c cross join lateral aclexplode(c.relacl) as a
      where c.relnamespace = v_schema and a.privilege_type = 'SELECT'
      union
      select a.grantee, 'schema', n.oid
      from pg_namespace as n cross join lateral aclexplode(n.nspacl) as a
      where n.oid = v_schema and a.privilege_type = 'USAGE'
    ),
    changes as (
      select false as grant_it, p.* from present as p
      where p.grantee <> v_owner and not exists (
        select 1 from wanted as w where (w.grantee, w.kind, w.object) = (p.grantee, p.kind, p.object))
      union all
      select true, w.* from wanted as w
      where not exists (
        select 1 from present as p where (p.grantee, p.kind, p.object) = (w.grantee, w.kind, w.object))
    )
    select c.grant_it, c.kind, c.object, c.grantee,
           case when c.grantee = 0 then 'PUBLIC' else (select ro.rolname from pg_roles as ro where ro.oid = c.grantee) end
             as grantee_name,
           case c.kind
             when 'function' then 'function ' || c.object::regprocedure::text
             when 'view' then 'view ' || c.object::regclass::text
             else 'schema ' || c.object::regnamespace::text
           end as label
    from changes as c
    -- Revokes before grants, then functions and views before the schema's USAGE.
    order by c.grant_it, c.kind = 'schema', 5, 6
  loop
    perform ripresa.set_privilege(r.grant_it, r.kind, r.object, r.grantee);
    action := case when r.grant_it then 'grant' else 'revoke' end;
    grantee := r.grantee_name;
    object := r.label;
    return next;
  end loop;
end $$;

-- Maps Ripresa's roles onto the deployment's roles and applies the result (contract, "Roles,
-- privileges and audit").
-- p_mapping: {"producer": [role names], "worker": [...], "observer": [...], "administrator":
-- [...]}; a key that's present replaces that role's list, an absent key keeps it, so
-- configure_grants('{}') re-applies the current mapping after an upgrade. A role name must be an
-- existing role, not the owner and not a predefined pg_ role; at most 100 per Ripresa role.
-- Options: on_behalf_of (1–255 bytes) and reason (1–1,000 bytes). Audited. Owner only.
create function ripresa_v1.configure_grants(p_mapping jsonb, p_options jsonb default '{}')
returns table (action text, grantee text, object text)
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
