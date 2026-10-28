-- The end of the install: lock the schemas down and record the installation.
-- Contract: docs/design/core-contract.md, section 1 and "Roles, privileges and audit".

-- PUBLIC can use nothing in Ripresa's schemas: no schema, no table, no function. Clients reach
-- the API only through the roles configure_grants (960_roles.sql) maps onto their own roles.
revoke all on schema ripresa from public;
revoke all on schema ripresa_v1 from public;
revoke all on all functions in schema ripresa from public;
revoke all on all functions in schema ripresa_v1 from public;
revoke all on all tables in schema ripresa from public;
revoke all on all tables in schema ripresa_v1 from public;
revoke all on all sequences in schema ripresa from public;
revoke all on all sequences in schema ripresa_v1 from public;

-- Then everything else in the two schemas, by the convergence configure_grants runs
-- (960_roles.sql): PUBLIC's default USAGE on types, which no ALL ... IN SCHEMA form reaches, and
-- at an upgrade (E17) the stored role mapping, applied to the new functions.
do $$
begin
  update ripresa.grants_lock set calls = calls + 1;
  perform * from ripresa.apply_grants();
end $$;

-- Functions are executable by PUBLIC by default, and a per-schema default can't revoke that: only
-- the installing role's global default can. So no function this role creates in this database
-- later (an upgrade's, or one added by hand) is executable by PUBLIC either. That includes its
-- functions in other schemas of this database: grant those explicitly.
alter default privileges revoke execute on functions from public;
alter default privileges revoke all on schemas from public;

-- The end-of-install assertion: an install that would leave anything in Ripresa's schemas open to
-- PUBLIC fails. Upgrades (E17) end with the same check; scripts/check-sql.sh and the access-matrix
-- test make it too.
do $$
declare
  v_open text;
begin
  select string_agg(x.object, ', ' order by x.object) into v_open from (
    select 'schema ' || n.nspname as object
    from pg_namespace as n
    where n.nspname in ('ripresa', 'ripresa_v1')
      and (has_schema_privilege('public', n.oid, 'usage') or has_schema_privilege('public', n.oid, 'create'))
    union all
    select 'function ' || p.oid::regprocedure::text
    from pg_proc as p
    where p.pronamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
      and has_function_privilege('public', p.oid, 'execute')
    union all
    select 'relation ' || c.oid::regclass::text
    from pg_class as c
    where c.relnamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
      and case
            when c.relkind in ('r', 'p', 'v', 'm', 'f')
              then has_table_privilege('public', c.oid, 'select,insert,update,delete,truncate,references,trigger')
            when c.relkind = 'S'
              then has_sequence_privilege('public', c.oid, 'usage,select,update')
          end
    union all
    select 'type ' || t.oid::regtype::text
    from pg_type as t
    where t.typnamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)
      and has_type_privilege('public', t.oid, 'usage')
    union all
    select 'default privileges of ' || current_user
    where not exists (
      select 1 from pg_default_acl as d
      where d.defaclrole = current_user::regrole and d.defaclnamespace = 0 and d.defaclobjtype = 'f'
        and not exists (select 1 from aclexplode(d.defaclacl) as a where a.grantee = 0))
  ) as x;
  if v_open is not null then
    raise exception using errcode = '42501',
      message = format('install: PUBLIC must have no privilege in Ripresa''s schemas, but has: %s', v_open);
  end if;
end $$;

-- The installation record, from settings the installing session passes with set_config(...,
-- true) inside the install transaction:
--   ripresa.install_test         'on' marks a test install, where ripresa.fake_now moves the clock
--                                (the e2e harness's template); absent or 'off' for every other
--   ripresa.install_source_hash  a hash of the installed sources (E17), recorded as given
do $$
declare
  v_test text := coalesce(current_setting('ripresa.install_test', true), '');
  v_hash text := nullif(current_setting('ripresa.install_source_hash', true), '');
begin
  if v_test not in ('', 'on', 'off') then
    raise exception using errcode = '22023', message = 'ripresa.install_test: must be on or off';
  end if;
  if v_hash is not null and v_hash !~ '^[0-9A-Za-z._:+/=-]{1,128}$' then
    raise exception using errcode = '22023',
      message = 'ripresa.install_source_hash: must be 1 to 128 characters of [0-9A-Za-z._:+/=-]';
  end if;
  insert into ripresa.installation (protocol, source_hash, installed_at, test_install)
  values (1, v_hash, ripresa.now(), v_test = 'on');
end $$;

-- Exactly one installation row.
create unique index installation_one_row on ripresa.installation ((true));
