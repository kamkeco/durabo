-- Migrations (E17): the end of every migration, the base migration, and the install's own record.
-- Contract: docs/design/core-contract.md, "Upgrades and history (E17)" and "Roles, privileges and
-- audit". ADR 0009.

-- The end of every migration, as 990_finish.sql ends every install, and the last step of every
-- migration of a bundle (migrate_load refuses one that ends otherwise): PUBLIC loses everything in
-- both schemas, the convergence configure_grants runs is applied with the stored role mapping
-- (so a function the migration placed in ripresa.role_functions reaches the roles mapped onto
-- its Ripresa roles), and the result is asserted. It updates configure_grants' lock row first, so
-- a concurrent configure_grants runs wholly before or after it. Keep it in step with 990.
--
-- Before all that, it refuses while a role other than the owner holds CREATE on either schema
-- (review R2), PUBLIC included (review S1: PUBLIC is grantee 0, which has no pg_roles row, so the
-- join to pg_roles is a left join). Such a role could have created objects between the migration's
-- steps, which run in many transactions; conditions count only the owner's objects, and
-- apply_grants refuses objects another role owns, but the operator must learn of the grant, which
-- the convergence would otherwise revoke without a word. An install runs in one transaction, so
-- 990 only asserts it.
create function ripresa.migration_finish() returns void
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
declare
  v_open text;
begin
  perform ripresa.migration_owner_check();
  select string_agg(format('schema %s to %s', n.nspname, coalesce(r.rolname::text, 'PUBLIC')), ', '
                    order by n.nspname, coalesce(r.rolname::text, 'PUBLIC')) into v_open
  from pg_namespace as n
  cross join aclexplode(n.nspacl) as a
  left join pg_roles as r on r.oid = a.grantee
  where n.nspname in ('ripresa', 'ripresa_v1') and a.privilege_type = 'CREATE' and a.grantee <> n.nspowner;
  if v_open is not null then
    raise exception using errcode = '42501', message = format(
      'migration: only the owner of Ripresa''s schemas (%s) may create objects in them, but CREATE is granted on %s: '
      'revoke it (configure_grants does), then migrate again', ripresa.migration_owner(), v_open);
  end if;
  revoke all on schema ripresa from public;
  revoke all on schema ripresa_v1 from public;
  revoke all on all functions in schema ripresa from public;
  revoke all on all functions in schema ripresa_v1 from public;
  revoke all on all tables in schema ripresa from public;
  revoke all on all tables in schema ripresa_v1 from public;
  revoke all on all sequences in schema ripresa from public;
  revoke all on all sequences in schema ripresa_v1 from public;
  update ripresa.grants_lock set calls = calls + 1;
  perform * from ripresa.apply_grants();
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
  ) as x;
  if v_open is not null then
    raise exception using errcode = '42501',
      message = format('migration: PUBLIC must have no privilege in Ripresa''s schemas, but has: %s', v_open);
  end if;
end $$;

-- The base migration this engine's install is: migration 1, which every install records, and the
-- first migration of every bundle until a release replaces the base (ADR 0009). A base has no
-- steps: a database gets it from an install, or from migrate_adopt for an install from before
-- E17, which adopt describes. sql/migrations/bundle.json carries exactly this migration, checksum
-- included, which e2e/tests/migrations/bundle.e2e.ts checks.
create function ripresa.migration_base() returns jsonb
language sql immutable
set search_path = pg_catalog, pg_temp
as $$
  select x.b || jsonb_build_object('checksum', ripresa.migration_checksum(x.b))
  from (select jsonb_build_object(
          'version', 1,
          'name', 'base: the protocol 1 install',
          'adopt', jsonb_build_object(
            'protocol', 1,
            'requires', jsonb_build_array(
              jsonb_build_object('relation', 'ripresa.installation'),
              jsonb_build_object('function', 'ripresa_v1.hello(integer,jsonb)'))),
          'steps', jsonb_build_array()) as b) as x
$$;

-- The install records itself: on a fresh install, 990 writes the installation row after this
-- file, so there is none yet and this install is the base. Run on an install from before E17
-- (970 to 974 on their own), there is one: nothing is recorded, migrate_adopt checks that install
-- and records it, and what these files created is locked down at once.
do $$
begin
  if not exists (select 1 from ripresa.installation) then
    insert into ripresa.migrations (version, name, checksum, steps, recorded_by, registered_at, applied_at)
    select (x.b ->> 'version')::int, x.b ->> 'name', x.b ->> 'checksum', 0, 'install', clock_timestamp(), clock_timestamp()
    from ripresa.migration_base() as x (b);
  else
    perform ripresa.migration_finish();
  end if;
end $$;
