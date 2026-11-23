-- The end of the install: lock the schemas down and record the installation.
-- Contract: docs/design/core-contract.md, section 1 and "Roles, privileges and audit".
--
-- Every install and upgrade (E17) ends here, so the lock-down is explicit and covers exactly
-- Ripresa's two schemas: the install leaves the installing role's own default privileges, which
-- cover everything it creates anywhere in the database, as they were, unless the deployment asks
-- for that hardening (ripresa.install_harden_defaults, below).

-- The history layout's twins (E17, 070_history.sql) gain every column their live tables gained
-- after them, so the move copies whole rows.
select ripresa.history_mirror();
-- And every public entry starts with the move's marker empty (P1, S2).
select ripresa.history_reset_entries();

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

-- Opt-in database-wide hardening, for an owner role that exists only to own Ripresa: with the
-- install setting ripresa.install_harden_defaults = 'on', the installing role's global default
-- privileges stop giving PUBLIC EXECUTE on the functions and USAGE on the types it creates later,
-- in any schema of this database. A per-schema default can't do that (PUBLIC's EXECUTE comes from
-- the global default), which is why it isn't the default: it changes the role's objects outside
-- Ripresa too. Without it, a function created later in Ripresa's schemas outside an install or
-- upgrade is open to PUBLIC until the next configure_grants revokes it (contract, "Roles,
-- privileges and audit").
do $$
declare
  v_harden text := coalesce(current_setting('ripresa.install_harden_defaults', true), '');
begin
  if v_harden not in ('', 'on', 'off') then
    raise exception using errcode = '22023', message = 'ripresa.install_harden_defaults: must be on or off';
  end if;
  if v_harden = 'on' then
    alter default privileges revoke execute on functions from public;
    alter default privileges revoke usage on types from public;
  end if;
end $$;

-- The end-of-install assertion: an install or upgrade that would leave anything in Ripresa's
-- schemas open to PUBLIC fails (42501). scripts/check-sql.sh and the access-matrix test make the
-- same check. So does one where a role other than the owner holds CREATE on either schema (E17,
-- review R2): migrations' conditions count only the owner's objects. The convergence above revokes
-- such a grant (the installing role's default privileges could make one), and no other session
-- sees the schemas before the install commits, so here it is only asserted; migration_finish (974)
-- refuses it before its convergence, since a migration's steps commit one by one.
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
  ) as x;
  if v_open is not null then
    raise exception using errcode = '42501',
      message = format('install: PUBLIC must have no privilege in Ripresa''s schemas, but has: %s', v_open);
  end if;
  -- PUBLIC is grantee 0, with no pg_roles row (review S1).
  select string_agg(format('schema %s to %s', n.nspname, coalesce(r.rolname::text, 'PUBLIC')), ', '
                    order by n.nspname, coalesce(r.rolname::text, 'PUBLIC')) into v_open
  from pg_namespace as n
  cross join aclexplode(n.nspacl) as a
  left join pg_roles as r on r.oid = a.grantee
  where n.nspname in ('ripresa', 'ripresa_v1') and a.privilege_type = 'CREATE' and a.grantee <> n.nspowner;
  if v_open is not null then
    raise exception using errcode = '42501', message = format(
      'install: only the owner of Ripresa''s schemas (%s) may create objects in them, but CREATE is granted on %s: revoke it',
      ripresa.migration_owner(), v_open);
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
  v_base int;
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
  -- The install is audited in its own transaction (migrate_install, re-review D2-1), whoever runs
  -- it (the CLI, an SDK's installer, the e2e harness's template): its actor is the login
  -- (session_user; a member of the owner that set its role to it is named, not the owner), as for
  -- every migration action; version, the base migration 974 recorded (null on an install from
  -- before E17's machinery, whose files run without 970 to 974).
  if exists (select 1 from pg_class as c where c.relnamespace = 'ripresa'::regnamespace and c.relname = 'migrations') then
    v_base := (select max(m.version) from ripresa.migrations as m where m.recorded_by = 'install');
  end if;
  perform ripresa.audit('migrate_install', null, null,
                        jsonb_build_object('protocol', 1, 'version', v_base, 'test', v_test = 'on'));
end $$;

-- Exactly one installation row.
create unique index installation_one_row on ripresa.installation ((true));
