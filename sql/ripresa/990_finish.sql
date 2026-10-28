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

-- Functions are executable by PUBLIC by default, and a per-schema default can't revoke that: only
-- the installing role's global default can. So no function this role creates in this database
-- later (an upgrade's, or one added by hand) is executable by PUBLIC either. That includes its
-- functions in other schemas of this database: grant those explicitly.
alter default privileges revoke execute on functions from public;
alter default privileges revoke all on schemas from public;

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
