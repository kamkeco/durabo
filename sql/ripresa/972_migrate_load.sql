-- Migrations (E17): registering a bundle. Contract: docs/design/core-contract.md, "Upgrades and
-- history (E17)". ADR 0009.

-- Registers a bundle, {"format": 1, "migrations": [...]} (contract, "The bundle"), and returns each
-- of its migrations with its state here: installed, adopted, applied, in progress, or registered
-- (new now), then every migration this database has beyond the bundle (newer). Refuses (22023) a
-- bundle that isn't format 1, a migration whose stated checksum isn't its content's (damaged; the
-- checksum is mandatory, review F11), a migration recorded here with another checksum (this
-- database was migrated by a different bundle), and a gap; refuses (55000) a bundle older than a
-- migration a newer bundle registered and didn't finish, which only that bundle's client may run.
create function ripresa.migrate_load(p_bundle jsonb)
returns table (version int, name text, status text)
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
#variable_conflict use_column
declare
  m jsonb;
  i int := 0;
  v_version int;
  v_sum text;
  v_last int;
  v_max int := (select coalesce(max(x.version), 0) from ripresa.migrations as x);
  v_old ripresa.migrations;
begin
  perform ripresa.migration_owner_check();
  perform ripresa.migration_lock_check();
  perform ripresa.migration_bundle_check(p_bundle);
  for m in select e.value from jsonb_array_elements(p_bundle -> 'migrations') with ordinality as e (value, n) order by e.n loop
    i := i + 1;
    perform ripresa.migration_check(m, i = 1, v_last);
    v_version := (m ->> 'version')::int;
    v_last := v_version;
    v_sum := m ->> 'checksum';
    select * into v_old from ripresa.migrations as x where x.version = v_version;
    if found then
      if v_old.checksum <> v_sum then
        raise exception using errcode = '22023', message = format(
          'migration %s (%s) is recorded here with checksum %s; this bundle''s is %s: this database was installed or migrated from a different bundle',
          v_old.version, v_old.name, v_old.checksum, v_sum);
      end if;
      version := v_old.version; name := v_old.name;
      status := case when v_old.recorded_by = 'install' then 'installed'
                     when v_old.recorded_by = 'adopt' then 'adopted'
                     when v_old.applied_at is not null then 'applied'
                     else 'in progress' end;
      return next;
      continue;
    end if;
    if m ? 'adopt' then
      raise exception using errcode = '55000', message = format(
        'migration %s (%s) is a base, recorded by an install or by migrate_adopt; this database %s',
        v_version, m ->> 'name', case when v_max = 0 then 'records no migration: adopt it first'
                                      else format('is at version %s: migrate it with an older release first', v_max) end);
    elsif v_version <= v_max then
      raise exception using errcode = '22023', message = format(
        'migration %s (%s) is missing from this database, which has migrations up to %s', v_version, m ->> 'name', v_max);
    elsif v_version > v_max + 1 then
      raise exception using errcode = '22023', message = format(
        'this database is at version %s and the bundle''s next migration is %s: migrate it with an older release first', v_max, v_version);
    end if;
    insert into ripresa.migrations (version, name, checksum, steps, recorded_by, registered_at)
    values (v_version, m ->> 'name', v_sum, jsonb_array_length(m -> 'steps'), 'load', clock_timestamp());
    insert into ripresa.migration_steps (version, step, kind, statement, verify, cleanup, cleanup_effect, cleanup_if,
                                         message, locks, lock_budget_ms, timeout_ms, estimate)
    select v_version, e.n, e.value ->> 'kind', e.value ->> 'statement', e.value -> 'verify', e.value ->> 'cleanup',
           e.value ->> 'cleanup_effect', e.value -> 'cleanup_if', e.value ->> 'message', e.value ->> 'locks',
           (e.value ->> 'lock_budget_ms')::int, (e.value ->> 'timeout_ms')::int, e.value -> 'estimate'
    from jsonb_array_elements(m -> 'steps') with ordinality as e (value, n);
    v_max := v_version;
    version := v_version; name := m ->> 'name'; status := 'registered';
    return next;
  end loop;
  -- A database ahead of the bundle: an older client has nothing to run, and its SDK works as long
  -- as the protocol range allows. A migration it doesn't ship and that isn't finished is another
  -- matter: only the newer bundle's client may go on with it.
  select * into v_old from ripresa.migrations as x where x.version > v_last and x.applied_at is null order by x.version limit 1;
  if found then
    raise exception using errcode = '55000', message = format(
      'migration %s (%s) was registered by a newer bundle and isn''t finished: finish it with the client of the release that ships it',
      v_old.version, v_old.name);
  end if;
  return query select x.version, x.name, 'newer'::text from ripresa.migrations as x where x.version > v_last order by x.version;
end $$;
