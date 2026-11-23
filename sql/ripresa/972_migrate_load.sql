-- Migrations (E17): registering a bundle. Contract: docs/design/core-contract.md, "Upgrades and
-- history (E17)". ADR 0009.

-- Replaces p_old, a migration recorded here, by p_migration, a bundle's migration of the same
-- version with another checksum, or refuses (review R5). Steps run in order, so a recorded
-- migration that can never complete (a gate on data that never clears, a unique index meeting
-- duplicates) stops every later one, and the machinery itself is upgraded only by migrations: so a
-- release repairs it, in format 1 as 1.0 ships it, by listing the recorded checksum in its
-- corrected migration's replaces. Accepted only while p_old isn't applied (an applied migration is
-- fixed forward, with a new one) and when every step done or started here is the same, member for
-- member, at the same position in p_migration: nothing done is reinterpreted, and an interrupted
-- nontx step keeps its cleanup. A batch step with committed runs is neither: its record says not
-- done, so the replacement's step at its position runs over the rows those runs changed, which
-- the release vouches for. Then the steps neither done nor started are p_migration's, the checksum
-- and name are its, and migration_replacements keeps a row with the deleted steps, attempts and
-- last errors included (review N2). A bundle whose checksum was replaced here is told so, and by
-- which checksum: only that later release's client may go on. migrate_load's own owner and lock
-- checks hold; this checks them too.
create function ripresa.migration_replace(p_old ripresa.migrations, p_migration jsonb) returns void
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
declare
  v_sum text := p_migration ->> 'checksum';
  v_step int;
  v_state text;
  v_by text;
  v_replaced jsonb;
begin
  perform ripresa.migration_owner_check();
  perform ripresa.migration_lock_check();
  if not coalesce((p_migration -> 'replaces') ? p_old.checksum, false) then
    select r.new_checksum into v_by from ripresa.migration_replacements as r
    where r.version = p_old.version and r.old_checksum = v_sum order by r.replaced_at desc limit 1;
    if found then
      raise exception using errcode = '22023', message = format(
        'migration %s (%s): this bundle''s release of it (checksum %s) was replaced here by checksum %s, a later release''s '
        'migration, and is recorded here with checksum %s: migrate with the client of that later release, or a newer one',
        p_old.version, p_old.name, v_sum, v_by, p_old.checksum);
    end if;
    raise exception using errcode = '22023', message = format(
      'migration %s (%s) is recorded here with checksum %s; this bundle''s is %s%s: this database was installed or migrated '
      'from a different bundle', p_old.version, p_old.name, p_old.checksum, v_sum,
      case when p_migration ? 'replaces' then ', whose replaces doesn''t list it' else '' end);
  elsif p_old.applied_at is not null then
    raise exception using errcode = '55000', message = format(
      'migration %s (%s) is applied here with checksum %s, which this bundle''s (%s) replaces: an applied migration is never '
      'replaced; a release fixes it forward with a new migration', p_old.version, p_old.name, p_old.checksum, v_sum);
  end if;
  select s.step, case when s.done_at is not null then 'done' else 'started' end into v_step, v_state
  from ripresa.migration_steps as s
  left join jsonb_array_elements(p_migration -> 'steps') with ordinality as e (value, n) on e.n = s.step
  where s.version = p_old.version and (s.done_at is not null or s.started_at is not null)
    and (e.value is null
         or (s.kind, s.statement, s.verify, s.cleanup, s.cleanup_effect, s.cleanup_if, s.message, s.locks,
             s.lock_budget_ms, s.timeout_ms, s.estimate)
            is distinct from
            (e.value ->> 'kind', e.value ->> 'statement', e.value -> 'verify', e.value ->> 'cleanup',
             e.value ->> 'cleanup_effect', e.value -> 'cleanup_if', e.value ->> 'message', e.value ->> 'locks',
             (e.value ->> 'lock_budget_ms')::int, (e.value ->> 'timeout_ms')::int, e.value -> 'estimate'))
  order by s.step limit 1;
  if found then
    raise exception using errcode = '55000', message = format(
      'migration %s (%s): this bundle''s replacement (checksum %s) changes step %s, which is %s here: a replacement keeps '
      'every step done or started as it is', p_old.version, p_old.name, v_sum, v_step, v_state);
  end if;
  v_replaced := coalesce((select jsonb_agg(to_jsonb(s) - 'version' - 'started_at' - 'done_at' order by s.step)
                          from ripresa.migration_steps as s
                          where s.version = p_old.version and s.done_at is null and s.started_at is null), '[]');
  delete from ripresa.migration_steps as s
  where s.version = p_old.version and s.done_at is null and s.started_at is null;
  insert into ripresa.migration_steps (version, step, kind, statement, verify, cleanup, cleanup_effect, cleanup_if,
                                       message, locks, lock_budget_ms, timeout_ms, estimate)
  select p_old.version, e.n, e.value ->> 'kind', e.value ->> 'statement', e.value -> 'verify', e.value ->> 'cleanup',
         e.value ->> 'cleanup_effect', e.value -> 'cleanup_if', e.value ->> 'message', e.value ->> 'locks',
         (e.value ->> 'lock_budget_ms')::int, (e.value ->> 'timeout_ms')::int, e.value -> 'estimate'
  from jsonb_array_elements(p_migration -> 'steps') with ordinality as e (value, n)
  where not exists (select 1 from ripresa.migration_steps as s where s.version = p_old.version and s.step = e.n);
  update ripresa.migrations as x
  set checksum = v_sum, name = p_migration ->> 'name', steps = jsonb_array_length(p_migration -> 'steps')
  where x.version = p_old.version;
  insert into ripresa.migration_replacements (version, old_checksum, new_checksum, replaced_at, replaced_steps)
  values (p_old.version, p_old.checksum, v_sum, clock_timestamp(), v_replaced);
  -- Audited in migrate_load's transaction, unless a dry run's (migration_record_audit, 970).
  perform ripresa.migration_record_audit('migrate_replace', jsonb_build_object(
    'version', p_old.version, 'old_checksum', p_old.checksum, 'new_checksum', v_sum));
end $$;

-- Registers a bundle, {"format": 1, "migrations": [...]} (contract, "The bundle"), and returns each
-- of its migrations with its state here: installed, adopted, applied, in progress, replaced (a
-- recorded migration replaced by this one, migration_replace), or registered (new now), then every
-- migration this database has beyond the bundle (newer). Refuses (22023) a bundle that isn't
-- format 1, a migration whose stated checksum isn't its content's (damaged; the checksum is
-- mandatory, review F11), a migration recorded here with another checksum that it doesn't replace
-- (this database was migrated by a different bundle), and a gap; refuses (55000) a replacement of
-- an applied migration or of a step done or started, and a bundle older than a migration a newer
-- bundle registered and didn't finish, which only that bundle's client may run.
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
  v_max int;
  v_old ripresa.migrations;
begin
  perform ripresa.migration_level_check('migrate_load');
  perform ripresa.migration_owner_check();
  perform ripresa.migration_lock_check();
  perform ripresa.migration_bundle_check(p_bundle);
  v_max := (select coalesce(max(x.version), 0) from ripresa.migrations as x);
  for m in select e.value from jsonb_array_elements(p_bundle -> 'migrations') with ordinality as e (value, n) order by e.n loop
    i := i + 1;
    perform ripresa.migration_check(m, i = 1, v_last);
    v_version := (m ->> 'version')::int;
    v_last := v_version;
    v_sum := m ->> 'checksum';
    select * into v_old from ripresa.migrations as x where x.version = v_version;
    if found then
      if v_old.checksum <> v_sum then
        perform ripresa.migration_replace(v_old, m);
        version := v_old.version; name := m ->> 'name'; status := 'replaced';
        return next;
        continue;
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
    -- Audited in this call's transaction, unless a dry run's (migration_record_audit, 970).
    perform ripresa.migration_record_audit('migrate_register', jsonb_build_object(
      'version', v_version, 'name', m ->> 'name', 'checksum', v_sum, 'steps', jsonb_array_length(m -> 'steps')));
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
