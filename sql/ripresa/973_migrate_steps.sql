-- Migrations (E17): the loop's engine side. Contract: docs/design/core-contract.md, "Upgrades and
-- history (E17)", "The loop". ADR 0009. Model: specs/MigrationLoop.tla (P4).
--
-- migrate_next hands out one statement at a time; the client runs it and reports. A tx, batch or
-- check step reports in its own transaction (migrate_done), which migrate_begin marked as the
-- step's, so the step and its record commit together. A nontx step runs outside any transaction: migrate_started commits first, so an
-- interruption leaves the step started, and a started step stays started until it is done or the
-- client reports a cleanup that undoes it (migrate_cleaned). For a started step, migrate_next
-- checks the postcondition from the catalogs: when it holds the step is done; when it doesn't, the
-- step's cleanup is handed out (unless cleanup_if says the interruption left nothing to clean
-- up), and after a cleanup that undoes the step its postcondition is checked again before the
-- statement is handed out again (review F3). So a nontx statement never runs again while an
-- earlier run's partial effect is still there.

-- The version of this machinery: its calls and their results (contract, "The loop"). A later
-- machinery is installed by a migration's steps, like any other change (review F11), and keeps
-- every call of this one.
create function ripresa.machinery_version() returns int
language sql immutable parallel safe
as $$ select 1 $$;

-- The schema version: the highest migration applied, from its exact record (ripresa.migration_applied,
-- 970), one row however many migrations are registered (round 7, Astra's CLI review S12).
create function ripresa.schema_version() returns int
language sql stable
set search_path = pg_catalog, pg_temp
as $$ select a.version from ripresa.migration_applied as a where a.one $$;

-- A step a client reports on, locked; it must be the next one. Like every function here that
-- changes something, it checks the owner and the lock itself (review N4), though its callers do.
create function ripresa.migration_step_for(p_version int, p_step int) returns ripresa.migration_steps
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
declare
  s ripresa.migration_steps;
begin
  perform ripresa.migration_owner_check();
  perform ripresa.migration_lock_check();
  select * into s from ripresa.migration_steps as x where x.version = p_version and x.step = p_step for update;
  if not found then
    raise exception using errcode = '22023', message = format('migrations: migration %s has no step %s', p_version, p_step);
  elsif s.done_at is not null then
    raise exception using errcode = '55000', message = format('migrations: migration %s step %s is done already', p_version, p_step);
  elsif exists (select 1 from ripresa.migration_steps as x
                where x.done_at is null and (x.version < p_version or (x.version = p_version and x.step < p_step))) then
    raise exception using errcode = '55000',
      message = format('migrations: migration %s step %s isn''t the next step: ask migrate_next', p_version, p_step);
  end if;
  return s;
end $$;

-- Audits a migration action (contract, "Roles, privileges and audit (E20)" and "Upgrades and
-- history (E17)"; final review D2-1): one ripresa.audit row, written by ripresa.audit in the
-- action's own transaction, so a step rolled back leaves none, naming the authenticated login
-- (session_user: a member of the owner that set its role to it is named, not the owner) and who
-- it acts for (the session's ripresa.on_behalf_of, which the CLI sets from RIPRESA_ON_BEHALF_OF,
-- else the OS user). Details: the step's version, step and kind, then p_details. Never a statement,
-- an error message or a value: a statement can quote data.
create function ripresa.migration_audit(p_action text, p_version int, p_step int, p_kind text, p_details jsonb) returns void
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
begin
  perform ripresa.audit(p_action, null, null,
                        jsonb_build_object('version', p_version, 'step', p_step, 'kind', p_kind) || coalesce(p_details, '{}'));
end $$;

-- Records a step done, and its migration applied with its last step: done or applied. It checks
-- the owner and the lock itself (review N4). It audits the step (migrate_step, p_how: ran, its
-- statement ran and reported; found, a nontx step whose postcondition held already; cleanup, a
-- cleanup that completes it), and the migration applied (migrate_apply: version, name, checksum
-- and steps), in the same transaction.
create function ripresa.migration_step_finish(p_version int, p_step int, p_attempt boolean, p_how text default 'ran') returns text
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
declare
  v_kind text;
  m ripresa.migrations;
begin
  perform ripresa.migration_owner_check();
  perform ripresa.migration_lock_check();
  update ripresa.migration_steps as s
  set done_at = clock_timestamp(), attempts = s.attempts + case when p_attempt then 1 else 0 end
  where s.version = p_version and s.step = p_step
  returning s.kind into v_kind;
  perform ripresa.migration_audit('migrate_step', p_version, p_step, v_kind, jsonb_build_object('how', p_how));
  if exists (select 1 from ripresa.migration_steps as s where s.version = p_version and s.done_at is null) then
    return 'done';
  end if;
  update ripresa.migrations as x set applied_at = clock_timestamp() where x.version = p_version returning * into m;
  perform ripresa.audit('migrate_apply', null, null,
                        jsonb_build_object('version', m.version, 'name', m.name, 'checksum', m.checksum, 'steps', m.steps));
  return 'applied';
end $$;

-- Every report converges the privileges on Ripresa's objects to the role map and asserts them, in
-- the step's own transaction (Astra's E17 B2): migrate_done, a batch's again included, and
-- migrate_cleaned. PostgreSQL gives PUBLIC EXECUTE on a new function, and the mapped roles hold USAGE
-- on ripresa_v1, so a function a step created would otherwise be callable by every role from that
-- step's commit until migration_finish, and for good after a crash between them. A nontx statement
-- or cleanup commits before its report, so format 1 allows there only commands that can't create or
-- alter a routine, a type or a privilege (migration_nontx_problem, 971). The database-wide default
-- privileges stay the operator's choice: a schema's ALTER DEFAULT PRIVILEGES can't take PUBLIC's
-- EXECUTE away.
--
-- First it refuses (42501) while a role other than the owner holds CREATE on the schemas, as
-- migration_finish does, so a grant made during the run stops it instead of being revoked without a
-- word. Then, in a step's transaction, it refuses a step that changed the cluster's roles,
-- memberships, role settings, tablespaces, parameter privileges or databases (migration_cluster_check,
-- below). Then it checks every object's owner (owner_check, 960: 42501 naming each object another
-- role owns), before the fast path below, since a step that gives an object away can leave every
-- ACL as it found it, privilege_changes empty, and the object that role's to replace. Then it
-- updates configure_grants' lock row, so a concurrent configure_grants runs wholly
-- before or after it: in a step whose lock blocks writes, the wait stays within the step's
-- lock_timeout, which the client set for the message holding the statement, this report and COMMIT
-- (55P03, retried). The step's transaction is READ COMMITTED (migrate_begin and the reports refuse
-- the other levels), so each of these statements reads the catalogs as they are when it starts, and
-- the one after the lock sees what a configure_grants that held it committed. apply_grants then
-- runs only when the privileges aren't exact (privilege_changes, read after the
-- lock): the check reads the catalogs as they are, not what the transaction did, so nothing the
-- statement does, in a subtransaction or otherwise, gets past it, and a report with nothing to change
-- reads the privileges once instead of apply_grants' five times and writes no catalog row.
create function ripresa.migration_converge() returns void
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
begin
  perform ripresa.migration_owner_check();
  perform ripresa.migration_create_check();
  perform ripresa.migration_cluster_check();
  perform ripresa.owner_check('migration');
  update ripresa.grants_lock set calls = calls + 1;
  if exists (select 1 from ripresa.privilege_changes()) then
    perform * from ripresa.apply_grants();
  end if;
end $$;

-- The cluster-wide catalogs a step never writes (round 6 had pg_auth_members alone; round 7 the
-- rest, after Astra's S1-R6): roles and their attributes (pg_authid), role memberships
-- (pg_auth_members), role and database settings (pg_db_role_setting: each database's rows and the
-- role-wide ones, setdatabase 0), tablespaces (pg_tablespace), parameter privileges
-- (pg_parameter_acl), databases (pg_database), and comments and security labels on any of them
-- (pg_shdescription, pg_shseclabel). They belong to the operator, and other sessions change them at
-- any moment, so the bundle test can't compare them before and after a migration: every report
-- refuses a step that wrote one instead (migration_cluster_check). pg_shdepend, the cluster's list
-- of dependencies on roles and tablespaces, is left out on purpose: every CREATE of an owned object
-- writes it, in the schemas too. All eight are shared catalogs on 15 to 18, changed row by row
-- through CatalogTupleInsert, CatalogTupleUpdate and CatalogTupleDelete, that is heap_insert,
-- heap_update and heap_delete, which count each row in the backend's pending statistics for the
-- relation, a shared one's under database 0, where pg_stat_get_xact_tuples_* looks too
-- (find_tabstat_entry): so every command that changes one shows in its counts, as pg_auth_members'
-- writes do, a rolled-back subtransaction's included (round 7's probe on 15, 16, 17 and 18).
create function ripresa.migration_cluster_catalogs() returns regclass[]
language sql stable
set search_path = pg_catalog, pg_temp
as $$
  select array['pg_catalog.pg_authid', 'pg_catalog.pg_auth_members', 'pg_catalog.pg_db_role_setting', 'pg_catalog.pg_tablespace',
               'pg_catalog.pg_parameter_acl', 'pg_catalog.pg_database', 'pg_catalog.pg_shdescription',
               'pg_catalog.pg_shseclabel']::regclass[]
$$;

-- How many rows of each of those catalogs this transaction has written (inserted, updated or
-- deleted), in their order, by this backend's counts, subtransactions included, finished ones
-- whether they committed or not. migrate_begin records them when a step's transaction begins, and
-- migration_cluster_check compares.
create function ripresa.migration_cluster_written() returns bigint[]
language sql volatile
set search_path = pg_catalog, pg_temp
as $$
  select array_agg(pg_stat_get_xact_tuples_inserted(c.rel) + pg_stat_get_xact_tuples_updated(c.rel)
                   + pg_stat_get_xact_tuples_deleted(c.rel) order by c.n)
  from unnest(ripresa.migration_cluster_catalogs()) with ordinality as c (rel, n)
$$;

-- Whether this transaction wrote a row of relation p_rel: inserted, updated or deleted one, by this
-- backend's counts (migration_grants_touched says when they can be trusted).
create function ripresa.migration_written(p_rel regclass) returns boolean
language sql volatile
set search_path = pg_catalog, pg_temp
as $$
  select pg_stat_get_xact_tuples_inserted(p_rel) + pg_stat_get_xact_tuples_updated(p_rel)
         + pg_stat_get_xact_tuples_deleted(p_rel) > 0
$$;

-- Whether this transaction may have changed what the convergence checks: a batch's again report
-- converges only then (Astra's E17 B2, "Cost"). Converging every report reads about a thousand
-- buffers, which made each run of a 500-row batch about half again as long; every other report
-- converges always. It reads this backend's counts of the rows its transaction inserted, updated and
-- deleted (the pg_stat_xact_* counts) in every catalog the convergence reads: those the privileges
-- and the role map are made of, those that record the owner of an object in the schemas
-- (owner_check, 960), and the cluster-wide catalogs the cluster check reads
-- (migration_cluster_catalogs). The
-- other catalogs that record who may execute or use something can't change access to an object in
-- the schemas by themselves (the contract's "What the engine guarantees"): pg_default_acl reaches
-- only objects created later, whose CREATE writes a catalog counted here; a change to an aggregate
-- also writes pg_proc; casts, languages, large objects and pg_init_privs grant nothing there; and a
-- security label means something only to a label provider, which checks each relabeling itself.
-- A live subtransaction's counts are added in, a finished one's are merged
-- whether it committed or not, so a catalog row a subtransaction wrote with its own xid counts
-- too; no flush empties them inside a transaction (only an idle session's, after it), so counts left
-- by an earlier transaction can only make it converge needlessly. TRUNCATE zeroes a table's counts,
-- but gives the table a new file, an update of pg_class, which counts. A catalog can't be written
-- uncounted while track_counts is on: so when it is off, or the current role could turn it off, the
-- answer is true. A role could turn it off when it, or any role it is a member of, which it can SET
-- ROLE to inside the step and back before the report, has SET or ALTER SYSTEM on it, which a
-- superuser always has.
create function ripresa.migration_grants_touched() returns boolean
language sql volatile
set search_path = pg_catalog, pg_temp
as $$
  select current_setting('track_counts') <> 'on'
      or exists (select 1 from pg_roles as r
                 where pg_has_role(r.oid, 'MEMBER')
                   and (has_parameter_privilege(r.oid, 'track_counts', 'SET')
                        or has_parameter_privilege(r.oid, 'track_counts', 'ALTER SYSTEM')))
      or exists (select 1
                 from unnest(array['pg_catalog.pg_proc', 'pg_catalog.pg_class', 'pg_catalog.pg_attribute', 'pg_catalog.pg_type',
                                   'pg_catalog.pg_namespace', 'ripresa.role_functions',
                                   'ripresa.role_grantees', 'pg_catalog.pg_operator', 'pg_catalog.pg_opclass',
                                   'pg_catalog.pg_opfamily', 'pg_catalog.pg_collation', 'pg_catalog.pg_conversion',
                                   'pg_catalog.pg_ts_config', 'pg_catalog.pg_ts_dict', 'pg_catalog.pg_statistic_ext',
                                   'pg_catalog.pg_extension']::regclass[] || ripresa.migration_cluster_catalogs()) as t (rel)
                 where ripresa.migration_written(t.rel))
$$;

-- The cluster check, at every converging report in a tx, batch or check step's transaction (round 6
-- for memberships, round 7 for every catalog of migration_cluster_catalogs): the cluster's roles,
-- memberships, role and database settings, tablespaces, parameter privileges and databases stay what
-- they were before the step. The operator creates and grants roles as the deployment needs
-- (configure_grants maps Ripresa's roles onto them); a release reaches roles only through the role
-- map, and changes none of these. So a report whose step's transaction wrote a row of one of them
-- after migrate_begin, by its counts (migration_cluster_written, against those migrate_begin recorded
-- in ripresa.step_cluster), fails with 42501 naming the catalogs, and nothing of the step commits. A
-- step that changes a row and puts it back fails too: it wrote the catalog. The counts are this
-- backend's own, so an operator's GRANT or ALTER ROLE in another session during the step never
-- counts, and those an earlier transaction of this session left unflushed are in the recorded counts
-- already. They are counted only while track_counts is on: migrate_begin refuses (55000) where it
-- is off, and this refuses (55000) a step that turned it off. A step that turned it off and on again
-- before its report was written to dodge the check, which, running as the owner, it could as well
-- replace; no check inside the step's own transaction stops that. A nontx statement or cleanup
-- commits before its report, in no step's transaction (ripresa.step_cluster is unset): format 1
-- allows there only index builds, drops and rebuilds and partition detaches (migration_nontx_problem,
-- 971), which write none of these catalogs. The commands that write them and can't run in a
-- transaction block (CREATE and DROP DATABASE or TABLESPACE, ALTER DATABASE ... SET TABLESPACE)
-- aren't among those, and can't run in a tx, batch or check step either.
create function ripresa.migration_cluster_check() returns void
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
declare
  v_begun text := coalesce(current_setting('ripresa.step_cluster', true), '');
  v_written text;
begin
  if v_begun = '' then
    return;
  elsif current_setting('track_counts') <> 'on' then
    raise exception using errcode = '55000', message =
      'migrations: track_counts was turned off in the step''s transaction, so its report can''t tell whether the step changed the '
      'cluster''s roles, role settings, tablespaces, parameter privileges or databases, which it reads from the transaction''s '
      'counts of rows written: a step must leave track_counts on';
  end if;
  select string_agg(c.rel::text, ', ' order by c.n) into v_written
  from unnest(ripresa.migration_cluster_catalogs(), ripresa.migration_cluster_written(), v_begun::bigint[])
       with ordinality as c (rel, written, begun, n)
  where c.written > c.begun;
  if v_written is not null then
    raise exception using errcode = '42501',
      message = format('migration: a migration step changed the cluster''s roles, role settings, tablespaces, parameter privileges '
                       'or databases, which belong to the operator, so nothing of the step commits (it wrote %s)', v_written),
      hint = 'A release reaches roles only through the role map (ripresa.role_functions, applied as configure_grants applies it), '
             'and leaves roles, their memberships and settings, tablespaces, parameter privileges and databases to the operator.';
  end if;
end $$;

-- The lock_timeout a step's statements run under: its lock budget when its lock blocks writes,
-- else 0 (none).
create function ripresa.migration_lock_timeout(s ripresa.migration_steps) returns int
language sql immutable
as $$ select case when ripresa.migration_blocks_writes(s.locks) then s.lock_budget_ms else 0 end $$;

-- The next statement to run, or no row when every registered migration is applied. phase: run
-- (the step's statement) or cleanup (an interrupted nontx step's cleanup).
create function ripresa.migrate_next()
returns table (version int, step int, kind text, phase text, statement text, lock_timeout_ms int, statement_timeout_ms int)
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
#variable_conflict use_column
declare
  s ripresa.migration_steps;
begin
  perform ripresa.migration_level_check('migrate_next');
  perform ripresa.migration_owner_check();
  perform ripresa.migration_lock_check();
  loop
    select * into s from ripresa.migration_steps as x where x.done_at is null order by x.version, x.step limit 1 for update;
    if not found then
      return;
    end if;
    if s.kind = 'nontx' then
      -- Format 1 read its statement and cleanup with standard_conforming_strings on
      -- (migration_nontx_problem), and nothing but this session's setting decides how the server
      -- reads them: a step's statement may have set it off for the session (Astra's E17 B2).
      if current_setting('standard_conforming_strings') <> 'on' then
        raise exception using errcode = '55000', message = format(
          'migrations: migration %s step %s is a nontx step, whose statement and cleanup run outside any transaction and are read '
          'as format 1 reads them, with standard_conforming_strings on; this session has it off: set it on, then call '
          'migrate_next again', s.version, s.step);
      end if;
      -- Its effect is in place, after an interrupted run, a cleanup that completes it, or because
      -- the object was there already: done, without running anything.
      if ripresa.migration_condition_holds(s.verify) then
        perform ripresa.migration_step_finish(s.version, s.step, false, 'found');
        continue;
      end if;
      if s.started_at is not null then
        if s.cleanup_if is null or ripresa.migration_condition_holds(s.cleanup_if) then
          return query select s.version, s.step, s.kind, 'cleanup'::text, s.cleanup,
                              ripresa.migration_lock_timeout(s), s.timeout_ms;
          return;
        end if;
        -- Interrupted before it changed anything its cleanup would act on: it runs again. This
        -- call commits that on its own, so it is audited (migrate_reset, re-review D2-1).
        update ripresa.migration_steps as x set started_at = null where x.version = s.version and x.step = s.step;
        perform ripresa.migration_audit('migrate_reset', s.version, s.step, s.kind, null);
      end if;
    end if;
    return query select s.version, s.step, s.kind, 'run'::text, s.statement, ripresa.migration_lock_timeout(s), s.timeout_ms;
    return;
  end loop;
end $$;

-- The backstop migrate_begin arms (review S2): at the COMMIT or PREPARE TRANSACTION that ends a
-- step's transaction, its marker must be used up, by migrate_done. Format 1 refuses a statement
-- that ends its transaction (migration_tx_control); this fails any early COMMIT whatever the parser
-- missed, so the statement's effect never commits without its report. It costs migrate_begin one
-- update of a one-row table (a HOT update) and this call at COMMIT. SET CONSTRAINTS ALL IMMEDIATE
-- in a statement runs it early too, and fails there: a statement names its constraints instead.
create function ripresa.migration_begun_check() returns trigger
language plpgsql volatile
set search_path = pg_catalog, pg_temp
set standard_conforming_strings = on
as $$
declare
  v_marker text := coalesce(current_setting('ripresa.step', true), '');
begin
  if v_marker <> '' then
    raise exception using errcode = '2D000', message = format(
      'migrations: migration %s step %s: its transaction is ending before migrate_done reported the step, so it fails and '
      'its statement''s effect is rolled back: a tx, batch or check step''s statement must not end its transaction (COMMIT, '
      'END, PREPARE TRANSACTION, or SET CONSTRAINTS ALL IMMEDIATE, which runs this check early), and the client commits '
      'only after migrate_done', substring(v_marker from '^([0-9]+)\.'), substring(v_marker from '\.([0-9]+)$'));
  end if;
  return null;
end $$;

create constraint trigger migration_begun_commit
after update on ripresa.migration_begun
deferrable initially deferred
for each row execute function ripresa.migration_begun_check();

-- The first statement of a tx, batch or check step's transaction, right after BEGIN (review R3):
-- marks the transaction as that step's with a transaction-local setting, ripresa.step =
-- '<version>.<step>', which ends with the transaction. migrate_done records such a step only
-- where the marker names it: so a report in any other transaction (after a ROLLBACK, say, or in
-- autocommit) is refused, and a report in the step's own transaction never is, whatever messages
-- the client sends it in. And it arms the backstop above, so the transaction can't commit before
-- the report (review S2). It also sets standard_conforming_strings on for the transaction (review
-- 3, N1): the server lexes a message whole when it arrives, so the statement's message, which the
-- client sends after this call's, is lexed with the setting format 1's reading assumes
-- (migration_tx_control), whatever the session's. And it records, in ripresa.step_cluster, how many
-- rows of each cluster-wide catalog the transaction has written so far, for the cluster check at
-- the report (migration_cluster_check), refusing (55000) where track_counts is off, since nothing
-- would count the step's writes. Each run of a batch step begins again. Returns begun.
create function ripresa.migrate_begin(p_version int, p_step int) returns text
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
declare
  s ripresa.migration_steps;
begin
  perform ripresa.migration_level_check('migrate_begin');
  perform ripresa.migration_owner_check();
  perform ripresa.migration_lock_check();
  s := ripresa.migration_step_for(p_version, p_step);
  if s.kind = 'nontx' then
    raise exception using errcode = '55000', message = format(
      'migrations: migration %s step %s: migrate_begin is for a tx, batch or check step; a nontx step runs outside any transaction',
      p_version, p_step);
  elsif current_setting('track_counts') <> 'on' then
    raise exception using errcode = '55000', message = format(
      'migrations: migration %s step %s: track_counts is off, so the step''s report couldn''t tell whether it changed the '
      'cluster''s roles, role settings, tablespaces, parameter privileges or databases, which it reads from the transaction''s '
      'counts of rows written: run migrations with track_counts on, its default', p_version, p_step);
  end if;
  perform set_config('ripresa.step', format('%s.%s', p_version, p_step), true);
  perform set_config('ripresa.step_cluster', ripresa.migration_cluster_written()::text, true);
  perform set_config('standard_conforming_strings', 'on', true);
  update ripresa.migration_begun as b set version = p_version, step = p_step where b.one;
  return 'begun';
end $$;

-- Before a nontx step's statement, committed on its own: so an interruption leaves a trace.
create function ripresa.migrate_started(p_version int, p_step int) returns text
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
declare
  s ripresa.migration_steps;
begin
  perform ripresa.migration_level_check('migrate_started');
  perform ripresa.migration_owner_check();
  perform ripresa.migration_lock_check();
  s := ripresa.migration_step_for(p_version, p_step);
  if s.kind <> 'nontx' or s.started_at is not null then
    raise exception using errcode = '55000', message = format(
      'migrations: migration %s step %s: migrate_started is for a nontx step migrate_next handed out to run', p_version, p_step);
  end if;
  update ripresa.migration_steps as x set started_at = clock_timestamp(), attempts = x.attempts + 1
  where x.version = p_version and x.step = p_step
  returning x.attempts into s.attempts;
  -- Audited as it commits, before the statement runs: an interrupted step's partial effect has an
  -- author, and an attempt after the first is its resumption.
  perform ripresa.migration_audit('migrate_start', p_version, p_step, s.kind, jsonb_build_object('attempt', s.attempts));
  return 'started';
end $$;

-- After a step's statement: in its transaction for a tx, batch or check step, which migrate_begin
-- began, on its own after a nontx one. p_rows: the rows the statement changed (batch) or returned
-- (check). A batch step answers again until a run changes no row; a check step fails with its
-- message when its query returns no row; a postcondition must hold. Returns done, again, or
-- applied (the migration's last step).
create function ripresa.migrate_done(p_version int, p_step int, p_rows bigint default null) returns text
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
declare
  s ripresa.migration_steps;
begin
  perform ripresa.migration_level_check('migrate_done');
  perform ripresa.migration_owner_check();
  perform ripresa.migration_lock_check();
  s := ripresa.migration_step_for(p_version, p_step);
  -- A tx, batch or check step reports in the transaction migrate_begin marked as its own, after
  -- its statement, so the two commit together; a report anywhere else would record a step whose
  -- statement may never have committed. The report uses the marker up: one report per begin.
  if s.kind <> 'nontx' then
    if current_setting('ripresa.step', true) is distinct from format('%s.%s', p_version, p_step) then
      raise exception using errcode = '55000', message = format(
        'migrations: migration %s step %s: a %s step reports with migrate_done in its own transaction, which '
        'select ripresa.migrate_begin(%s, %s) began, after its statement', p_version, p_step, s.kind, p_version, p_step);
    end if;
    perform set_config('ripresa.step', '', true);
  end if;
  -- A column the statement added to a live table of the history layout reaches its finished twin
  -- and the move's statements in the same commit (E17: a task finishing after the step moves whole),
  -- and a ripresa_v1 function it created starts with the move's marker empty (P1, S2), as 990 does
  -- for an install: each a no-op when nothing lacks it.
  if ripresa.history_mirror_due() then
    perform ripresa.history_mirror();
  end if;
  perform ripresa.history_reset_entries();
  -- Whatever the report says, a batch's again included, the privileges it commits with are the role
  -- map's (Astra's E17 B2); an again report checks first whether its transaction may have changed
  -- them (migration_grants_touched).
  if not (s.kind = 'batch' and p_rows > 0) or ripresa.migration_grants_touched() then
    perform ripresa.migration_converge();
  end if;
  if s.kind = 'nontx' and s.started_at is null then
    raise exception using errcode = '55000', message = format(
      'migrations: migration %s step %s: call migrate_started before running a nontx step', p_version, p_step);
  elsif s.kind in ('batch', 'check') and (p_rows is null or p_rows < 0) then
    raise exception using errcode = '22023', message = format(
      'migrations: migration %s step %s: a %s step reports its statement''s row count', p_version, p_step, s.kind);
  elsif s.kind = 'batch' and p_rows > 0 then
    update ripresa.migration_steps as x set attempts = x.attempts + 1 where x.version = p_version and x.step = p_step
    returning x.attempts into s.attempts;
    -- The first again this session commits for the step, since it took the lock, is audited
    -- (migrate_batch, re-review D2-1), so a run killed after committing chunks keeps its author;
    -- its later agains are the same login's and commit unaudited, the step's migrate_step coming
    -- with its last run. The marker is session-level: set_config(..., false) inside this
    -- transaction is undone if the transaction rolls back, so a chunk that never committed marks
    -- nothing; migrate_lock clears it, so a startup option can't set it beforehand.
    if current_setting('ripresa.migrate_batch_audited', true) is distinct from
       format('%s.%s %s', p_version, p_step, coalesce(current_setting('ripresa.on_behalf_of', true), '')) then
      perform set_config('ripresa.migrate_batch_audited',
                         format('%s.%s %s', p_version, p_step, coalesce(current_setting('ripresa.on_behalf_of', true), '')), false);
      perform ripresa.migration_audit('migrate_batch', p_version, p_step, s.kind,
                                      jsonb_build_object('rows', p_rows, 'attempt', s.attempts));
    end if;
    return 'again';
  elsif s.kind = 'check' and p_rows = 0 then
    raise exception using errcode = '55000', message = format(
      'migration %s step %s: %s', p_version, p_step, coalesce(s.message, 'its check returned no row'));
  elsif s.verify is not null and not ripresa.migration_condition_holds(s.verify) then
    raise exception using errcode = '55000', message = format(
      'migration %s step %s ran, but its postcondition %s doesn''t hold', p_version, p_step, s.verify);
  end if;
  return ripresa.migration_step_finish(p_version, p_step, s.kind <> 'nontx');
end $$;

-- After a nontx step's cleanup ran to its end. A cleanup that completes the step must leave its
-- postcondition holding: the step is done. One that undoes it must leave the step's cleanup_if,
-- when it has one, false: nothing left for the cleanup (review N3), so a cleanup that did nothing
-- (a wrong name, IF EXISTS over a typo) never hands the statement out over the partial effect. It
-- leaves the step not started, and migrate_next checks the postcondition again before it hands
-- the statement out. Returns done, applied or undone.
create function ripresa.migrate_cleaned(p_version int, p_step int) returns text
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
declare
  s ripresa.migration_steps;
begin
  perform ripresa.migration_level_check('migrate_cleaned');
  perform ripresa.migration_owner_check();
  perform ripresa.migration_lock_check();
  s := ripresa.migration_step_for(p_version, p_step);
  if s.kind <> 'nontx' or s.started_at is null then
    raise exception using errcode = '55000', message = format(
      'migrations: migration %s step %s: migrate_cleaned is for a started nontx step whose cleanup migrate_next handed out',
      p_version, p_step);
  end if;
  perform ripresa.migration_converge();
  update ripresa.migration_steps as x set cleanups = x.cleanups + 1 where x.version = p_version and x.step = p_step;
  -- Audited with the report, so a refusal below takes the row back with it; a cleanup that
  -- completes the step is audited as the step done too.
  perform ripresa.migration_audit('migrate_cleanup', p_version, p_step, s.kind, jsonb_build_object('effect', s.cleanup_effect));
  if s.cleanup_effect = 'completes' then
    if not ripresa.migration_condition_holds(s.verify) then
      raise exception using errcode = '55000', message = format(
        'migration %s step %s: its cleanup completes it, but its postcondition %s doesn''t hold after it', p_version, p_step, s.verify);
    end if;
    return ripresa.migration_step_finish(p_version, p_step, false, 'cleanup');
  end if;
  if s.cleanup_if is not null and ripresa.migration_condition_holds(s.cleanup_if) then
    raise exception using errcode = '55000', message = format(
      'migration %s step %s: its cleanup undoes it, but its cleanup_if %s still holds after it: the cleanup didn''t '
      'remove what the interrupted run left', p_version, p_step, s.cleanup_if);
  end if;
  update ripresa.migration_steps as x set started_at = null where x.version = p_version and x.step = p_step;
  return 'undone';
end $$;

-- Records an error the client met running a step or its cleanup (SQLSTATE and message), before it
-- backs off and asks migrate_next again, or stops. A nontx step stays started. Audited
-- (migrate_fail) with the SQLSTATE p_error starts with ('<SQLSTATE>: <message>', as the loop's
-- clients report it; JSON null otherwise), never the message, which can quote data.
create function ripresa.migrate_failed(p_version int, p_step int, p_error text) returns text
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
declare
  s ripresa.migration_steps;
begin
  perform ripresa.migration_level_check('migrate_failed');
  perform ripresa.migration_owner_check();
  perform ripresa.migration_lock_check();
  s := ripresa.migration_step_for(p_version, p_step);
  update ripresa.migration_steps as x
  set last_error = left(coalesce(p_error, 'unknown'), 2000), attempts = x.attempts + case when s.kind = 'nontx' then 0 else 1 end
  where x.version = p_version and x.step = p_step;
  perform ripresa.migration_audit('migrate_fail', p_version, p_step, s.kind,
                                  jsonb_build_object('sqlstate', substring(p_error from '^([0-9A-Z]{5}):')));
  return 'recorded';
end $$;

-- The dry run: every step not done, in order, with what migrate_next would do with it now: for the
-- first, run, cleanup, or done (its postcondition holds already); for every later one, run, since
-- its postcondition is read only once the steps before it have run (review N1: today's catalogs
-- say little about a step whose tables an earlier step creates). Then the lock it declares, its
-- lock budget (null when its lock lets writes through), its timeouts, a rough duration, and its
-- history.
create function ripresa.migrate_plan()
returns table (version int, step int, kind text, next text, locks text, lock_budget_ms int, lock_timeout_ms int,
               statement_timeout_ms int, estimate_ms bigint, attempts int, cleanups int, last_error text, statement text)
language plpgsql stable
set search_path = pg_catalog, pg_temp
set standard_conforming_strings = on
as $$
#variable_conflict use_column
declare
  v_first record;
begin
  perform ripresa.migration_level_check('migrate_plan');
  perform ripresa.migration_owner_check();
  select x.version, x.step into v_first from ripresa.migration_steps as x where x.done_at is null order by x.version, x.step limit 1;
  return query
  select s.version, s.step, s.kind,
         case when s.version <> v_first.version or s.step <> v_first.step then 'run'
              when s.kind = 'nontx' and ripresa.migration_condition_holds(s.verify) then 'done'
              when s.started_at is not null and (s.cleanup_if is null or ripresa.migration_condition_holds(s.cleanup_if)) then 'cleanup'
              else 'run' end,
         s.locks, case when ripresa.migration_blocks_writes(s.locks) then s.lock_budget_ms end,
         ripresa.migration_lock_timeout(s), s.timeout_ms, ripresa.migration_estimate_ms(s.estimate),
         s.attempts, s.cleanups, s.last_error, left(regexp_replace(s.statement, '\s+', ' ', 'g'), 200)
  from ripresa.migration_steps as s where s.done_at is null order by s.version, s.step;
end $$;
