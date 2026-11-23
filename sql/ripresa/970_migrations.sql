-- Migrations (E17), the engine's half: the records, the step vocabulary and checksums.
-- Contract: docs/design/core-contract.md, "Upgrades and history (E17)". ADR 0009.
--
-- The engine decides and a thin client executes. A bundle, JSON shipped byte for byte in every
-- SDK and the CLI, lists migrations, each a list of steps. 971 takes the migration lock, 972
-- registers a bundle, 973 hands the client one statement at a time and records what the client
-- reports, and 974 ends every migration as 990 ends every install, and records the install itself.
-- The engine never runs SQL text it is given: only the client runs statements, as the owner, so
-- ADR 0002 and check-sql stand. Postconditions and estimates are a fixed vocabulary, read from the
-- catalogs with static SQL.
--
-- On an install from before these files (ADR 0009, "Adopting an install from before E17"), 970 to
-- 974 run on their own, as the owner, in one transaction: they record nothing then, and the
-- client's migrate_adopt checks that install and records it.

-- The role that owns Ripresa's schemas: the only role that installs and migrates.
create function ripresa.migration_owner() returns name
language sql stable
set search_path = pg_catalog, pg_temp
as $$
  select r.rolname from pg_namespace as n join pg_roles as r on r.oid = n.nspowner where n.nspname = 'ripresa'
$$;

-- Every migrate_* function starts here (review F12): only the owner migrates, logged in as it or
-- after SET ROLE, since an object another role creates would break configure_grants.
create function ripresa.migration_owner_check() returns void
language plpgsql stable
set search_path = pg_catalog, pg_temp
as $$
begin
  if current_user is distinct from ripresa.migration_owner() then
    raise exception using errcode = '42501',
      message = format('migrations: only the owner of Ripresa''s schemas (%s) migrates; connected as %s',
                       ripresa.migration_owner(), current_user);
  end if;
end $$;

do $$ begin perform ripresa.migration_owner_check(); end $$;

-- Every migrate_* function starts here, before it reads anything (round 7, Astra's S2-R6): the
-- migration loop runs at READ COMMITTED (contract, section 3's isolation restrictions, and "The
-- loop"), where each statement reads what committed before it started. At REPEATABLE READ or
-- SERIALIZABLE a call reads the catalogs and the migrations through its transaction's snapshot,
-- which can be older than the migration lock and than a grant: migrate_lock and a step's converging
-- report would miss a GRANT CREATE on the schemas committed after it, so a step would commit while
-- another role can create objects there, and migrate_adopt, migrate_load and migrate_next would read
-- the records as they were before another session's run. So each refuses those levels with 25000,
-- as patched and drain_status do (E11), a dry run's calls included. machinery_version() and
-- schema_version() only read a version, and answer at any level; so does migrate_unlock (971,
-- round 8), which reads only this session's rows of pg_locks and releases its own advisory keys.
create function ripresa.migration_level_check(p_call text) returns void
language plpgsql stable
set search_path = pg_catalog, pg_temp
as $$
begin
  if current_setting('transaction_isolation') in ('repeatable read', 'serializable') then
    raise exception using errcode = '25000',
      message = format('migrations: %s: Ripresa''s migration loop runs at READ COMMITTED, not %s', p_call,
                       upper(current_setting('transaction_isolation'))),
      detail = 'Each of its calls reads the catalogs and the migrations as they are when its statement starts; a REPEATABLE READ '
               'or SERIALIZABLE snapshot can be older than the migration lock, and than a grant of CREATE on Ripresa''s schemas.',
      hint = 'Run the loop''s calls in autocommit or in READ COMMITTED transactions: set default_transaction_isolation to '
             '''read committed'' for the migration session, as the loop''s clients do.';
  end if;
end $$;

-- Audits a record committed outside any step (re-review D2-1): an adoption (migrate_adopt), a
-- registration and a replacement (migrate_load), one ripresa.audit row in the call's own
-- transaction, naming the login (session_user) and the session's ripresa.on_behalf_of, as every
-- migration action is (migration_audit, 973). Unless the transaction is a dry run's: a dry run sets
-- ripresa.migrate_dry_run to on with set_config(..., true) right after its BEGIN and rolls the
-- transaction back (contract, "The loop"), and a row there would still advance the audit's identity,
-- so the dry run would change a sequence. The setting is the client's word that it rolls back, as
-- every other call of the loop takes the client's word for its own transaction boundaries; a client
-- that set it and committed would leave its records unaudited, which only the owner can do, and the
-- owner can write the audit too. A session's own value never counts: migrate_lock (971), call 2,
-- clears it at session level, so a startup option (a leftover PGOPTIONS, a pooler's options) can't
-- silence a real run's audit (FD2c); only the transaction-local value set after call 2 does.
create function ripresa.migration_record_audit(p_action text, p_details jsonb) returns void
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
begin
  if current_setting('ripresa.migrate_dry_run', true) is distinct from 'on' then
    perform ripresa.audit(p_action, null, null, p_details);
  end if;
end $$;

-- One row per migration this database has: recorded by the install that created it (install),
-- by migrate_adopt for an install from before E17 (adopt), or registered from a bundle (load).
create table ripresa.migrations (
  version int primary key check (version >= 1),
  name text not null,
  checksum text not null check (checksum ~ '^[0-9a-f]{64}$'),
  steps int not null check (steps >= 0),
  recorded_by text not null check (recorded_by in ('install', 'adopt', 'load')),
  registered_at timestamptz not null,
  applied_at timestamptz,
  check ((recorded_by = 'load') or (steps = 0 and applied_at is not null))
);

-- The schema version, the highest migration applied, kept exact in one row (round 7, Astra's CLI
-- review S12): schema_version() (973) read it by a backward scan of migrations_pkey that passed
-- every newer migration registered but not applied, 13,002 index entries for 12,000 of them, and
-- an index restricted to applied migrations would leave the cost to the planner's choice, which
-- stale statistics can turn back to the primary key. The trigger keeps the row on every write to
-- ripresa.migrations: a migration recorded applied (the install's base, an adoption,
-- migrate_done's last step through migration_step_finish) raises it; a delete, a truncation or an
-- update that takes an applied migration away, which no engine call makes, counts it again.
--
-- It stays exact under concurrent writes by the owner (round 8, Astra's S3-R7). Every write that
-- changes which migrations are applied updates the row, so they queue on its lock. A take-away
-- locks the row in a statement of its own and counts in a later one: at READ COMMITTED that
-- statement's snapshot is taken after the wait, so it sees what the session it waited for
-- committed (counting in the same statement as the update read the migrations through the snapshot
-- from before the wait: Astra's trace left 1 while 3 was applied). A raise sets the row to the
-- greater of the two, which an update re-evaluates on the row's latest version after a wait, and it
-- writes the row even when it changes nothing, so a take-away that counted before the raise
-- committed waits for it, or at REPEATABLE READ and SERIALIZABLE, where a transaction's snapshot can
-- be older than any of this, gets 40001 when it locks the row.
create table ripresa.migration_applied (
  one boolean primary key default true check (one),
  version int not null default 0
);
insert into ripresa.migration_applied default values;

create function ripresa.migration_applied_keep() returns trigger
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
begin
  if tg_op = 'INSERT' or (tg_op = 'UPDATE' and (old.applied_at is null or (new.applied_at is not null and new.version = old.version))) then
    if new.applied_at is not null then
      update ripresa.migration_applied as a set version = greatest(a.version, new.version) where a.one;
    end if;
  elsif tg_op = 'TRUNCATE' or old.applied_at is not null then
    perform 1 from ripresa.migration_applied as a where a.one for update;
    update ripresa.migration_applied as a
    set version = coalesce((select max(m.version) from ripresa.migrations as m where m.applied_at is not null), 0)
    where a.one;
  end if;
  return null;
end $$;

create trigger migration_applied_rows
after insert or update or delete on ripresa.migrations
for each row execute function ripresa.migration_applied_keep();

create trigger migration_applied_truncate
after truncate on ripresa.migrations
for each statement execute function ripresa.migration_applied_keep();

-- The steps of every migration registered from a bundle, and their progress. A step's members are
-- the bundle's (contract, "The bundle"); started_at to last_error are the engine's.
create table ripresa.migration_steps (
  version int not null references ripresa.migrations (version),
  step int not null check (step >= 1),
  kind text not null check (kind in ('tx', 'batch', 'check', 'nontx')),
  statement text not null,
  verify jsonb,
  cleanup text,
  cleanup_effect text check (cleanup_effect in ('undoes', 'completes')),
  cleanup_if jsonb,
  message text,
  locks text not null,
  lock_budget_ms int not null check (lock_budget_ms between 0 and 60000),
  timeout_ms int not null check (timeout_ms between 1 and 86400000),
  estimate jsonb,
  -- Set by migrate_started before a nontx statement runs, and cleared only by migrate_cleaned
  -- after a cleanup that undoes the step: a started step that isn't done was interrupted.
  started_at timestamptz,
  attempts int not null default 0,
  cleanups int not null default 0,
  done_at timestamptz,
  last_error text,
  primary key (version, step),
  check ((kind = 'nontx') = (cleanup is not null and cleanup_effect is not null and verify is not null)),
  check (kind = 'nontx' or (started_at is null and cleanup_if is null)),
  check (kind = 'check' or message is null)
);

-- Every replacement of a recorded migration by a release's corrected one (review R5): a migration
-- whose replaces member lists the checksum recorded here, which migrate_load accepts only while
-- that migration isn't applied and keeps every step done or started as it is. A checksum covers
-- its replaces, so a replacement never lists itself and no chain comes back to a checksum: each
-- new checksum appears once per version. replaced_steps keeps the steps the replacement deleted,
-- those neither done nor started, as their rows were, without version, started_at and done_at:
-- each step's members, attempts, cleanups and last_error (review N2), so a batch step's committed
-- runs and the error that made the migration stuck stay on record.
create table ripresa.migration_replacements (
  version int not null references ripresa.migrations (version),
  old_checksum text not null check (old_checksum ~ '^[0-9a-f]{64}$'),
  new_checksum text not null check (new_checksum ~ '^[0-9a-f]{64}$'),
  replaced_at timestamptz not null,
  replaced_steps jsonb not null default '[]' check (jsonb_typeof(replaced_steps) = 'array'),
  primary key (version, new_checksum)
);

-- One row, which every migrate_begin updates (review S2): its deferred constraint trigger
-- (973_migrate_steps.sql) runs at the COMMIT or PREPARE TRANSACTION that ends the step's
-- transaction, and fails it while the step's marker is still unused, so a statement that ends its
-- transaction early takes its own effect with it. version and step name the last step begun.
create table ripresa.migration_begun (
  one boolean primary key default true check (one),
  version int,
  step int
);
insert into ripresa.migration_begun default values;

-- Lock modes as pg_locks names them, weakest first.
create function ripresa.migration_lock_modes() returns text[]
language sql immutable parallel safe
as $$
  select array['AccessShareLock', 'RowShareLock', 'RowExclusiveLock', 'ShareUpdateExclusiveLock',
               'ShareLock', 'ShareRowExclusiveLock', 'ExclusiveLock', 'AccessExclusiveLock']
$$;

-- Whether a lock mode conflicts with RowExclusiveLock, which every enqueue, claim and transition
-- takes: a step taking one runs under lock_timeout = its lock budget. The others (building or
-- dropping an index concurrently, DETACH ... CONCURRENTLY's first phase) let writes through and
-- wait for older transactions on purpose, so they run without one, bounded by statement_timeout.
create function ripresa.migration_blocks_writes(p_locks text) returns boolean
language sql immutable parallel safe
as $$
  select p_locks = any (array['ShareLock', 'ShareRowExclusiveLock', 'ExclusiveLock', 'AccessExclusiveLock'])
$$;

-- Whether a name is schema-qualified in one of Ripresa's two schemas: conditions and estimates
-- never resolve a name through search_path (review F12), and never look outside Ripresa. Its
-- pattern has no backslash, so a session with standard_conforming_strings off reads it the same
-- (the other functions here whose literals have one set the setting on).
create function ripresa.migration_name_ok(p_name jsonb) returns boolean
language sql immutable parallel safe
as $$
  select jsonb_typeof(p_name) is not distinct from 'string'
     and (p_name #>> '{}') ~ '^(ripresa|ripresa_v1)[.][a-z_][a-z0-9_]{0,62}$'
$$;

-- The relation a valid name names, or null. Only a relation the schema's owner owns counts (review
-- R2): a role someone granted CREATE on the schema could otherwise satisfy a postcondition with a
-- table or index of its own, and get a nontx step recorded done without running it. An index is
-- owned by its table's owner, and migration_finish refuses while another role holds CREATE.
create function ripresa.migration_relation(p_name text) returns oid
language sql stable
set search_path = pg_catalog, pg_temp
set standard_conforming_strings = on
as $$
  select c.oid
  from regexp_match(p_name, '^([^.]+)\.(.+)$') as m (part)
  join pg_namespace as n on n.nspname = m.part[1]
  join pg_class as c on c.relnamespace = n.oid and c.relname = m.part[2] and c.relowner = n.nspowner
$$;

-- What is wrong with a condition, or null. A condition is an object with one key:
--   {"relation": "s.name"}, {"no_relation": "s.name"}    a table, index, view or sequence exists, or not
--   {"index_valid": "s.index"}, {"no_index": "s.index"}  an index exists and is valid and ready, or none exists
--   {"column": ["s.table", "col"]}, {"no_column": [...]}  a column exists, or not
--   {"function": "s.name(argtypes)"}, {"no_function": ...} a function exists, or not; argtypes as
--                                                        ripresa.signature_of writes them
--   {"detached": ["s.parent", "s.child"]}                child exists and isn't a partition of parent (any longer)
--   {"detach_pending": ["s.parent", "s.child"]}          child's DETACH ... CONCURRENTLY began and wasn't finished
-- Every name is schema-qualified, in ripresa or ripresa_v1, and only objects the schema's owner owns
-- count: another role's object of that name is as good as none (review R2).
create function ripresa.migration_condition_problem(p_condition jsonb) returns text
language plpgsql immutable
set search_path = pg_catalog, pg_temp
set standard_conforming_strings = on
as $$
declare
  v_key text;
  v_arg jsonb;
begin
  if jsonb_typeof(p_condition) is distinct from 'object' or (select count(*) from jsonb_object_keys(p_condition)) <> 1 then
    return 'a condition is an object with one key';
  end if;
  v_key := (select k from jsonb_object_keys(p_condition) as k);
  v_arg := p_condition -> v_key;
  if v_key in ('relation', 'no_relation', 'index_valid', 'no_index') then
    if not ripresa.migration_name_ok(v_arg) then
      return format('%s: a relation named schema.name, in ripresa or ripresa_v1', v_key);
    end if;
  elsif v_key in ('column', 'no_column') then
    if jsonb_typeof(v_arg) is distinct from 'array' or jsonb_array_length(v_arg) <> 2
       or not ripresa.migration_name_ok(v_arg -> 0)
       or jsonb_typeof(v_arg -> 1) is distinct from 'string' or (v_arg ->> 1) !~ '^[a-z_][a-z0-9_]{0,62}$' then
      return format('%s: ["schema.table", "column"], in ripresa or ripresa_v1', v_key);
    end if;
  elsif v_key in ('detached', 'detach_pending') then
    if jsonb_typeof(v_arg) is distinct from 'array' or jsonb_array_length(v_arg) <> 2
       or not ripresa.migration_name_ok(v_arg -> 0) or not ripresa.migration_name_ok(v_arg -> 1) then
      return format('%s: ["schema.parent", "schema.partition"], in ripresa or ripresa_v1', v_key);
    end if;
  elsif v_key in ('function', 'no_function') then
    if jsonb_typeof(v_arg) is distinct from 'string'
       or (v_arg #>> '{}') !~ '^(ripresa|ripresa_v1)\.[a-z_][a-z0-9_]{0,62}\([a-z0-9_ ,."\[\]]*\)$' then
      return format('%s: "schema.name(argtypes)", in ripresa or ripresa_v1', v_key);
    end if;
  else
    return format('unknown condition %s', v_key);
  end if;
  return null;
end $$;

-- Whether a valid condition holds, from the catalogs.
create function ripresa.migration_condition_holds(p_condition jsonb) returns boolean
language plpgsql stable
set search_path = pg_catalog, pg_temp
set standard_conforming_strings = on
as $$
declare
  v_key text := (select k from jsonb_object_keys(p_condition) as k limit 1);
  v_arg jsonb := p_condition -> v_key;
  v_text text := v_arg #>> '{}';
  -- A function's schema, its signature and its name.
  v_fn text[] := regexp_match(v_text, '^([^.]+)\.(([^(]+)\(.*\))$');
begin
  case v_key
  when 'relation' then
    return ripresa.migration_relation(v_text) is not null;
  when 'no_relation', 'no_index' then
    return ripresa.migration_relation(v_text) is null;
  when 'index_valid' then
    return coalesce((select i.indisvalid and i.indisready from pg_index as i
                     where i.indexrelid = ripresa.migration_relation(v_text)), false);
  when 'column', 'no_column' then
    return (v_key = 'column') = exists (
      select 1 from pg_attribute as a
      where a.attrelid = ripresa.migration_relation(v_arg ->> 0) and a.attname = (v_arg ->> 1)
        and a.attnum > 0 and not a.attisdropped);
  when 'function', 'no_function' then
    return (v_key = 'function') = exists (
      select 1 from pg_proc as p join pg_namespace as n on n.oid = p.pronamespace
      where n.nspname = v_fn[1] and p.proname = v_fn[3] and p.proowner = n.nspowner
        and ripresa.signature_of(p.oid) = v_fn[2]);
  when 'detached' then
    -- The partition must exist (review N1): before the step that creates both tables has run,
      -- nothing is detached.
      return ripresa.migration_relation(v_arg ->> 1) is not null
         and not exists (select 1 from pg_inherits as i
                         where i.inhparent = ripresa.migration_relation(v_arg ->> 0)
                         and i.inhrelid = ripresa.migration_relation(v_arg ->> 1));
  when 'detach_pending' then
    return exists (select 1 from pg_inherits as i
                   where i.inhparent = ripresa.migration_relation(v_arg ->> 0)
                     and i.inhrelid = ripresa.migration_relation(v_arg ->> 1) and i.inhdetachpending);
  else
    raise exception using errcode = '22023', message = format('migrations: unknown condition %s', v_key);
  end case;
end $$;

-- Whether a jsonb value is an integer from p_min to p_max.
create function ripresa.migration_int_ok(p_value jsonb, p_min bigint, p_max bigint) returns boolean
language sql immutable parallel safe
as $$
  select jsonb_typeof(p_value) is not distinct from 'number'
     and (p_value #>> '{}')::numeric = trunc((p_value #>> '{}')::numeric)
     and (p_value #>> '{}')::numeric between p_min and p_max
$$;

-- What is wrong with an estimate, or null: {"rows_of": "s.table", "us_per_row": n, "fixed_ms": n},
-- every key optional.
create function ripresa.migration_estimate_problem(p_estimate jsonb) returns text
language sql immutable
set search_path = pg_catalog, pg_temp
as $$
  select case
    when jsonb_typeof(p_estimate) is distinct from 'object'
         or exists (select 1 from jsonb_object_keys(p_estimate) as k where k <> all (array['rows_of', 'us_per_row', 'fixed_ms']))
      then 'estimate: an object with rows_of, us_per_row and fixed_ms, each optional'
    when p_estimate ? 'rows_of' and not ripresa.migration_name_ok(p_estimate -> 'rows_of')
      then 'estimate: rows_of names a table as schema.name, in ripresa or ripresa_v1'
    when (p_estimate ? 'us_per_row' and not ripresa.migration_int_ok(p_estimate -> 'us_per_row', 0, 1000000000))
         or (p_estimate ? 'fixed_ms' and not ripresa.migration_int_ok(p_estimate -> 'fixed_ms', 0, 1000000000))
      then 'estimate: us_per_row and fixed_ms are integers from 0 to 1000000000'
  end
$$;

-- A rough duration, in ms: the planner's row count of rows_of times us_per_row, plus fixed_ms.
create function ripresa.migration_estimate_ms(p_estimate jsonb) returns bigint
language sql stable
set search_path = pg_catalog, pg_temp
as $$
  select coalesce((p_estimate ->> 'fixed_ms')::bigint, 0)
    + (coalesce((select greatest(c.reltuples, 0)::numeric from pg_class as c
                 where c.oid = ripresa.migration_relation(p_estimate ->> 'rows_of')), 0)
       * coalesce((p_estimate ->> 'us_per_row')::numeric, 0) / 1000)::bigint
$$;

-- A migration's checksum: the SHA-256, in hex, of the migration without its checksum member, as
-- jsonb text. jsonb's text form is canonical (its own key order, fixed spacing, numbers as
-- parsed), so every SDK that sends the bundle gets the same checksum whatever its JSON encoder,
-- and the checksum covers every member: version, name, adopt and steps (review F11).
create function ripresa.migration_checksum(p_migration jsonb) returns text
language sql immutable parallel safe
as $$
  select encode(sha256(convert_to((p_migration - 'checksum')::text, 'UTF8')), 'hex')
$$;
