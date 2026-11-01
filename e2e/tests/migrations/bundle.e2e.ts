// Bundles and checksums (E17, review F11 and F12): the release bundle is the base every install
// records; a checksum is mandatory and covers the whole migration; a bundle that doesn't match
// the database, skips a migration or carries an unqualified name is refused; an older client
// leaves a newer bundle's unfinished migration alone; the machinery itself is upgraded by a
// migration's steps; and a release creates and changes objects only in Ripresa's two schemas.
// Contract: "Upgrades and history (E17)", "The bundle" and "What the engine guarantees".

import { engineSql } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { MigrationError, migrate } from '../../support/migrate.ts';
import { sqlError, withScratch } from '../security/helpers.ts';
import { BUNDLE_FILE, FINISH, bundleWith, checksum, releaseBundle } from './helpers.ts';
import type { Bundle, Step } from './helpers.ts';
import { readFileSync } from 'node:fs';

const COLUMN: Step = {
  kind: 'tx',
  statement: 'alter table ripresa.tasks add column e17_bucket int',
  verify: { column: ['ripresa.tasks', 'e17_bucket'] },
  locks: 'AccessExclusiveLock',
  lock_budget_ms: 300,
  timeout_ms: 5_000,
};

async function failure(db: TestDb, bundle: Bundle | string, dryRun = false): Promise<{ code?: string; message?: string } | null> {
  const text = typeof bundle === 'string' ? bundle : JSON.stringify(bundle);
  return sqlError(migrate({ url: db.directUrl, bundle: text, dryRun }));
}

test('the release bundle is the base every install records: the same migration, with the engine\'s checksum', async ({ db }) => {
  const release = releaseBundle();
  expect(release.format).toBe(1);
  const base = (await db.one<{ base: unknown }>('select ripresa.migration_base() as base')).base;
  expect(release.migrations).toEqual([base]);
  expect(await db.query('select version, name, checksum, steps, recorded_by, applied_at is not null as applied from ripresa.migrations')).toEqual([
    { version: 1, name: release.migrations[0]?.name, checksum: release.migrations[0]?.checksum, steps: 0, recorded_by: 'install', applied: true },
  ]);
  const run = await migrate({ url: db.directUrl, bundle: readFileSync(BUNDLE_FILE, 'utf8') });
  expect(run).toEqual({ adopt: 'not needed', loaded: [{ version: 1, name: release.migrations[0]?.name, status: 'installed' }], plan: [], events: [], schemaVersion: 1 });
});

test('an install by an owner that isn\'t a superuser records the base, and that owner migrates after SET ROLE', async () => {
  await withScratch(async (scratch) => {
    await scratch.install();
    const s = await scratch.session(true);
    expect((await s.query('select version, checksum, recorded_by from ripresa.migrations')).rows).toEqual([
      { version: 1, checksum: releaseBundle().migrations[0]?.checksum, recorded_by: 'install' },
    ]);
    const steps: Step[] = [{ ...COLUMN, statement: 'alter table ripresa.queues add column e17_note text', verify: { column: ['ripresa.queues', 'e17_note'] } }, FINISH];
    const migration = { version: 2, name: 'queue note', steps };
    const sum = (await s.query<{ sum: string }>('select ripresa.migration_checksum($1::jsonb) as sum', [JSON.stringify(migration)])).rows[0]!.sum;
    const bundle = releaseBundle();
    bundle.migrations.push({ ...migration, checksum: sum });
    const run = await migrate({ url: scratch.directUrl, role: scratch.owner, bundle: JSON.stringify(bundle) });
    expect([run.adopt, run.loaded.map((m) => m.status), run.schemaVersion]).toEqual(['not needed', ['installed', 'registered'], 2]);
    // What the migration created belongs to the owner, so the lock-down at its end could be exact.
    expect((await s.query("select pg_get_userbyid(c.relowner) as owner from pg_class c where c.oid = 'ripresa.queues'::regclass")).rows).toEqual([{ owner: scratch.owner }]);
  });
});

test('a checksum is mandatory and covers the whole migration: a bundle edited without it, or edited under it, is refused, dry run included (review F11)', async ({ db }) => {
  const good = await bundleWith(db, [{ name: 'bucket column', steps: [COLUMN, FINISH] }]);
  // The review's case: an edited step and no checksum, which the prototype's dry run accepted.
  const unsummed = structuredClone(good);
  delete unsummed.migrations[1]?.checksum;
  (unsummed.migrations[1]?.steps as Record<string, unknown>[])[0]!.statement = 'alter table ripresa.tasks add column pwned int';
  for (const dryRun of [true, false]) {
    const error = await failure(db, unsummed, dryRun);
    expect([error?.code, error?.message]).toEqual(['22023', 'migrate_load failed: 22023: migration 2: checksum: the SHA-256 its release computed, 64 hex digits; every migration of format 1 has one']);
  }
  // Edited under its checksum: any member, the name and the version included.
  for (const edit of [
    (m: Record<string, unknown>) => ((m.steps as Record<string, unknown>[])[0]!.lock_budget_ms = 60_000),
    (m: Record<string, unknown>) => (m.name = 'something else'),
  ]) {
    const tampered = structuredClone(good);
    edit(tampered.migrations[1]!);
    const error = await failure(db, tampered, true);
    expect(error?.code).toBe('22023');
    expect(error?.message).toMatch(/^migrate_load failed: 22023: migration 2: the bundle says checksum [0-9a-f]{64}, its content hashes to [0-9a-f]{64}: the bundle is damaged$/);
  }
  expect(await db.query('select version from ripresa.migrations order by version')).toEqual([{ version: 1 }]);

  // Applied, then offered again with other steps under a checksum that matches them: this database
  // was migrated by a different bundle.
  expect((await migrate({ url: db.directUrl, bundle: JSON.stringify(good) })).schemaVersion).toBe(2);
  const other = await bundleWith(db, [{ name: 'bucket column', steps: [{ ...COLUMN, lock_budget_ms: 200 }, FINISH] }]);
  const error = await failure(db, other);
  expect(error?.code).toBe('22023');
  expect(error?.message).toMatch(
    /^migrate_load failed: 22023: migration 2 \(bucket column\) is recorded here with checksum [0-9a-f]{64}; this bundle's is [0-9a-f]{64}: this database was installed or migrated from a different bundle$/,
  );
});

test('a bundle that isn\'t format 1, a step with members format 1 doesn\'t have, a nontx step without its cleanup, and a step that blocks writes but isn\'t a tx step are refused', async ({ db }) => {
  const cases: [string, (b: Bundle) => void, string][] = [
    // migrate_adopt reads the bundle's envelope first; migrate_load reads every migration.
    ['format 2', (b) => (b.format = 2), 'migrate_adopt failed: 22023: migrations: bundle format 2; this engine reads format 1'],
    ['unknown step member', (b) => ((b.migrations[1]!.steps as Record<string, unknown>[])[0]!.retries = 3), 'migrate_load failed: 22023: migration 2: step 1: unknown members retries (bundle format 1)'],
    ['nontx without cleanup', (b) => ((b.migrations[1]!.steps as Record<string, unknown>[])[0]!.kind = 'nontx'), 'migrate_load failed: 22023: migration 2: step 1: a nontx step needs cleanup'],
    [
      'no finish',
      (b) => (b.migrations[1]!.steps as unknown[]).pop(),
      'migrate_load failed: 22023: migration 2: step 1: the last step of every migration is a tx step running exactly select ripresa.migration_finish()',
    ],
    [
      'a blocking lock without a budget',
      (b) => ((b.migrations[1]!.steps as Record<string, unknown>[])[0]!.lock_budget_ms = 0),
      'migrate_load failed: 22023: migration 2: step 1: lock_budget_ms: an integer from 0 to 60000, at least 1 for a lock that blocks writes',
    ],
    // Review R4: lock_timeout bounds the wait for the lock, not the hold, and a batch's report
    // needs its row count, so it can't go in one message with its statement.
    [
      'a batch that blocks writes',
      (b) => ((b.migrations[1]!.steps as Record<string, unknown>[])[0]!.kind = 'batch'),
      'migrate_load failed: 22023: migration 2: step 1: locks: a step whose lock blocks writes (ShareLock and stronger) is a tx step, a catalog-only change whose statement, migrate_done and COMMIT the client sends in one message',
    ],
  ];
  for (const [label, edit, message] of cases) {
    const bundle = releaseBundle();
    const migration: Record<string, unknown> = { version: 2, name: 'bucket column', steps: [{ ...COLUMN }, FINISH] };
    bundle.migrations.push(migration);
    edit(bundle);
    if (bundle.migrations[1] !== undefined) bundle.migrations[1].checksum = await checksum(db, bundle.migrations[1]);
    const error = await failure(db, bundle, true);
    expect({ label, code: error?.code, message: error?.message?.slice(0, message.length) }).toEqual({ label, code: '22023', message });
  }
});

test('conditions and estimates name Ripresa\'s objects schema-qualified, never through search_path (review F12)', async ({ db }) => {
  for (const verify of [
    { index_valid: 'e17_tasks_bucket' },
    { relation: 'public.e17_table' },
    { column: ['tasks', 'e17_bucket'] },
    { function: 'machinery_version()' },
    { detached: ['ripresa.e17_fin', 'e17_fin_b1'] },
  ]) {
    const bundle = await bundleWith(db, [{ name: 'unqualified', steps: [{ ...COLUMN, verify }, FINISH] }]);
    const error = await failure(db, bundle, true);
    expect({ verify, code: error?.code }).toEqual({ verify, code: '22023' });
    expect(error?.message ?? '').toMatch(/^migrate_load failed: 22023: migration 2: step 1: verify: [a-z_]+: .*in ripresa or ripresa_v1$/);
  }
  const estimate = await bundleWith(db, [{ name: 'unqualified', steps: [{ ...COLUMN, estimate: { rows_of: 'tasks', us_per_row: 1 } }, FINISH] }]);
  expect((await failure(db, estimate, true))?.message).toBe('migrate_load failed: 22023: migration 2: step 1: estimate: rows_of names a table as schema.name, in ripresa or ripresa_v1');
});

test('a bundle must reach the database\'s next migration, and an older client leaves a newer bundle\'s unfinished migration alone', async ({ db }) => {
  // A bundle that starts past the database's next migration: a bundle starts at its base, version 1
  // (Astra's E17 B3).
  const ahead: Bundle = { format: 1, migrations: [] };
  const three = { version: 3, name: 'three', steps: [COLUMN, FINISH] };
  ahead.migrations.push({ ...three, checksum: await checksum(db, three) });
  expect((await failure(db, ahead))?.message).toBe(
    'migrate_adopt failed: 22023: migrations: the bundle\'s first migration: an object whose version is 1, not 3: a bundle of format 1 holds every migration from its base, version 1',
  );

  // A newer bundle's migration that stopped half way (its check fails), then the release bundle.
  const check: Step = { kind: 'check', statement: 'select 1 where false', message: 'the backfill isn\'t done', locks: 'AccessShareLock', lock_budget_ms: 0, timeout_ms: 5_000 };
  const newer = await bundleWith(db, [{ name: 'gated', steps: [COLUMN, check, FINISH] }]);
  const stopped = await migrate({ url: db.directUrl, bundle: JSON.stringify(newer) }).then(
    () => null,
    (error: unknown) => error as MigrationError,
  );
  expect([stopped?.code, stopped?.message]).toEqual(['55000', 'migration 2 step 2 (check, run) failed: 55000: migration 2 step 2: the backfill isn\'t done']);
  const older = await failure(db, releaseBundle());
  expect([older?.code, older?.message]).toEqual([
    '55000',
    'migrate_load failed: 55000: migration 2 (gated) was registered by a newer bundle and isn\'t finished: finish it with the client of the release that ships it',
  ]);

  // Finished, the newer migration is just newer: the older client has nothing to run.
  await db.query("update ripresa.migration_steps set statement = 'select 1' where version = 2 and step = 2");
  expect((await migrate({ url: db.directUrl, bundle: JSON.stringify(newer) })).schemaVersion).toBe(2);
  const run = await migrate({ url: db.directUrl, bundle: JSON.stringify(releaseBundle()) });
  expect(run.loaded.map((m) => `${m.version} ${m.status}`)).toEqual(['1 installed', '2 newer']);
  expect(run.events).toEqual([]);
});

test('the machinery is upgraded by a migration\'s steps, under their checksum and lock budget, never by the client (review F11)', async ({ db }) => {
  const upgrade: Step = {
    kind: 'tx',
    statement: 'create or replace function ripresa.machinery_version() returns int language sql immutable parallel safe as $$ select 2 $$',
    verify: { function: 'ripresa.machinery_version()' },
    locks: 'RowExclusiveLock',
    lock_budget_ms: 0,
    timeout_ms: 5_000,
  };
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'machinery 2', steps: [upgrade, FINISH] }]));
  const dry = await migrate({ url: db.directUrl, bundle, dryRun: true });
  expect(dry.plan.map((s) => [s.version, s.step, s.kind, s.locks, s.lock_budget_ms])).toEqual([
    [2, 1, 'tx', 'RowExclusiveLock', null],
    [2, 2, 'tx', 'RowExclusiveLock', null],
  ]);
  expect((await db.one<{ v: number }>('select ripresa.machinery_version() as v')).v).toBe(1);
  const run = await migrate({ url: db.directUrl, bundle });
  expect(run.events.map((e) => `${e.step} ${e.status}`)).toEqual(['1 done', '2 applied']);
  expect((await db.one<{ v: number }>('select ripresa.machinery_version() as v')).v).toBe(2);
});

test('a bundle whose first migration isn\'t version 1 is refused before adoption, load or a dry run writes anything: a base numbered 9, and a bundle without its base, on a current install and on one awaiting adoption (Astra\'s E17 B3)', async ({ db }) => {
  // The shipped base, numbered 9 and checksummed again; and a base-plus-version-2 bundle without its base.
  const nine = releaseBundle();
  const base: Record<string, unknown> = { ...nine.migrations[0]!, version: 9 };
  delete base.checksum;
  nine.migrations[0] = { ...base, checksum: await checksum(db, base) };
  const suffix = await bundleWith(db, [{ name: 'suffix-only probe', steps: [FINISH] }]);
  suffix.migrations.shift();
  const cases: [string, Bundle, number][] = [
    ['a base numbered 9', nine, 9],
    ['a bundle without its base', suffix, 2],
  ];
  const refused = (v: number): string =>
    `migrate_adopt failed: 22023: migrations: the bundle's first migration: an object whose version is 1, not ${v}: a bundle of format 1 holds every migration from its base, version 1`;
  for (const [what, bundle, v] of cases) {
    for (const dryRun of [false, true]) {
      const error = await failure(db, bundle, dryRun);
      expect({ what, dryRun, code: error?.code, message: error?.message }).toEqual({ what, dryRun, code: '22023', message: refused(v) });
    }
  }
  expect(await db.query('select version, recorded_by from ripresa.migrations order by version')).toEqual([{ version: 1, recorded_by: 'install' }]);

  // An install from before E17, 970 to 974 run on it: it records no migration until it is adopted.
  await withScratch(async (scratch) => {
    const owner = await scratch.session(true);
    const files = engineSql().files;
    await owner.query('begin');
    for (const file of files.filter((f) => !/^97\d_/.test(f.name))) await owner.query(file.text);
    await owner.query('commit');
    await owner.query('begin');
    for (const file of files.filter((f) => /^97\d_/.test(f.name))) await owner.query(file.text);
    await owner.query('commit');
    for (const [what, bundle, v] of cases) {
      for (const dryRun of [false, true]) {
        const error = await sqlError(migrate({ url: scratch.directUrl, role: scratch.owner, bundle: JSON.stringify(bundle), dryRun }));
        expect({ what, dryRun, code: error?.code, message: error?.message }).toEqual({ what, dryRun, code: '22023', message: refused(v) });
      }
    }
    expect((await owner.query('select count(*)::int as n from ripresa.migrations')).rows).toEqual([{ n: 0 }]);
    // The release bundle, which starts at its base, is adopted.
    const run = await migrate({ url: scratch.directUrl, role: scratch.owner, bundle: JSON.stringify(releaseBundle()) });
    expect([run.adopt, run.schemaVersion]).toEqual(['adopted', 1]);
  });
});

/**
 * Every object of the database outside Ripresa's two schemas and the system's (pg_catalog,
 * information_schema, pg_toast, and the temporary schemas the server makes for sessions), with
 * its owner and ACL. That is the other schemas and what is in them (relations and their columns'
 * ACLs, routines, types, operators with their classes and families, collations, conversions, text
 * search objects, statistics, constraints, triggers, policies and rules), and the objects of no
 * schema: the database itself and its settings, extensions, languages, casts, transforms, access
 * methods, event triggers, foreign-data wrappers, servers and user mappings, publications,
 * subscriptions, default privileges and large objects. Roles, memberships, tablespaces and
 * parameter privileges are the cluster's, which other tests change at any moment; a step's
 * memberships are checked at its report instead.
 */
const OUTSIDE = `
with outside as (
  select n.oid, n.nspname from pg_namespace as n
  where n.nspname not in ('ripresa', 'ripresa_v1', 'pg_catalog', 'information_schema', 'pg_toast')
    and n.nspname !~ '^pg_(toast_)?temp_'
)
select x.kind, x.name, x.owner, x.acl from (
  select 'schema' as kind, o.nspname::text as name, pg_get_userbyid(n.nspowner)::text as owner, n.nspacl::text as acl
    from pg_namespace as n join outside as o on o.oid = n.oid
  union all
  select 'relation ' || c.relkind::text, c.oid::regclass::text, pg_get_userbyid(c.relowner), c.relacl::text
    from pg_class as c join outside as o on o.oid = c.relnamespace
  union all
  select 'column', c.oid::regclass::text || '.' || a.attname, null, a.attacl::text
    from pg_attribute as a join pg_class as c on c.oid = a.attrelid join outside as o on o.oid = c.relnamespace
    where a.attacl is not null
  union all
  select 'routine', p.oid::regprocedure::text, pg_get_userbyid(p.proowner), p.proacl::text
    from pg_proc as p join outside as o on o.oid = p.pronamespace
  union all
  select 'type', t.oid::regtype::text, pg_get_userbyid(t.typowner), t.typacl::text
    from pg_type as t join outside as o on o.oid = t.typnamespace
  union all
  select 'operator', p.oid::regoperator::text, pg_get_userbyid(p.oprowner), null
    from pg_operator as p join outside as o on o.oid = p.oprnamespace
  union all
  select 'operator class', o.nspname || '.' || c.opcname, pg_get_userbyid(c.opcowner), null
    from pg_opclass as c join outside as o on o.oid = c.opcnamespace
  union all
  select 'operator family', o.nspname || '.' || f.opfname, pg_get_userbyid(f.opfowner), null
    from pg_opfamily as f join outside as o on o.oid = f.opfnamespace
  union all
  select 'collation', o.nspname || '.' || c.collname, pg_get_userbyid(c.collowner), null
    from pg_collation as c join outside as o on o.oid = c.collnamespace
  union all
  select 'conversion', o.nspname || '.' || c.conname, pg_get_userbyid(c.conowner), null
    from pg_conversion as c join outside as o on o.oid = c.connamespace
  union all
  select 'text search configuration', o.nspname || '.' || c.cfgname, pg_get_userbyid(c.cfgowner), null
    from pg_ts_config as c join outside as o on o.oid = c.cfgnamespace
  union all
  select 'text search dictionary', o.nspname || '.' || d.dictname, pg_get_userbyid(d.dictowner), null
    from pg_ts_dict as d join outside as o on o.oid = d.dictnamespace
  union all
  select 'text search parser', o.nspname || '.' || p.prsname, null, null
    from pg_ts_parser as p join outside as o on o.oid = p.prsnamespace
  union all
  select 'text search template', o.nspname || '.' || t.tmplname, null, null
    from pg_ts_template as t join outside as o on o.oid = t.tmplnamespace
  union all
  select 'statistics', o.nspname || '.' || s.stxname, pg_get_userbyid(s.stxowner), null
    from pg_statistic_ext as s join outside as o on o.oid = s.stxnamespace
  union all
  select 'constraint', o.nspname || '.' || c.conname, null, null
    from pg_constraint as c join outside as o on o.oid = c.connamespace
  union all
  select 'trigger', t.tgname || ' on ' || c.oid::regclass::text, null, null
    from pg_trigger as t join pg_class as c on c.oid = t.tgrelid join outside as o on o.oid = c.relnamespace
  union all
  select 'policy', p.polname || ' on ' || c.oid::regclass::text, null, null
    from pg_policy as p join pg_class as c on c.oid = p.polrelid join outside as o on o.oid = c.relnamespace
  union all
  select 'rule', r.rulename || ' on ' || c.oid::regclass::text, null, null
    from pg_rewrite as r join pg_class as c on c.oid = r.ev_class join outside as o on o.oid = c.relnamespace
  union all
  select 'extension', e.extname, pg_get_userbyid(e.extowner), null
    from pg_extension as e join pg_namespace as n on n.oid = e.extnamespace
    where n.nspname not in ('ripresa', 'ripresa_v1')
  union all
  select 'database', d.datname, pg_get_userbyid(d.datdba), d.datacl::text
    from pg_database as d where d.datname = current_database()
  union all
  select 'database setting', coalesce(pg_get_userbyid(nullif(s.setrole, 0))::text, 'every role'), null, s.setconfig::text
    from pg_db_role_setting as s join pg_database as d on d.oid = s.setdatabase where d.datname = current_database()
  union all
  select 'language', l.lanname, pg_get_userbyid(l.lanowner), l.lanacl::text from pg_language as l
  union all
  select 'cast', format('%s as %s', c.castsource::regtype, c.casttarget::regtype), null, null
    from pg_cast as c where c.oid >= 16384
  union all
  select 'transform', format('%s for %s', t.trftype::regtype, l.lanname), null, null
    from pg_transform as t join pg_language as l on l.oid = t.trflang
  union all
  select 'access method', a.amname, null, null from pg_am as a where a.oid >= 16384
  union all
  select 'event trigger', e.evtname, pg_get_userbyid(e.evtowner), null from pg_event_trigger as e
  union all
  select 'foreign-data wrapper', w.fdwname, pg_get_userbyid(w.fdwowner), w.fdwacl::text from pg_foreign_data_wrapper as w
  union all
  select 'server', s.srvname, pg_get_userbyid(s.srvowner), s.srvacl::text from pg_foreign_server as s
  union all
  select 'user mapping', s.srvname || ' for ' || coalesce(pg_get_userbyid(nullif(u.umuser, 0))::text, 'public'), null, null
    from pg_user_mapping as u join pg_foreign_server as s on s.oid = u.umserver
  union all
  select 'publication', p.pubname, pg_get_userbyid(p.pubowner), null from pg_publication as p
  union all
  select 'subscription', s.subname, pg_get_userbyid(s.subowner), null
    from pg_subscription as s join pg_database as d on d.oid = s.subdbid where d.datname = current_database()
  union all
  select 'default privileges', coalesce(n.nspname::text, 'every schema') || ' ' || a.defaclobjtype::text, pg_get_userbyid(a.defaclrole), a.defaclacl::text
    from pg_default_acl as a left join pg_namespace as n on n.oid = a.defaclnamespace
    where n.nspname is null or n.nspname not in ('ripresa', 'ripresa_v1')
  union all
  select 'large object', l.oid::text, pg_get_userbyid(l.lomowner), l.lomacl::text from pg_largeobject_metadata as l
) as x
order by x.kind, x.name, x.owner, x.acl`;

test('a release creates and changes objects only in Ripresa\'s two schemas: every migration of the shipped bundle, applied to a scratch install, leaves every object outside them as it was, with its owner and ACL, and so does the install (round 6)', async () => {
  await withScratch(async (scratch) => {
    const admin = await scratch.session();
    const outside = async (): Promise<{ kind: string; name: string; owner: string | null; acl: string | null }[]> => (await admin.query(OUTSIDE)).rows;
    const empty = await outside();
    // Not vacuous: the database itself and the schema public are there, with their owners.
    expect(empty.filter((o) => o.kind === 'database' || o.kind === 'schema').map((o) => `${o.kind} ${o.name} ${o.owner}`)).toEqual([
      `database ${scratch.name} ${scratch.owner}`,
      'schema public pg_database_owner',
    ]);
    await scratch.install();
    const before = await outside();
    expect(before).toEqual(empty);
    const run = await migrate({ url: scratch.directUrl, role: scratch.owner, bundle: readFileSync(BUNDLE_FILE, 'utf8') });
    expect(run.schemaVersion).toBe(Number(releaseBundle().migrations.at(-1)?.version));
    expect((await admin.query('select count(*)::int as n from ripresa.migrations where applied_at is null')).rows).toEqual([{ n: 0 }]);
    expect(await outside()).toEqual(before);
  });
});
