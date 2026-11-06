// Bundles and checksums (E17, review F11 and F12): the release bundle is the base every install
// records; a checksum is mandatory and covers the whole migration; a bundle that doesn't match
// the database, skips a migration or carries an unqualified name is refused; an older client
// leaves a newer bundle's unfinished migration alone; the machinery itself is upgraded by a
// migration's steps; and a release creates and changes objects only in Ripresa's two schemas,
// every object outside them compared by what it is as well as by its owner and ACL (outside.ts).
// Contract: "Upgrades and history (E17)", "The bundle" and "What the engine guarantees".

import { engineSql } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { MigrationError, migrate } from '../../support/migrate.ts';
import { quoteIdent, sqlError, withScratch } from '../security/helpers.ts';
import { BUNDLE_FILE, FINISH, bundleWith, checksum, releaseBundle } from './helpers.ts';
import type { Bundle, Step } from './helpers.ts';
import { changedObjects, outsideObjects } from './outside.ts';
import type { OutsideObject } from './outside.ts';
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

test('a release creates and changes objects only in Ripresa\'s two schemas: every migration of the shipped bundle, applied to a scratch install, leaves every object outside them as it was, with its definition, owner and ACL, and so does the install (round 6; definitions in round 7)', async () => {
  await withScratch(async (scratch) => {
    const admin = await scratch.session();
    const outside = (): Promise<OutsideObject[]> => outsideObjects(admin);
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

const outsideStep = (statement: string): Step => ({ kind: 'tx', statement, locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000 });

test('the comparison sees what an object outside the two schemas is, not only who owns it: a throwaway migration that changes an existing outside function\'s body, adds a column, changes a trigger or a policy, or adds a table to a publication, and an ALTER DATABASE ... SET, each changes the listing (Astra\'s S1-R6)', async ({ db }) => {
  await withScratch(async (scratch) => {
    await scratch.install();
    const admin = await scratch.session();
    const owner = await scratch.session(true);
    // An application's objects in the schema public, the owner's, there before the migrations.
    await owner.query(`
      create function public.rv_existing() returns int language sql as 'select 1';
      create table public.rv_t (a int);
      create table public.rv_u (a int);
      create function public.rv_trigger() returns trigger language plpgsql as 'begin return new; end';
      create trigger rv_trigger before insert on public.rv_t for each row execute function public.rv_trigger();
      create policy rv_policy on public.rv_t using (true);
      create publication rv_pub for table public.rv_t`);
    const controls: readonly (readonly [string, string, string])[] = [
      ['a changed body of an existing outside function', "create or replace function public.rv_existing() returns int language sql as 'select 2'", 'routine public.rv_existing()'],
      ['an added column', 'alter table public.rv_t add column b int', 'relation r public.rv_t'],
      ['a changed trigger', 'create or replace trigger rv_trigger after insert on public.rv_t for each row execute function public.rv_trigger()', 'trigger rv_trigger on public.rv_t'],
      ['a changed policy', 'alter policy rv_policy on public.rv_t using (false)', 'policy rv_policy on public.rv_t'],
      ['a table added to an existing publication', 'alter publication rv_pub add table public.rv_u', 'publication rv_pub'],
    ];
    const migrations: { name: string; steps: Step[] }[] = [];
    let before = await outsideObjects(admin);
    const seen: unknown[] = [];
    for (const [name, statement] of controls) {
      migrations.push({ name, steps: [outsideStep(statement), FINISH] });
      const run = await migrate({ url: scratch.directUrl, role: scratch.owner, bundle: JSON.stringify(await bundleWith(db, migrations)) });
      const after = await outsideObjects(admin);
      seen.push([name, run.schemaVersion, changedObjects(before, after)]);
      before = after;
    }
    expect(seen).toEqual(controls.map(([name, , changed], i) => [name, 2 + i, [changed]]));
    // ALTER DATABASE ... SET: a step that runs it fails its report, which refuses a write to the
    // cluster's catalogs (cluster.e2e.ts), so it runs here as the operator would; the listing sees it.
    const alter = `alter database ${quoteIdent(scratch.name)} set work_mem = '1MB'`;
    migrations.push({ name: 'a database setting', steps: [outsideStep(alter), FINISH] });
    const refused = await sqlError(migrate({ url: scratch.directUrl, role: scratch.owner, bundle: JSON.stringify(await bundleWith(db, migrations)) }));
    expect([refused?.code, changedObjects(before, await outsideObjects(admin))]).toEqual(['42501', []]);
    await admin.query(alter);
    expect(changedObjects(before, await outsideObjects(admin))).toEqual(['database setting every role']);
  });
});

test('the comparison sees the dependencies that change what a drop does: a sequence\'s owning column (OWNED BY, set and removed, and an identity column\'s sequence), an extension\'s members (ALTER EXTENSION ... ADD and DROP) and ALTER FUNCTION ... DEPENDS ON EXTENSION each change the listing (round 8, Astra\'s S1-R7)', async ({ db }) => {
  await withScratch(async (scratch) => {
    await scratch.install();
    const admin = await scratch.session();
    const owner = await scratch.session(true);
    await owner.query(`
      create table public.rv_owned (x int, y int not null);
      create sequence public.rv_seq;
      create function public.rv_existing() returns int language sql as 'select 1';
      create function public.rv_member() returns int language sql as 'select 1'`);
    // A trusted extension the owner creates, and so owns: contrib may be missing from a server.
    const extension = (await admin.query("select 1 from pg_available_extensions where name = 'fuzzystrmatch'")).rowCount === 1;
    if (extension) await owner.query('create extension fuzzystrmatch schema public');
    const owned = ['dependency sequence public.rv_seq on column x of table public.rv_owned', 'relation S public.rv_seq'];
    const controls: readonly (readonly [string, string, readonly string[]])[] = [
      ["a sequence owned by a column (Astra's probe)", 'alter sequence public.rv_seq owned by public.rv_owned.x', owned],
      ['the same sequence owned by none again', 'alter sequence public.rv_seq owned by none', owned],
      [
        'an identity column, whose sequence it owns',
        'alter table public.rv_owned alter column y add generated always as identity',
        ['dependency sequence public.rv_owned_y_seq on column y of table public.rv_owned', 'relation S public.rv_owned_y_seq', 'relation r public.rv_owned'],
      ],
      ...(extension
        ? ([
            ['a function made a member of an extension', 'alter extension fuzzystrmatch add function public.rv_member()', ['dependency function public.rv_member() on extension fuzzystrmatch']],
            ['the member dropped from it again', 'alter extension fuzzystrmatch drop function public.rv_member()', ['dependency function public.rv_member() on extension fuzzystrmatch']],
            ['a function that depends on an extension', 'alter function public.rv_existing() depends on extension fuzzystrmatch', ['dependency function public.rv_existing() on extension fuzzystrmatch']],
            // Ripresa's side of a dependency on an outside object: dropping the extension would drop it.
            ['a Ripresa function that depends on an outside extension', 'alter function ripresa.migration_owner() depends on extension fuzzystrmatch', ['dependency function ripresa.migration_owner() on extension fuzzystrmatch']],
          ] as const)
        : []),
    ];
    const migrations: { name: string; steps: Step[] }[] = [];
    let before = await outsideObjects(admin);
    const seen: unknown[] = [];
    for (const [name, statement] of controls) {
      migrations.push({ name, steps: [outsideStep(statement), FINISH] });
      const run = await migrate({ url: scratch.directUrl, role: scratch.owner, bundle: JSON.stringify(await bundleWith(db, migrations)) });
      const after = await outsideObjects(admin);
      seen.push([name, run.schemaVersion, changedObjects(before, after)]);
      before = after;
    }
    expect(seen).toEqual(controls.map(([name, , changed], i) => [name, 2 + i, [...changed]]));
  });
});

test('the comparison sees an outside extension\'s dependencies wherever the extension lives: a Ripresa function that DEPENDS ON EXTENSION plpgsql, in pg_catalog, and NO DEPENDS again, and one made a member of, then dropped from, an extension the owner installed in pg_catalog, each as a step of a checksummed migration, change the listing; plpgsql\'s own members stay out (round 9, Astra\'s B1-R8)', async ({ db }) => {
  await withScratch(async (scratch) => {
    await scratch.install();
    const admin = await scratch.session();
    const owner = await scratch.session(true);
    // The owner isn't a superuser: ALTER ... DEPENDS ON EXTENSION checks only the function's
    // ownership, never a privilege on the extension (alter.c, ExecAlterObjectDependsStmt, 15 to 18).
    expect((await owner.query('select rolsuper from pg_roles where rolname = current_user')).rows).toEqual([{ rolsuper: false }]);
    // A trusted extension the owner installs in pg_catalog, and so owns: contrib may be missing.
    const extension = (await admin.query("select 1 from pg_available_extensions where name = 'fuzzystrmatch'")).rowCount === 1;
    if (extension) await owner.query('create extension fuzzystrmatch schema pg_catalog');
    let before = await outsideObjects(admin);
    // The system's own rows stay out: plpgsql's functions in pg_catalog aren't listed as its members.
    expect(before.filter((o) => o.kind === 'dependency' && o.name.endsWith(' on extension plpgsql')).map((o) => o.name)).toEqual([
      'language plpgsql on extension plpgsql',
    ]);
    const plpgsql = ['dependency function ripresa.migration_owner() on extension plpgsql'];
    const member = ['dependency function ripresa.migration_owner() on extension fuzzystrmatch'];
    const controls: readonly (readonly [string, string, readonly string[]])[] = [
      ["a Ripresa function that depends on plpgsql (Astra's step probe)", 'alter function ripresa.migration_owner() depends on extension plpgsql', plpgsql],
      ['the same dependency removed', 'alter function ripresa.migration_owner() no depends on extension plpgsql', plpgsql],
      ...(extension
        ? ([
            ['a Ripresa function made a member of an extension in pg_catalog', 'alter extension fuzzystrmatch add function ripresa.migration_owner()', member],
            ['the member dropped from it again', 'alter extension fuzzystrmatch drop function ripresa.migration_owner()', member],
          ] as const)
        : []),
    ];
    const migrations: { name: string; steps: Step[] }[] = [];
    const seen: unknown[] = [];
    for (const [name, statement] of controls) {
      migrations.push({ name, steps: [outsideStep(statement), FINISH] });
      const run = await migrate({ url: scratch.directUrl, role: scratch.owner, bundle: JSON.stringify(await bundleWith(db, migrations)) });
      const after = await outsideObjects(admin);
      seen.push([name, run.schemaVersion, changedObjects(before, after)]);
      before = after;
    }
    expect(seen).toEqual(controls.map(([name, , changed], i) => [name, 2 + i, [...changed]]));
  });
});

test('the comparison sees a large object\'s logical contents, not only its stored bytes: a truncate and rewrite that moves the data to another page, and a sparse write at an offset that keeps the stored bytes\' concatenation, each change the listing, and the contents read back differ (round 8, Astra\'s S2-R7)', async ({ db }) => {
  await withScratch(async (scratch) => {
    await scratch.install();
    const admin = await scratch.session();
    const owner = await scratch.session(true);
    const object = async (bytes: string): Promise<number> => (await owner.query<{ o: number }>('select lo_from_bytea(0, convert_to($1, \'UTF8\'))::int as o', [bytes])).rows[0]!.o;
    const [moved, sparse] = [await object('x'), await object('ab')];
    const contents = async (oid: number): Promise<{ length: number; md5: string }> =>
      (await admin.query<{ length: number; md5: string }>('select octet_length(lo_get($1)) as length, md5(lo_get($1)) as md5', [oid])).rows[0]!;
    const controls: readonly (readonly [string, number, string])[] = [
      // Astra's probe: 'x' moves from page 0 to page 1, 2,049 bytes read back.
      ['a truncate and rewrite that moves the data to another page', moved, `select lo_truncate(lo_open(${moved}, 131072), 0); select lo_put(${moved}, 2048, 'x'::bytea)`],
      // 'a' on page 0 and 'b' on page 2, with holes between: 'ab' concatenated, as before.
      ['a sparse write at an offset', sparse, `select lo_truncate(lo_open(${sparse}, 131072), 0); select lo_put(${sparse}, 0, 'a'::bytea); select lo_put(${sparse}, 4096, 'b'::bytea)`],
    ];
    const migrations: { name: string; steps: Step[] }[] = [];
    let before = await outsideObjects(admin);
    const seen: unknown[] = [];
    for (const [name, oid, statement] of controls) {
      const read = await contents(oid);
      migrations.push({ name, steps: [outsideStep(statement), FINISH] });
      const run = await migrate({ url: scratch.directUrl, role: scratch.owner, bundle: JSON.stringify(await bundleWith(db, migrations)) });
      const after = await outsideObjects(admin);
      seen.push([name, run.schemaVersion, changedObjects(before, after), (await contents(oid)).length !== read.length]);
      before = after;
    }
    expect(seen).toEqual(controls.map(([name, oid], i) => [name, 2 + i, [`large object ${oid}`], true]));
  });
});
