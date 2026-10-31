// Replacing a recorded migration that can never complete (E17, review R5; the coordinator's
// decision "E17: replacing a broken migration"): a release lists the recorded checksum in its
// corrected migration's replaces, which its own checksum covers, and migrate_load swaps in the
// steps not done or started, records the swap, and goes on. Refused when the replacement changes a
// step done or started here, doesn't list the recorded checksum, or meets an applied migration,
// which a release fixes forward instead. Contract: "Upgrades and history (E17)", "The bundle".

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { migrate } from '../../support/migrate.ts';
import { sqlError } from '../security/helpers.ts';
import { FINISH, checksum, releaseBundle, steps } from './helpers.ts';
import type { Bundle, Step } from './helpers.ts';

const COLUMN: Step = {
  kind: 'tx',
  statement: 'alter table ripresa.tasks add column e17_bucket int',
  verify: { column: ['ripresa.tasks', 'e17_bucket'] },
  locks: 'AccessExclusiveLock',
  lock_budget_ms: 300,
  timeout_ms: 5_000,
};

const gate = (statement: string): Step => ({ kind: 'check', statement, message: 'e17: the gate is not met', locks: 'AccessShareLock', lock_budget_ms: 0, timeout_ms: 5_000 });

/** The steps the replacements of migration 2 kept, in order: the members the tests look at. */
async function replacedSteps(db: TestDb): Promise<Record<string, unknown>[]> {
  return db.query(
    `select (e ->> 'step')::int as step, e ->> 'kind' as kind, e ->> 'statement' as statement, (e ->> 'attempts')::int as attempts,
            (e ->> 'cleanups')::int as cleanups, e ->> 'last_error' as last_error
       from ripresa.migration_replacements as r cross join jsonb_array_elements(r.replaced_steps) as e
      where r.version = 2 order by r.replaced_at, 1`,
  );
}

/** The release bundle and migration 2, checksummed, with its members as given. */
async function bundleOf(db: TestDb, migration: Record<string, unknown>): Promise<{ bundle: string; sum: string }> {
  const bundle: Bundle = releaseBundle();
  const sum = await checksum(db, { version: 2, ...migration });
  bundle.migrations.push({ version: 2, ...migration, checksum: sum });
  return { bundle: JSON.stringify(bundle), sum };
}

test('a release replaces a recorded migration that can never complete: the review\'s broken check, replaced by its corrected migration, which applies, with a row of history (review R5)', async ({ db }) => {
  // The review's reproduction: a gate that is never met stops the migration, and with it every later one.
  const broken = await bundleOf(db, { name: 'gated column', steps: [COLUMN, gate('select 1 where false'), FINISH] });
  const stopped = await sqlError(migrate({ url: db.directUrl, bundle: broken.bundle }));
  expect([stopped?.code, stopped?.message]).toEqual(['55000', 'migration 2 step 2 (check, run) failed: 55000: migration 2 step 2: e17: the gate is not met']);

  // Its corrected release: the same steps up to the broken one, which it fixes, and replaces.
  const fixed = await bundleOf(db, { name: 'gated column', replaces: [broken.sum], steps: [COLUMN, gate('select 1'), FINISH] });
  const dry = await migrate({ url: db.directUrl, bundle: fixed.bundle, dryRun: true });
  expect([dry.loaded.map((m) => `${m.version} ${m.status}`), dry.plan.map((s) => `${s.step} ${s.next}`)]).toEqual([['1 installed', '2 replaced'], ['2 run', '3 run']]);
  expect(await db.query('select count(*)::int as n from ripresa.migration_replacements')).toEqual([{ n: 0 }]);
  const run = await migrate({ url: db.directUrl, bundle: fixed.bundle });
  expect(run.loaded.map((m) => `${m.version} ${m.status}`)).toEqual(['1 installed', '2 replaced']);
  expect(run.events.map((e) => `${e.step} ${e.status}`)).toEqual(['2 done', '3 applied']);
  expect(run.schemaVersion).toBe(2);
  // The step done before the replacement kept its record; the history row says what replaced what.
  expect(await steps(db, 2)).toEqual([
    { step: 1, started: false, done: true, attempts: 1, cleanups: 0 },
    { step: 2, started: false, done: true, attempts: 1, cleanups: 0 },
    { step: 3, started: false, done: true, attempts: 1, cleanups: 0 },
  ]);
  expect(await db.query('select version, checksum from ripresa.migrations where version = 2')).toEqual([{ version: 2, checksum: fixed.sum }]);
  expect(await db.query('select version, old_checksum, new_checksum, replaced_at is not null as at from ripresa.migration_replacements')).toEqual([
    { version: 2, old_checksum: broken.sum, new_checksum: fixed.sum, at: true },
  ]);
  // It keeps the steps it deleted, with their progress: the broken gate's failed run (review N2).
  expect(await replacedSteps(db)).toEqual([
    { step: 2, kind: 'check', statement: 'select 1 where false', attempts: 1, cleanups: 0, last_error: '55000: migration 2 step 2: e17: the gate is not met' },
    { step: 3, kind: 'tx', statement: 'select ripresa.migration_finish()', attempts: 0, cleanups: 0, last_error: null },
  ]);
  expect(await db.query("select array(select jsonb_object_keys(replaced_steps -> 0) order by 1) as keys from ripresa.migration_replacements")).toEqual([
    { keys: ['attempts', 'cleanup', 'cleanup_effect', 'cleanup_if', 'cleanups', 'estimate', 'kind', 'last_error', 'lock_budget_ms', 'locks', 'message', 'statement', 'step', 'timeout_ms', 'verify'] },
  ]);
  // The broken release now meets the corrected checksum, and is told it was replaced, by which
  // checksum, and whose client to run (review N2); the corrected one has nothing to do.
  const old = await sqlError(migrate({ url: db.directUrl, bundle: broken.bundle }));
  expect([old?.code, old?.message]).toEqual([
    '22023',
    `migrate_load failed: 22023: migration 2 (gated column): this bundle's release of it (checksum ${broken.sum}) was replaced here by checksum ${fixed.sum}, ` +
      `a later release's migration, and is recorded here with checksum ${fixed.sum}: migrate with the client of that later release, or a newer one`,
  ]);
  expect((await migrate({ url: db.directUrl, bundle: fixed.bundle })).loaded.map((m) => m.status)).toEqual(['installed', 'applied']);
});

test('a replacement is refused when it changes a step done or started here, doesn\'t list the recorded checksum, or meets an applied migration (review R5)', async ({ db }) => {
  const build: Step = {
    kind: 'nontx',
    statement: 'create index concurrently e17_tasks_probe on ripresa.tasks (queue, id)',
    verify: { index_valid: 'ripresa.e17_tasks_probe' },
    cleanup: 'drop index concurrently if exists ripresa.e17_tasks_probe',
    cleanup_effect: 'undoes',
    locks: 'ShareUpdateExclusiveLock',
    lock_budget_ms: 0,
    timeout_ms: 60_000,
  };
  const broken = await bundleOf(db, { name: 'gated column', steps: [COLUMN, build, gate('select 1 where false'), FINISH] });
  // Step 1 done, step 2 started (its statement handed out, then the client gone), step 3 not begun.
  const s = await db.session();
  await s.query('select ripresa.migrate_lock()');
  await s.query('select * from ripresa.migrate_load($1::jsonb)', [broken.bundle]);
  await s.query('begin');
  await s.query('select ripresa.migrate_begin(2, 1)');
  await s.query(COLUMN.statement as string);
  await s.query('select ripresa.migrate_done(2, 1)');
  await s.query('commit');
  expect((await s.query('select step, phase from ripresa.migrate_next()')).rows).toEqual([{ step: 2, phase: 'run' }]);
  await s.query('select ripresa.migrate_started(2, 2)');
  await s.query('select ripresa.migrate_unlock()');
  /** The dry run's refusal of migration 2 as given: its SQLSTATE and message, and its checksum. */
  const refusal = async (migration: Record<string, unknown>): Promise<[string | undefined, string | undefined, string]> => {
    const { bundle, sum } = await bundleOf(db, migration);
    const error = await sqlError(migrate({ url: db.directUrl, bundle, dryRun: true }));
    return [error?.code, error?.message, sum];
  };
  const kept = 'a replacement keeps every step done or started as it is';
  // A done step changed (its budget), and a started one (its statement).
  const done = await refusal({ name: 'gated column', replaces: [broken.sum], steps: [{ ...COLUMN, lock_budget_ms: 200 }, build, gate('select 1'), FINISH] });
  expect(done).toEqual(['55000', `migrate_load failed: 55000: migration 2 (gated column): this bundle's replacement (checksum ${done[2]}) changes step 1, which is done here: ${kept}`, done[2]]);
  const started = await refusal({
    name: 'gated column',
    replaces: [broken.sum],
    steps: [COLUMN, { ...build, statement: 'create index concurrently e17_tasks_probe on ripresa.tasks (id)' }, gate('select 1'), FINISH],
  });
  expect(started).toEqual(['55000', `migrate_load failed: 55000: migration 2 (gated column): this bundle's replacement (checksum ${started[2]}) changes step 2, which is started here: ${kept}`, started[2]]);
  // A checksum it doesn't replace.
  const other = await refusal({ name: 'gated column', replaces: ['0'.repeat(64)], steps: [COLUMN, build, gate('select 1'), FINISH] });
  expect(other).toEqual([
    '22023',
    `migrate_load failed: 22023: migration 2 (gated column) is recorded here with checksum ${broken.sum}; this bundle's is ${other[2]}, whose replaces doesn't list it: ` +
      'this database was installed or migrated from a different bundle',
    other[2],
  ]);
  expect(await db.query('select checksum from ripresa.migrations where version = 2')).toEqual([{ checksum: broken.sum }]);

  // One that keeps steps 1 and 2 goes through: the started step's cleanup runs first, as before.
  const fixed = await bundleOf(db, { name: 'gated column', replaces: [broken.sum], steps: [COLUMN, build, gate('select 1'), FINISH] });
  const run = await migrate({ url: db.directUrl, bundle: fixed.bundle });
  expect(run.events.map((e) => `${e.step} ${e.phase} ${e.status}`)).toEqual(['2 cleanup undone', '2 run done', '3 run done', '4 run applied']);
  // Applied, it is never replaced again: a release fixes it forward.
  const applied = await refusal({ name: 'gated column', replaces: [broken.sum, fixed.sum], steps: [COLUMN, build, gate('select 2'), FINISH] });
  expect(applied).toEqual([
    '55000',
    `migrate_load failed: 55000: migration 2 (gated column) is applied here with checksum ${fixed.sum}, which this bundle's (${applied[2]}) replaces: an applied migration is never ` +
      'replaced; a release fixes it forward with a new migration',
    applied[2],
  ]);
  expect(await db.query('select old_checksum, new_checksum from ripresa.migration_replacements')).toEqual([{ old_checksum: broken.sum, new_checksum: fixed.sum }]);
});

test('a batch step with committed runs counts as not started: a replacement may change it, the history row keeps its runs, and the replacement\'s batch runs over the rows they changed (review N2)', async ({ db }) => {
  const create: Step = {
    kind: 'tx',
    statement: 'create table ripresa.e17_items (k int primary key, v int); insert into ripresa.e17_items select g, null from generate_series(1, 10) as g',
    locks: 'AccessShareLock',
    lock_budget_ms: 0,
    timeout_ms: 5_000,
  };
  const batch = (v: number): Step => ({
    kind: 'batch',
    statement: `update ripresa.e17_items set v = ${v} where k in (select k from ripresa.e17_items where v is null order by k limit 3)`,
    locks: 'RowExclusiveLock',
    lock_budget_ms: 0,
    timeout_ms: 5_000,
  });
  const broken = await bundleOf(db, { name: 'backfill', steps: [create, batch(1), FINISH] });
  // Step 1 done, and one run of the batch committed with its report (again): then the client is gone.
  const s = await db.session();
  await s.query('select ripresa.migrate_lock()');
  await s.query('select * from ripresa.migrate_load($1::jsonb)', [broken.bundle]);
  await s.query('begin');
  await s.query('select ripresa.migrate_begin(2, 1)');
  await s.query(create.statement as string);
  expect((await s.query('select ripresa.migrate_done(2, 1) as status')).rows).toEqual([{ status: 'done' }]);
  await s.query('commit');
  await s.query('begin');
  await s.query('select ripresa.migrate_begin(2, 2)');
  const { rowCount } = await s.query(batch(1).statement as string);
  expect((await s.query('select ripresa.migrate_done(2, 2, $1) as status', [rowCount])).rows).toEqual([{ status: 'again' }]);
  await s.query('commit');
  await s.query('select ripresa.migrate_unlock()');
  expect((await steps(db, 2)).map((x) => [x.step, x.started, x.done, x.attempts])).toEqual([[1, false, true, 1], [2, false, false, 1], [3, false, false, 0]]);

  // The release changes the batch: accepted, and its batch runs over what the first one changed.
  const fixed = await bundleOf(db, { name: 'backfill', replaces: [broken.sum], steps: [create, batch(2), FINISH] });
  const run = await migrate({ url: db.directUrl, bundle: fixed.bundle });
  expect([run.loaded.map((m) => `${m.version} ${m.status}`), run.events.map((e) => `${e.step} ${e.status}`)]).toEqual([['1 installed', '2 replaced'], ['2 done', '3 applied']]);
  expect(await db.query('select v, count(*)::int as n from ripresa.e17_items group by v order by v')).toEqual([{ v: 1, n: 3 }, { v: 2, n: 7 }]);
  expect(await replacedSteps(db)).toEqual([
    { step: 2, kind: 'batch', statement: batch(1).statement, attempts: 1, cleanups: 0, last_error: null },
    { step: 3, kind: 'tx', statement: 'select ripresa.migration_finish()', attempts: 0, cleanups: 0, last_error: null },
  ]);
});
