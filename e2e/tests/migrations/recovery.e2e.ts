// Interrupted nontx steps (E17, review F3): a started step stays started until its cleanup is
// reported done, the postcondition is checked again after a cleanup, a cleanup either undoes the
// step (the statement runs again) or completes it (the step is done), and cleanup_if skips a
// cleanup the interruption left nothing for. Contract: "Upgrades and history (E17)", "The loop".
// The first two tests are the review's reproductions; both fail on the prototype's machinery
// (research/e17/migrate/machinery.sql), which cleared started_at when it handed the cleanup out
// and handed the statement out next without checking the postcondition again.

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { MigrationError, migrate } from '../../support/migrate.ts';
import { uniqueApplicationName } from '../../support/sessions.ts';
import { sqlError } from '../security/helpers.ts';
import { FINISH, MIGRATE_SCRIPT, bundleFile, bundleWith, gone, indexState, steps, waitingOn } from './helpers.ts';
import type { Step } from './helpers.ts';

const PARTITIONS = `create table ripresa.e17_fin (k int not null) partition by range (k);
  create table ripresa.e17_fin_b1 partition of ripresa.e17_fin for values from (0) to (10);
  create table ripresa.e17_fin_b2 partition of ripresa.e17_fin for values from (10) to (20)`;

const DETACH: Step = {
  kind: 'nontx',
  statement: 'alter table ripresa.e17_fin detach partition ripresa.e17_fin_b1 concurrently',
  verify: { detached: ['ripresa.e17_fin', 'ripresa.e17_fin_b1'] },
  cleanup: 'alter table ripresa.e17_fin detach partition ripresa.e17_fin_b1 finalize',
  cleanup_effect: 'completes',
  cleanup_if: { detach_pending: ['ripresa.e17_fin', 'ripresa.e17_fin_b1'] },
  locks: 'ShareUpdateExclusiveLock',
  lock_budget_ms: 0,
  timeout_ms: 1_500,
};

const BUILD: Step = {
  kind: 'nontx',
  statement: 'create index concurrently e17_tasks_probe on ripresa.tasks (queue, id)',
  verify: { index_valid: 'ripresa.e17_tasks_probe' },
  cleanup: 'drop index concurrently if exists ripresa.e17_tasks_probe',
  cleanup_effect: 'undoes',
  locks: 'ShareUpdateExclusiveLock',
  lock_budget_ms: 0,
  timeout_ms: 600_000,
};

async function partition(db: TestDb): Promise<'attached' | 'pending' | 'detached'> {
  const rows = await db.query<{ pending: boolean }>(
    "select inhdetachpending as pending from pg_inherits where inhrelid = 'ripresa.e17_fin_b1'::regclass",
  );
  return rows[0] === undefined ? 'detached' : rows[0].pending ? 'pending' : 'attached';
}

const outcome = (events: readonly { step: number; phase: string; status: string }[]): string[] =>
  events.map((e) => `${e.step} ${e.phase} ${e.status}`);

test('a DETACH CONCURRENTLY interrupted in its second transaction is finished by its cleanup, which completes it, and is never run again (review F3)', async ({ db }) => {
  await db.query(PARTITIONS);
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'detach b1', steps: [DETACH, FINISH] }]));
  // A reader of the partitioned table: the detach's first transaction commits, its second waits
  // for the reader, and the step's statement timeout interrupts it.
  const reader = await db.session();
  await reader.query('begin');
  await reader.query('select count(*) from ripresa.e17_fin');
  const first = await migrate({ url: db.directUrl, bundle }).then(
    () => null,
    (error: unknown) => error,
  );
  expect(first instanceof MigrationError).toBe(true);
  expect((first as MigrationError).code).toBe('57014');
  expect(await partition(db)).toBe('pending');
  expect(await steps(db, 2)).toEqual([
    { step: 1, started: true, done: false, attempts: 1, cleanups: 0 },
    { step: 2, started: false, done: false, attempts: 0, cleanups: 0 },
  ]);
  await reader.query('commit');

  // The next run: FINALIZE, then the postcondition holds and the step is done. The prototype ran
  // DETACH ... CONCURRENTLY again here, on a table that was no longer a partition, and failed on
  // every later run.
  const second = await migrate({ url: db.directUrl, bundle });
  expect(outcome(second.events)).toEqual(['1 cleanup done', '2 run applied']);
  expect(second.schemaVersion).toBe(2);
  expect(await partition(db)).toBe('detached');
  expect(await steps(db, 2)).toEqual([
    { step: 1, started: true, done: true, attempts: 1, cleanups: 1 },
    { step: 2, started: false, done: true, attempts: 1, cleanups: 0 },
  ]);
});

test('a client killed while its cleanup\'s DROP INDEX CONCURRENTLY waits leaves the step started, and the next run cleans up again before it builds (review F3)', async ({ db, procs }) => {
  await db.query("select ripresa_v1.put_queue('e17')");
  await db.query("select ripresa_v1.enqueue('e17', 'job', '{}') from generate_series(1, 200)");
  const bundle = await bundleWith(db, [{ name: 'probe index', steps: [BUILD, FINISH] }]);
  const file = bundleFile(bundle);
  try {
    // 1. The build waits for an old snapshot and its backend is terminated: an invalid index,
    // and the step started.
    const old = await db.session();
    await old.query('begin isolation level repeatable read');
    await old.query('select 1');
    const application = uniqueApplicationName('e17-build');
    const run = migrate({ url: db.directUrl, bundle: JSON.stringify(bundle), applicationName: application }).then(
      () => null,
      (error: unknown) => error,
    );
    const build = await waitingOn(db, application, 'create index concurrently');
    await db.query('select pg_terminate_backend($1)', [build]);
    expect((await run) instanceof Error).toBe(true);
    await old.query('rollback');
    expect(await indexState(db, 'ripresa.e17_tasks_probe')).toBe('invalid');

    // 2. The next run hands the cleanup out; a reader holds the table, so DROP INDEX CONCURRENTLY
    // waits, and the client is killed. The server ends the statement within
    // client_connection_check_interval.
    const holder = await db.session();
    await holder.query('begin');
    await holder.query('select count(*) from ripresa.tasks');
    const client = await procs.node('migrate', MIGRATE_SCRIPT, [file.path], { env: { DATABASE_URL: db.directUrl } });
    const drop = await waitingOn(db, 'ripresa-migrate', 'drop index concurrently');
    client.signal('SIGKILL');
    await client.waitForExit();
    await gone(db, drop);
    await holder.query('rollback');
    expect(await indexState(db, 'ripresa.e17_tasks_probe')).toBe('invalid');
    // Still started: the prototype cleared started_at when it handed the cleanup out, so its next
    // run built the index again without a cleanup and failed with "relation already exists".
    expect(await steps(db, 2)).toEqual([
      { step: 1, started: true, done: false, attempts: 1, cleanups: 0 },
      { step: 2, started: false, done: false, attempts: 0, cleanups: 0 },
    ]);

    // 3. One run: the cleanup again, reported, then the build, then the end of the migration.
    const third = await migrate({ url: db.directUrl, bundle: JSON.stringify(bundle) });
    expect(outcome(third.events)).toEqual(['1 cleanup undone', '1 run done', '2 run applied']);
    expect(await indexState(db, 'ripresa.e17_tasks_probe')).toBe('valid');
    expect(await steps(db, 2)).toEqual([
      { step: 1, started: true, done: true, attempts: 2, cleanups: 1 },
      { step: 2, started: false, done: true, attempts: 1, cleanups: 0 },
    ]);
  } finally {
    file.cleanup();
  }
});

test('the dry run reads only the first step not done from the catalogs, and detached needs the partition: a detach after the step that creates its tables shows run (review N1)', async ({ db }) => {
  const create: Step = { kind: 'tx', statement: PARTITIONS, locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000 };
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'partitions, then detach b1', steps: [create, DETACH, FINISH] }]));
  // Neither table exists yet: nothing is detached.
  expect((await db.one<{ v: boolean }>('select ripresa.migration_condition_holds($1::jsonb) as v', [JSON.stringify(DETACH.verify)])).v).toBe(false);
  const dry = await migrate({ url: db.directUrl, bundle, dryRun: true });
  expect(dry.plan.map((s) => `${s.step} ${s.next}`)).toEqual(['1 run', '2 run', '3 run']);
  const run = await migrate({ url: db.directUrl, bundle });
  expect(outcome(run.events)).toEqual(['1 run done', '2 run done', '3 run applied']);
  expect(await partition(db)).toBe('detached');
});

test('an undoing cleanup that leaves its cleanup_if true is refused, so the statement never runs again over what the interrupted run left (review N3)', async ({ db }) => {
  await db.query('create table ripresa.e17_dups (k int); insert into ripresa.e17_dups values (1), (1)');
  const unique: Step = {
    kind: 'nontx',
    statement: 'create unique index concurrently e17_dups_k on ripresa.e17_dups (k)',
    verify: { index_valid: 'ripresa.e17_dups_k' },
    // A typo: the cleanup drops nothing.
    cleanup: 'drop index concurrently if exists ripresa.e17_dups_kk',
    cleanup_effect: 'undoes',
    cleanup_if: { relation: 'ripresa.e17_dups_k' },
    locks: 'ShareUpdateExclusiveLock',
    lock_budget_ms: 0,
    timeout_ms: 60_000,
  };
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'unique k', steps: [unique, FINISH] }]));
  // The build meets duplicates and fails, leaving an invalid index; the step stays started.
  expect((await sqlError(migrate({ url: db.directUrl, bundle })))?.code).toBe('23505');
  expect(await indexState(db, 'ripresa.e17_dups_k')).toBe('invalid');
  // The cleanup runs to its end and leaves the invalid index: refused, and the step still started,
  // where the first build ran CREATE INDEX again over it ("already exists").
  const second = await sqlError(migrate({ url: db.directUrl, bundle }));
  expect([second?.code, second?.message]).toEqual([
    '55000',
    'migration 2 step 1 (nontx, cleanup) failed: 55000: migration 2 step 1: its cleanup undoes it, but its cleanup_if ' +
      '{"relation": "ripresa.e17_dups_k"} still holds after it: the cleanup didn\'t remove what the interrupted run left',
  ]);
  expect(await steps(db, 2)).toEqual([
    { step: 1, started: true, done: false, attempts: 1, cleanups: 0 },
    { step: 2, started: false, done: false, attempts: 0, cleanups: 0 },
  ]);
});

test('a DETACH CONCURRENTLY interrupted before its first transaction committed runs again without its cleanup (cleanup_if)', async ({ db }) => {
  await db.query(PARTITIONS);
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'detach b1', steps: [DETACH, FINISH] }]));
  // A session holds the parent in SHARE UPDATE EXCLUSIVE mode: the detach waits for its first
  // lock until its statement timeout, and nothing of it commits.
  const blocker = await db.session();
  await blocker.query('begin');
  await blocker.query('lock table ripresa.e17_fin in share update exclusive mode');
  const first = await migrate({ url: db.directUrl, bundle }).then(
    () => null,
    (error: unknown) => error,
  );
  expect((first as MigrationError).code).toBe('57014');
  expect(await partition(db)).toBe('attached');
  await blocker.query('commit');

  // FINALIZE would fail here ("there's no pending concurrent detach"): cleanup_if doesn't hold, so
  // the step runs again.
  const second = await migrate({ url: db.directUrl, bundle });
  expect(outcome(second.events)).toEqual(['1 run done', '2 run applied']);
  expect(await partition(db)).toBe('detached');
  expect(await steps(db, 2)).toEqual([
    { step: 1, started: true, done: true, attempts: 2, cleanups: 0 },
    { step: 2, started: false, done: true, attempts: 1, cleanups: 0 },
  ]);
});
