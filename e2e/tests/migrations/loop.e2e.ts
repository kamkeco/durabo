// Kill and resume at every kind of step (E17, P4): the client is killed, as a crash would, before
// and after every call it makes and while a statement waits, at a tx, a batch, a check and a nontx
// step and at a nontx step's cleanup; each next run resumes where the last stopped, and the
// migration ends with every step's effect in place exactly once. A kill destroys the client's
// socket: the server rolls back its open transaction, ends its statement within
// client_connection_check_interval, and frees the migration lock with the session. Contract:
// "Upgrades and history (E17)", "The loop". Model: specs/MigrationLoop.tla.

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { backendPidOf, destroySocket } from '../../support/backends.ts';
import { migrate } from '../../support/migrate.ts';
import type { HookPoint, MigrateResult, NextRow } from '../../support/migrate.ts';
import { uniqueApplicationName } from '../../support/sessions.ts';
import { sqlError } from '../security/helpers.ts';
import { DEMO, bundleWith, gone, indexState, steps, waitingOn } from './helpers.ts';

class Killed extends Error {}

/** One run, killed the first time `when` holds: returns once its backend is gone. */
async function killedRun(db: TestDb, bundle: string, when: (point: HookPoint, row: NextRow | undefined, seen: number) => boolean): Promise<void> {
  let pid: number | undefined;
  const seen = new Map<string, number>();
  const error = await sqlError(
    migrate({
      url: db.directUrl,
      bundle,
      hook: (point, client, row) => {
        const key = `${point} ${row?.step} ${row?.phase}`;
        seen.set(key, (seen.get(key) ?? 0) + 1);
        if (pid !== undefined || !when(point, row, seen.get(key)!)) return;
        pid = backendPidOf(client);
        destroySocket(client);
        throw new Killed(`killed at ${key}`);
      },
    }),
  );
  expect({ killed: pid !== undefined, error: error === null ? null : 'failed' }).toEqual({ killed: true, error: 'failed' });
  await gone(db, pid!);
}

const at = (point: HookPoint, step: number, phase: 'run' | 'cleanup' = 'run', nth = 1) =>
  (p: HookPoint, row: NextRow | undefined, seen: number): boolean => p === point && row?.step === step && row.phase === phase && seen === nth;

const outcome = (run: MigrateResult): string[] => run.events.map((e) => `${e.step} ${e.phase} ${e.status}`);

async function column(db: TestDb): Promise<boolean> {
  return (await db.query("select 1 from pg_attribute where attrelid = 'ripresa.tasks'::regclass and attname = 'e17_bucket' and not attisdropped")).length === 1;
}

/** Every effect of the demo migration in place, once. */
async function expectMigrated(db: TestDb): Promise<void> {
  expect(await column(db)).toBe(true);
  expect(await indexState(db, 'ripresa.e17_tasks_bucket')).toBe('valid');
  expect(await db.query('select count(*)::int as n from ripresa.tasks where e17_bucket is null')).toEqual([{ n: 0 }]);
  expect(await db.query("select count(*)::int as n from ripresa.role_functions where signature = 'e17_ping()'")).toEqual([{ n: 2 }]);
  expect(await db.query('select min, max from ripresa_v1.protocol_range()')).toEqual([{ min: 1, max: 2 }]);
  expect(await db.query('select ripresa.schema_version() as v')).toEqual([{ v: 2 }]);
  expect((await steps(db, 2)).every((s) => s.done)).toBe(true);
}

async function demo(db: TestDb, tasks = 1_200): Promise<string> {
  await db.query("select ripresa_v1.put_queue('e17')");
  for (let left = tasks; left > 0; left -= 1_000) {
    await db.query(
      "select count(*) from ripresa_v1.enqueue_many((select jsonb_agg(jsonb_build_object('queue', 'e17', 'task', 'job', 'payload', '{}'::jsonb)) from generate_series(1, $1)))",
      [Math.min(left, 1_000)],
    );
  }
  return JSON.stringify(await bundleWith(db, [{ name: 'e17 demo: an expand step of each kind', steps: DEMO }]));
}

test('a tx step killed inside its transaction, before or after its statement, rolls back with its record and runs again', async ({ db }) => {
  const bundle = await demo(db);
  for (const point of ['statement', 'report'] as const) {
    await killedRun(db, bundle, at(point, 1));
    expect(await column(db)).toBe(false);
    expect((await steps(db, 2))[0]).toEqual({ step: 1, started: false, done: false, attempts: 0, cleanups: 0 });
  }
  // Killed between steps (before migrate_next), after the step committed: nothing to redo.
  await killedRun(db, bundle, (point, _row, seen) => point === 'next' && seen === 2);
  expect(await column(db)).toBe(true);
  const run = await migrate({ url: db.directUrl, bundle });
  expect(outcome(run)[0]).toBe('2 run done');
  await expectMigrated(db);
});

test('a batch step killed in its second run keeps its first run\'s rows and goes on from them', async ({ db }) => {
  const bundle = await demo(db);
  await killedRun(db, bundle, at('report', 3, 'run', 2));
  expect(await db.query('select count(*)::int as n from ripresa.tasks where e17_bucket = 0')).toEqual([{ n: 500 }]);
  expect((await steps(db, 2))[2]).toEqual({ step: 3, started: false, done: false, attempts: 1, cleanups: 0 });
  const run = await migrate({ url: db.directUrl, bundle });
  // 500 and 200 more rows, then a run that changes none.
  expect(outcome(run).slice(0, 2)).toEqual(['3 run done', '4 run done']);
  expect((await steps(db, 2))[2]).toEqual({ step: 3, started: false, done: true, attempts: 4, cleanups: 0 });
  await expectMigrated(db);
});

test('a check step killed before or after its query runs again; one whose query finds nothing stops the run with its message', async ({ db }) => {
  const bundle = await demo(db);
  await killedRun(db, bundle, at('statement', 4));
  await killedRun(db, bundle, at('report', 4));
  expect((await steps(db, 2))[3]).toEqual({ step: 4, started: false, done: false, attempts: 0, cleanups: 0 });
  // A task enqueued since the backfill has no bucket: the check stops every run, and records why.
  await db.query("select ripresa_v1.enqueue('e17', 'job', '{}')");
  const stopped = await sqlError(migrate({ url: db.directUrl, bundle }));
  expect([stopped?.code, stopped?.message]).toEqual(['55000', 'migration 2 step 4 (check, run) failed: 55000: migration 2 step 4: the backfill left tasks without a bucket']);
  expect(await db.query('select attempts, last_error from ripresa.migration_steps where version = 2 and step = 4')).toEqual([
    { attempts: 1, last_error: '55000: migration 2 step 4: the backfill left tasks without a bucket' },
  ]);
  await db.query('update ripresa.tasks set e17_bucket = 0 where e17_bucket is null');
  expect(outcome(await migrate({ url: db.directUrl, bundle }))[0]).toBe('4 run done');
  await expectMigrated(db);
});

test('a tx step\'s report outside the step\'s transaction is refused, so a step never commits apart from its statement', async ({ db }) => {
  const bundle = await demo(db, 10);
  const s = await db.session();
  await s.query('select ripresa.migrate_lock()');
  await s.query('select ripresa.migrate_adopt($1::jsonb)', [bundle]);
  await s.query('select * from ripresa.migrate_load($1::jsonb)', [bundle]);
  expect((await s.query('select version, step, kind, phase from ripresa.migrate_next()')).rows).toEqual([{ version: 2, step: 1, kind: 'tx', phase: 'run' }]);
  // The statement in autocommit, then the report in a transaction of its own.
  await s.query('alter table ripresa.tasks add column e17_bucket int');
  const error = await sqlError(s.query('select ripresa.migrate_done(2, 1, 0)'));
  expect([error?.code, error?.message]).toEqual(['55000', 'migrations: migration 2 step 1: a tx step reports with migrate_done in its own transaction, after its statement']);
  await s.query('alter table ripresa.tasks drop column e17_bucket');
  // The loop's way: one transaction.
  await s.query('begin');
  await s.query('alter table ripresa.tasks add column e17_bucket int');
  expect((await s.query('select ripresa.migrate_done(2, 1, 0) as status')).rows).toEqual([{ status: 'done' }]);
  await s.query('commit');
});

/** A run whose index build waits for an old snapshot and whose client is killed then: the server ends the build. */
async function killedBuild(db: TestDb, bundle: string): Promise<void> {
  const old = await db.session();
  await old.query('begin isolation level repeatable read');
  await old.query('select 1');
  const application = uniqueApplicationName('e17-loop');
  let client: pg.Client | undefined;
  const run = sqlError(migrate({ url: db.directUrl, bundle, applicationName: application, hook: (_point, c) => void (client = c) }));
  const build = await waitingOn(db, application, 'create index concurrently');
  destroySocket(client!);
  expect(await run).not.toBeNull();
  await gone(db, build);
  await old.query('rollback');
}

test('a nontx step killed before it is started, after, while its statement waits, and before it reports, is resumed by its cleanup or its postcondition', async ({ db }) => {
  const bundle = await demo(db);
  const state = async (): Promise<unknown[]> => {
    const step = (await steps(db, 2))[1]!;
    return [await indexState(db, 'ripresa.e17_tasks_bucket'), step.started, step.done, step.attempts, step.cleanups];
  };
  // Before migrate_started: nothing recorded, nothing built.
  await killedRun(db, bundle, at('started', 2));
  expect(await state()).toEqual(['none', false, false, 0, 0]);
  // Started, before the statement.
  await killedRun(db, bundle, at('statement', 2));
  expect(await state()).toEqual(['none', true, false, 1, 0]);
  // The next run cleans up (nothing to drop) and builds; the build waits and the client is killed.
  await killedBuild(db, bundle);
  expect(await state()).toEqual(['invalid', true, false, 2, 1]);
  // Built, killed before migrate_done: the next run finds the postcondition and records the step
  // done without running anything.
  await killedRun(db, bundle, at('report', 2));
  expect(await state()).toEqual(['valid', true, false, 3, 2]);
  const run = await migrate({ url: db.directUrl, bundle });
  expect(outcome(run)[0]).toBe('3 run done');
  expect(await state()).toEqual(['valid', true, true, 3, 2]);
  await expectMigrated(db);
});

test('a nontx step\'s cleanup killed before it runs, or after it ran and before it reports, runs again on the next run, and the step builds once', async ({ db }) => {
  const bundle = await demo(db);
  await killedBuild(db, bundle);
  const state = async (): Promise<unknown[]> => {
    const step = (await steps(db, 2))[1]!;
    return [await indexState(db, 'ripresa.e17_tasks_bucket'), step.started, step.attempts, step.cleanups];
  };
  expect(await state()).toEqual(['invalid', true, 1, 0]);
  await killedRun(db, bundle, at('statement', 2, 'cleanup'));
  expect(await state()).toEqual(['invalid', true, 1, 0]);
  // The cleanup ran to its end (the index is gone) but wasn't reported: the step is still started.
  await killedRun(db, bundle, at('report', 2, 'cleanup'));
  expect(await state()).toEqual(['none', true, 1, 0]);
  const run = await migrate({ url: db.directUrl, bundle });
  expect(outcome(run).slice(0, 3)).toEqual(['2 cleanup undone', '2 run done', '3 run done']);
  expect(await state()).toEqual(['valid', true, 2, 1]);
  await expectMigrated(db);
});
