// The db fixture under faults: aborted statements whose cancel can't get through, connections a
// test leaves checked out when its database is dropped, and a run that loses its leases.

import { join } from 'node:path';

import pg from 'pg';

import { ADMIN_URL } from '../../fixtures/db.ts';
import { expect, test, type TestDb } from '../../fixtures/index.ts';
import { SCRIPTS_DIR } from '../../support/paths.ts';
import { rejection, waitUntil, within } from '../../support/wait.ts';

async function asAdmin(sql: string): Promise<void> {
  const admin = new pg.Client({ connectionString: ADMIN_URL });
  await admin.connect();
  try {
    await admin.query(sql);
  } finally {
    await admin.end();
  }
}

/** Waits until `count` statements on `table` wait for a lock, watching from `observer`. */
async function waitForBlockedReads(observer: pg.Client, table: string, count: number): Promise<void> {
  await waitUntil(
    async () => {
      const { rows } = await observer.query<{ n: number }>(
        "select count(*)::int as n from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock' and query like $1",
        [`select count(*) from ${table}%`],
      );
      return rows[0]?.n === count ? true : undefined;
    },
    `${count} reads of ${table} should wait for its lock`,
  );
}

/** Eight reads of a table another session holds locked: every connection of the pool, stuck. */
async function exhaustPool(db: TestDb, signals: readonly (AbortSignal | undefined)[] = []) {
  const reads = Array.from({ length: 8 }, (_, i) => db.query('select count(*) from public.locked', [], { signal: signals[i] }));
  return Promise.allSettled(reads);
}

test('an aborted statement whose cancel cannot connect still gives its pool connection up', async ({ db, sessions }) => {
  await db.query('create table public.locked (id int)');
  const holder = await sessions.holding('holder', 'lock table public.locked in access exclusive mode');
  const observer = await db.session();
  const controllers = Array.from({ length: 8 }, () => new AbortController());
  const reads = exhaustPool(
    db,
    controllers.map((controller) => controller.signal),
  );
  await waitForBlockedReads(observer, 'public.locked', 8);
  // From now on no new connection to this database: every cancel's connection is refused.
  await asAdmin(`alter database "${db.name}" allow_connections false`);
  try {
    const started = Date.now();
    for (const controller of controllers) controller.abort(new Error('abandoned'));
    const outcomes = await within(reads, 10_000, 'the eight aborted reads');
    expect(outcomes.map((outcome) => (outcome.status === 'rejected' ? (outcome.reason as Error).message : 'fulfilled'))).toEqual(Array(8).fill('abandoned'));
    expect(Date.now() - started).toBeLessThan(5_000);
    expect(db.pool.totalCount).toBe(0);
  } finally {
    await asAdmin(`alter database "${db.name}" allow_connections true`);
  }
  expect(await within(db.one('select 1 as ok'), 5_000, 'a query after the aborted ones')).toEqual({ ok: 1 });
  await holder.rollback();
});

test('a statement aborted while it waits for a pool connection rejects at once and takes none', async ({ db, sessions }) => {
  await db.query('create table public.locked (id int)');
  const holder = await sessions.holding('holder', 'lock table public.locked in access exclusive mode');
  const observer = await db.session();
  const reads = exhaustPool(db);
  await waitForBlockedReads(observer, 'public.locked', 8);
  const controller = new AbortController();
  const ninth = db.query('select 1', [], { signal: controller.signal });
  await waitUntil(() => (db.pool.waitingCount === 1 ? true : undefined), 'the ninth query should wait for a connection');
  const started = Date.now();
  controller.abort(new Error('given up'));
  const error = await rejection(within(ninth, 5_000, 'the aborted ninth query'));
  expect(error.message).toBe('given up');
  expect(Date.now() - started).toBeLessThan(1_000);

  await holder.rollback();
  expect((await reads).map((outcome) => outcome.status)).toEqual(Array(8).fill('fulfilled'));
  // The connection the ninth query would have had went back to the pool.
  await waitUntil(
    () => (db.pool.waitingCount === 0 && db.pool.idleCount === db.pool.totalCount ? true : undefined),
    () => `every pool connection should be idle: ${db.pool.totalCount} in all, ${db.pool.idleCount} idle, ${db.pool.waitingCount} waiting`,
  );
  expect(await db.one('select 1 as ok')).toEqual({ ok: 1 });
});

test('dropping a database with pool connections still checked out neither crashes nor hangs', async ({ procs }) => {
  // A connection error nobody listens for ends the process: in a child, it can't end the runner.
  const child = await procs.node('leaky-drop', join(SCRIPTS_DIR, 'leaky-drop.ts'), [], { ready: 'ready' });
  const name = /^ready (\S+)$/m.exec(child.output('out'))?.[1] as string;
  const exit = await child.waitForExit({ timeoutMs: 20_000 }).catch((error: Error) => error.message);
  expect(exit, child.tail()).toEqual({ code: 0, signal: null });
  expect(child.output('out')).toMatch(/^dropped in \d+ ms\ndone$/m);
  expect(Number(/^dropped in (\d+) ms$/m.exec(child.output('out'))?.[1])).toBeLessThan(5_000);
  const admin = new pg.Client({ connectionString: ADMIN_URL });
  await admin.connect();
  try {
    expect((await admin.query('select 1 from pg_database where datname = $1', [name])).rowCount).toBe(0);
  } finally {
    await admin.end();
  }
});
