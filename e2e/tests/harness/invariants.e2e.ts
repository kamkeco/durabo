// The invariants fixture: SQL invariants evaluated on one snapshot, after or during a scenario.

import { join } from 'node:path';

import pg from 'pg';

import { INVARIANTS as SPEC_CATALOG } from '../../../docs/spec/invariant-catalog.ts';
import { ADMIN_URL } from '../../fixtures/db.ts';
import { expect, test, type Invariant, type TestDb } from '../../fixtures/index.ts';
import { INVARIANTS } from '../../support/invariant-catalog.ts';
import { InvariantChecks } from '../../support/invariants.ts';
import { SCRIPTS_DIR } from '../../support/paths.ts';
import { rejection, sleep, waitUntil, within } from '../../support/wait.ts';

const NOT_OVERDRAWN: Invariant = {
  id: 'BANK-1',
  title: 'no account is overdrawn',
  violations: 'select id, balance from public.accounts where balance < 0',
};

const CONSERVED: Invariant = {
  id: 'BANK-2',
  title: 'transfers conserve money',
  violations: 'select sum(balance) as total from public.accounts having sum(balance) <> 300;',
};

async function openBank(db: TestDb): Promise<void> {
  await db.query('create table public.accounts (id int primary key, balance int not null)');
  await db.query('insert into public.accounts values (1, 100), (2, 100), (3, 100)');
}

/** Locks the accounts away from every reader in a db.session(), as a failed fault scenario can leave it. */
async function lockAccounts(db: TestDb): Promise<{ release(): Promise<unknown> }> {
  const holder = await db.session();
  await holder.query('begin');
  await holder.query('lock table public.accounts in access exclusive mode');
  return { release: () => holder.query('rollback') };
}

/** Waits until a watch's query waits for a lock in this database, and returns its backend pid. */
async function blockedWatch(db: TestDb): Promise<number> {
  const row = await waitUntil(
    async (signal) =>
      (
        await db.query<{ pid: number }>(
          "select pid from pg_stat_activity where datname = current_database() and application_name = 'e2e:invariants' and wait_event_type = 'Lock'",
          [],
          { signal },
        )
      )[0],
    'a watch should be blocked on the lock',
    { timeoutMs: 5_000 },
  );
  return row.pid;
}

test("the catalog is the specification's, and a test adds its own invariants", async ({ db, invariants }) => {
  // One source of truth: the harness registers the spec's catalog itself, not a copy.
  expect(INVARIANTS).toBe(SPEC_CATALOG);
  const catalog = INVARIANTS.map((inv) => inv.id);
  for (const id of ['I1', 'I2', 'I2r', 'I3', 'I4', 'I5', 'I8', 'S']) expect(catalog).toContain(id);
  await openBank(db);
  invariants.add(NOT_OVERDRAWN, CONSERVED);
  expect(invariants.all.map((inv) => inv.id)).toEqual([...catalog, 'BANK-1', 'BANK-2']);
  const duplicate = await rejection(Promise.resolve().then(() => invariants.add(NOT_OVERDRAWN)));
  expect(duplicate.message).toContain('BANK-1 is already registered');
  const clash = await rejection(Promise.resolve().then(() => invariants.add({ ...NOT_OVERDRAWN, id: 'I1' })));
  expect(clash.message).toContain('I1 is already registered');

  const report = await invariants.expectHold();
  expect(report.results.map((r) => [r.id, r.status])).toEqual([...catalog.map((id) => [id, 'holds']), ['BANK-1', 'holds'], ['BANK-2', 'holds']]);
});

test('a violation is reported with the offending rows', async ({ db, invariants }) => {
  await openBank(db);
  invariants.add(NOT_OVERDRAWN, CONSERVED);
  await db.query('update public.accounts set balance = -50 where id = 2');

  const error = await rejection(invariants.expectHold());
  expect(error.message).toContain('BANK-1 violated: no account is overdrawn');
  expect(error.message).toContain('{"id":2,"balance":-50}');
  expect(error.message).toContain('BANK-2 violated: transfers conserve money');
  expect(error.message).toContain('{"total":"150"}');

  const one = await invariants.check({ only: ['BANK-1'] });
  expect(one.results).toHaveLength(1);
  expect(one.failures[0]?.rows).toEqual([{ id: 2, balance: -50 }]);
});

test('an invariant can be several checks, written the way the spec writes them', async ({ db, invariants }) => {
  await openBank(db);
  invariants.add({
    id: 'BANK-3',
    title: 'balances stay in range',
    violations: [
      `-- An overdrawn account.
       SELECT id FROM accounts WHERE balance < 0;`,
      'SELECT id FROM accounts WHERE balance > 1000 -- more than the bank holds',
    ],
  });
  expect((await invariants.check()).ok).toBe(true);
  await db.query('update public.accounts set balance = 5000 where id = 1');
  const report = await invariants.check();
  expect(report.failures.map((r) => [r.id, r.rows])).toEqual([['BANK-3', [{ check: 2, id: 1 }]]]);
});

test('an invariant over missing tables is skipped, and a broken one fails', async ({ invariants }) => {
  invariants.add(
    {
      id: 'LATER-1',
      title: 'reads a table that does not exist yet',
      violations: 'select 1 from ripresa_spec_later.tasks',
      requires: ['ripresa_spec_later.tasks'],
    },
    { id: 'BROKEN-1', title: 'a typo', violations: 'select nope from nowhere' },
    { id: 'FINE-1', title: 'checked after the broken one', violations: 'select 1 where false' },
  );
  const report = await invariants.check();
  expect(report.results.filter((r) => r.id.includes('-')).map((r) => [r.id, r.status, r.reason])).toEqual([
    ['LATER-1', 'skipped', 'missing ripresa_spec_later.tasks'],
    ['BROKEN-1', 'error', 'relation "nowhere" does not exist'],
    ['FINE-1', 'holds', undefined],
  ]);
  expect(report.ok).toBe(false);
  const error = await rejection(invariants.expectHold());
  expect(error.message).toContain('BROKEN-1 could not be checked: a typo');
});

test('every check in a set judges the same snapshot', async ({ db, invariants }) => {
  await openBank(db);
  invariants.add(
    // The filter reads the sleep's result, so the planner can't skip the sleep.
    { id: 'SLOW-1', title: 'takes a while', violations: "select x from (select pg_sleep(0.5)::text as x) as s where x = 'never'" },
    NOT_OVERDRAWN,
  );
  const started = Date.now();
  const checking = invariants.check({ only: ['SLOW-1', 'BANK-1'] });
  await sleep(150); // SLOW-1 is running: the snapshot is already taken
  await db.query('update public.accounts set balance = -1 where id = 1');
  const report = await checking;
  expect(Date.now() - started).toBeGreaterThanOrEqual(500);
  expect(report.results.map((r) => r.status)).toEqual(['holds', 'holds']);
  expect((await invariants.check()).failures.map((r) => r.id)).toEqual(['BANK-1']);
});

test('a background watch catches a violation that lasts only a moment', async ({ db, invariants }) => {
  await openBank(db);
  invariants.add(NOT_OVERDRAWN);
  const watch = invariants.watch({ intervalMs: 10 });
  await waitUntil(() => (watch.checks >= 2 ? true : undefined), 'the watch should run');

  await db.query('update public.accounts set balance = -1 where id = 3');
  await waitUntil(() => (watch.failures.length > 0 ? true : undefined), 'the watch should see the violation');
  await db.query('update public.accounts set balance = 100 where id = 3');
  await invariants.expectHold(); // it holds again now

  const error = await rejection(watch.stop());
  expect(error.message).toContain('invariants failed during the scenario');
  expect(error.message).toContain('BANK-1 violated: no account is overdrawn');
  expect(error.message).toContain('{"id":3,"balance":-1}');
  expect(watch.stopped).toBe(true);
});

test('a watch over a scenario that keeps the invariants stops quietly', async ({ db, invariants }) => {
  await openBank(db);
  invariants.add(NOT_OVERDRAWN, CONSERVED);
  const watch = invariants.watch({ intervalMs: 5 });
  for (let i = 0; i < 20; i += 1) {
    const from = 1 + (i % 3);
    const to = 1 + ((i + 1) % 3);
    // One transaction per transfer: every snapshot sees it whole or not at all.
    await db.query(
      `begin; update public.accounts set balance = balance - 5 where id = ${from}; update public.accounts set balance = balance + 5 where id = ${to}; commit`,
    );
  }
  await waitUntil(() => (watch.checks >= 3 ? true : undefined), 'the watch should run');
  expect(await watch.stop()).toEqual([]);
});

test('a watch stuck on a lock stops at once, and so does a teardown that finds one running', async ({ db, invariants }) => {
  await openBank(db);
  invariants.add(NOT_OVERDRAWN);
  const lock = await lockAccounts(db);

  const watch = invariants.watch({ intervalMs: 10 });
  const pid = await blockedWatch(db);
  const started = Date.now();
  expect(await within(watch.stop(), 5_000, 'stopping a watch stuck on a lock')).toEqual([]);
  expect(Date.now() - started).toBeLessThan(2_500);
  expect(watch.checks).toBe(0); // the cancelled check is no verdict
  await waitUntil(
    async () => ((await db.query('select 1 from pg_stat_activity where pid = $1 and datname = current_database()', [pid])).length === 0 ? true : undefined),
    `the watch's backend ${pid} should be gone`,
    { timeoutMs: 3_000 },
  );

  // The fixture's teardown stops a watch the test left running the same way, while the lock is
  // still held: the db fixture ends the holder's session only after it.
  const left = new InvariantChecks(db);
  left.add(NOT_OVERDRAWN);
  left.watch({ intervalMs: 10 });
  await blockedWatch(db);
  await within(left.dispose(), 5_000, 'tearing down a watch stuck on a lock');
  await lock.release();
});

test('a watch check stuck past its statement deadline is reported, not waited for', async ({ db, invariants }) => {
  await openBank(db);
  invariants.add(NOT_OVERDRAWN);
  const lock = await lockAccounts(db);
  // Only BANK-1: on a loaded machine a catalog query could take 200 ms too.
  const watch = invariants.watch({ intervalMs: 10, statementTimeoutMs: 200, only: ['BANK-1'] });
  await waitUntil(() => (watch.failures.length > 0 ? true : undefined), 'the stuck check should time out', { timeoutMs: 5_000 });
  await lock.release();
  const error = await rejection(watch.stop());
  expect(error.message).toContain('BANK-1 could not be checked: no account is overdrawn');
  expect(error.message).toContain('did not finish within 200 ms (canceling statement due to statement timeout)');
});

test('stopping a watch whose control connection falls into a blackhole still finishes', async ({ procs }) => {
  // The child swaps pg.Client.prototype.query to time the fault, so it gets a process of its own.
  const child = await procs.node('watch-blackhole', join(SCRIPTS_DIR, 'watch-blackhole.ts'), [], { ready: 'ready' });
  const name = /^ready (\S+)$/m.exec(child.output('out'))?.[1] as string;
  try {
    const exit = await child.waitForExit({ timeoutMs: 30_000 }).catch((error: Error) => error.message);
    expect(exit, child.tail()).toEqual({ code: 0, signal: null });
    const took = Number(/^stopped in (\d+) ms$/m.exec(child.output('out'))?.[1]);
    expect(took).toBeLessThan(12_000);
  } finally {
    if (child.running) {
      // Stuck: its test database is left behind, unless dropped here.
      await child.kill();
      const admin = new pg.Client({ connectionString: ADMIN_URL });
      await admin.connect();
      await admin.query(`drop database if exists "${name}" with (force)`).finally(() => admin.end());
    }
  }
});
