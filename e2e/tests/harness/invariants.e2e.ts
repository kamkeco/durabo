// The invariants fixture: SQL invariants evaluated on one snapshot, after or during a scenario.

import { expect, test, type Invariant, type TestDb } from '../../fixtures/index.ts';
import { INVARIANTS } from '../../support/invariant-catalog.ts';
import { rejection, sleep, waitUntil } from '../../support/wait.ts';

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

test('the catalog starts empty, and a test adds its own invariants', async ({ db, invariants }) => {
  expect(INVARIANTS).toEqual([]);
  await openBank(db);
  invariants.add(NOT_OVERDRAWN, CONSERVED);
  expect(invariants.all.map((inv) => inv.id)).toEqual(['BANK-1', 'BANK-2']);
  const duplicate = await rejection(Promise.resolve().then(() => invariants.add(NOT_OVERDRAWN)));
  expect(duplicate.message).toContain('BANK-1 is already registered');

  const report = await invariants.expectHold();
  expect(report.results.map((r) => [r.id, r.status])).toEqual([
    ['BANK-1', 'holds'],
    ['BANK-2', 'holds'],
  ]);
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
  expect(report.results.map((r) => [r.id, r.status, r.reason])).toEqual([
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
  const checking = invariants.check();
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
