// The fx fixture: the side-effect ledger, recorded from any process, asserted exactly or at least once.

import { execFileSync } from 'node:child_process';
import { join } from 'node:path';

import type pg from 'pg';

import { expect, test, type QueryOptions } from '../../fixtures/index.ts';
import { Ledger } from '../../support/ledger.ts';
import { SCRIPTS_DIR, SUPPORT_DIR } from '../../support/paths.ts';
import { rejection } from '../../support/wait.ts';

const FX_RECORD = join(SCRIPTS_DIR, 'fx-record.ts');
const FX_PY = join(SUPPORT_DIR, 'fx.py');

function hasUv(): boolean {
  try {
    execFileSync('uv', ['--version'], { stdio: 'ignore' });
    return true;
  } catch {
    return false;
  }
}

test('effects recorded by the test and by a Node process land in fx', async ({ fx, procs }) => {
  await fx.record('charge:1', { taskId: 'task-1', attempt: 1, detail: { amount: 5 } });
  const recorder = await procs.node('recorder', FX_RECORD, [fx.url, 'email:1']);
  expect(await recorder.waitForExit()).toEqual({ code: 0, signal: null });
  expect(recorder.output()).toMatch(/^recorded email:1 as fx \d+$/);

  await fx.expectExactlyOnce(['charge:1', 'email:1']);
  const [charge] = await fx.entries('charge:1');
  expect(charge).toMatchObject({ phase: 'done', taskId: 'task-1', attempt: 1, detail: { amount: 5 }, pid: process.pid });
  const [email] = await fx.entries('email:1');
  expect(email?.pid).toBe(recorder.pid);
  expect(email?.at instanceof Date).toBe(true);
});

test('a Python process records effects with support/fx.py', async ({ fx, procs }) => {
  test.skip(!hasUv(), 'uv is not installed');
  const python = ['uv', 'run', '--quiet', '--no-project', '--python', '3.13', '--with', 'psycopg[binary]', 'python'];
  const done = await procs.spawn('python-done', [...python, FX_PY, fx.url, 'sms:1']);
  const started = await procs.spawn('python-start', [...python, FX_PY, fx.url, 'sms:2', 'start']);
  for (const proc of [done, started]) {
    expect(await proc.waitForExit({ timeoutMs: 120_000 })).toEqual({ code: 0, signal: null });
  }
  await fx.expectExactlyOnce('sms:1');
  await fx.expectExactlyOnce('sms:2', { phase: 'start' });
  const [sms] = await fx.entries('sms:1');
  expect(sms?.pid).not.toBeNull();
  expect(sms?.pid).not.toBe(process.pid);
});

test('the assertions name every offending entry', async ({ fx }) => {
  await fx.record('charge:2', { attempt: 1 });
  await fx.record('charge:2', { attempt: 2 });
  await fx.record('refund:2', { phase: 'start' });

  await fx.expectAtLeastOnce('charge:2');
  const twice = await rejection(fx.expectExactlyOnce('charge:2'));
  expect(twice.message).toContain('"charge:2" (phase done) was recorded 2 time(s), expected exactly once');
  expect(twice.message).toContain('attempt 1');
  expect(twice.message).toContain('attempt 2');

  // Phases count apart: only a start was recorded.
  const missing = await rejection(fx.expectAtLeastOnce('refund:2'));
  expect(missing.message).toContain('"refund:2" (phase done) was recorded 0 time(s), expected at least once');
  await fx.expectExactlyOnce('refund:2', { phase: 'start' });
  expect(await fx.count('refund:2', { phase: '*' })).toBe(1);

  await fx.expectNever('payout:2');
  const happened = await rejection(fx.expectNever('charge:2'));
  expect(happened.message).toContain('expected never');

  const duplicates = await rejection(fx.expectNoDuplicates());
  expect(duplicates.message).toContain('1 effect(s) recorded more than once');
  expect(duplicates.message).toContain('"charge:2" 2 times');
  expect((await fx.entries()).map((e) => e.effect)).toEqual(['charge:2', 'charge:2', 'refund:2']);
});

test('a set of effects is judged on one snapshot, even with a writer still running', async ({ db, fx }) => {
  await fx.record('a');
  // A writer that lands right after the ledger's first read: it records a and b in one transaction.
  let reads = 0;
  const racing = new Ledger({
    ...db,
    async query<R extends pg.QueryResultRow>(text: string, params?: unknown[], options?: QueryOptions): Promise<R[]> {
      const rows = await db.query<R>(text, params, options);
      reads += 1;
      if (reads === 1) await db.query("insert into e2e.fx (effect) values ('a'), ('b')");
      return rows;
    },
  });
  // Before the write a was recorded once and b never; after it, a twice and b once. At no instant
  // were both recorded exactly once, so whichever instant the check judges, it must fail.
  const error = await rejection(racing.expectExactlyOnce(['a', 'b']), 'expectExactlyOnce(a, b)');
  expect(error.message).toContain('"b" (phase done) was recorded 0 time(s), expected exactly once');
  expect(error.message).not.toContain('"a"');
  expect(reads).toBe(1);

  // At least once is monotonic for an append-only ledger: what held stays true while writers run.
  await fx.expectAtLeastOnce(['a', 'b']);
  const twice = await rejection(fx.expectExactlyOnce(['a', 'b']));
  expect(twice.message).toContain('"a" (phase done) was recorded 2 time(s), expected exactly once');
});

test('waitFor sees an effect a process records later', async ({ fx, procs }) => {
  await procs.node('late', FX_RECORD, [fx.url, 'late:1', '--delay', '300']);
  const entries = await fx.waitFor('late:1', { timeoutMs: 10_000 });
  expect(entries).toHaveLength(1);

  const error = await rejection(fx.waitFor('never:1', { timeoutMs: 200 }));
  expect(error.message).toContain('effect "never:1" (phase done) was recorded 0 time(s), waiting for 1');
});

test('an effect lands in fx even when the transaction around it rolls back', async ({ db, fx, sessions }) => {
  const worker = await sessions.open('worker');
  await worker.begin();
  await worker.query("create table public.orders (id int primary key, state text not null)");
  await worker.query("insert into public.orders values (1, 'paid')");
  await fx.record('charge:order-1'); // its own connection: the outside world
  await worker.rollback();
  expect(await db.query("select to_regclass('public.orders') as t")).toEqual([{ t: null }]);
  await fx.expectExactlyOnce('charge:order-1');
});

test("the ledger lives in its own schema, so a test's own fx table doesn't collide with it", async ({ db, fx }) => {
  // The Python SDK's tests create a research-style fx table of their own.
  await db.query('create table public.fx (id bigserial primary key, task_id uuid, step text, what text)');
  await db.query("insert into public.fx (step, what) values ('s1', 'exec')");
  await fx.record('charge:3');
  await fx.expectExactlyOnce('charge:3');
  expect(await db.query('select step, what from public.fx')).toEqual([{ step: 's1', what: 'exec' }]);
  expect(await db.query("select e2e.fx_record('email:3') > 0 as ok")).toEqual([{ ok: true }]);
  await fx.expectExactlyOnce('email:3');
});
