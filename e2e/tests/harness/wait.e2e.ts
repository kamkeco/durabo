// support/wait.ts: every wait keeps its deadline, even when a probe is stuck, and says how long it
// really waited.

import { expect, test } from '../../fixtures/index.ts';
import { rejection, sleep, waitUntil, within } from '../../support/wait.ts';

test('waitUntil gives up on a probe stuck on a lock at its deadline, and cancels its statement', async ({ db, sessions }) => {
  await db.query('create table public.locked (id int)');
  const holder = await sessions.holding('holder', 'lock table public.locked in access exclusive mode');
  let aborted = false;
  const started = Date.now();
  const error = await rejection(
    within(
      waitUntil(
        (signal?: AbortSignal) => {
          signal?.addEventListener('abort', () => (aborted = true));
          return db.query('select count(*) from public.locked', [], { signal });
        },
        'the table should be readable',
        { timeoutMs: 300 },
      ),
      5_000,
      'waitUntil with its probe blocked on a lock',
    ),
  );
  const elapsed = Date.now() - started;
  const reported = /^timed out after (\d+) ms: the table should be readable; the last probe was still running after \d+ ms and was abandoned$/.exec(error.message)?.[1];
  expect(reported, error.message).toBeDefined();
  expect(Number(reported)).toBeGreaterThanOrEqual(300);
  expect(Number(reported)).toBeLessThanOrEqual(elapsed);
  expect(elapsed).toBeLessThan(2_000);
  expect(aborted).toBe(true);

  // The abandoned statement was cancelled on the server: nothing waits for the holder's lock now.
  await waitUntil(
    async () => {
      const waiting = await db.query("select pid from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'");
      return waiting.length === 0 ? true : undefined;
    },
    'the stuck statement should be cancelled',
    { timeoutMs: 3_000 },
  );
  await holder.rollback();
});

test('a quick probe that never succeeds times out without being called stuck', async ({ db }) => {
  // The last probe starts at the deadline: it still gets a moment to answer.
  const error = await rejection(
    waitUntil(async (signal) => (await db.query('select 1 where false', [], { signal }))[0], 'a row that never comes', { timeoutMs: 200, intervalMs: 20 }),
  );
  expect(error.message).toMatch(/^timed out after \d+ ms: a row that never comes$/);
});

test('a wait that times out reports the time that really passed', async () => {
  // A probe that ignores its signal still can't hold the wait past its deadline.
  const started = Date.now();
  const error = await rejection(waitUntil(() => sleep(1_500).then(() => undefined), 'a slow probe', { timeoutMs: 100 }));
  const elapsed = Date.now() - started;
  expect(elapsed).toBeLessThan(1_000);
  const reported = /^timed out after (\d+) ms: a slow probe/.exec(error.message)?.[1];
  expect(reported, error.message).toBeDefined();
  expect(Number(reported)).toBeGreaterThanOrEqual(100);
  expect(Number(reported)).toBeLessThanOrEqual(elapsed);
});

test('a wait never gives up before its deadline by the clock it reports, though a timer fires first', async () => {
  // Node runs timers on the event loop's clock, which can trail Date.now(): S5's gate on PostgreSQL 18
  // (2026-11-16) saw a stuck probe's 100 ms timer fire when Date.now() had moved 99 ms, and the wait
  // report 99. Here the wall clock runs at half the timers' speed, so every timer fires early by it.
  const realNow = Date.now;
  const t0 = realNow();
  Date.now = () => t0 + Math.floor((realNow() - t0) / 2);
  let error: Error;
  try {
    error = await rejection(waitUntil(() => sleep(1_000).then(() => undefined), 'a slow probe', { timeoutMs: 100 }));
  } finally {
    Date.now = realNow;
  }
  const reported = /^timed out after (\d+) ms: a slow probe; the last probe was still running after (\d+) ms/.exec(error.message);
  expect(reported, error.message).not.toBeNull();
  expect(Number(reported![1])).toBeGreaterThanOrEqual(100);
  expect(Number(reported![2])).toBeGreaterThanOrEqual(100);
});

test('a timed-out wait with a slow description reports the time the description took too', async () => {
  const started = Date.now();
  const error = await rejection(
    waitUntil(
      () => undefined,
      async () => {
        await sleep(300);
        return 'a slow description';
      },
      { timeoutMs: 1 },
    ),
  );
  const elapsed = Date.now() - started;
  const reported = /^timed out after (\d+) ms: a slow description$/.exec(error.message)?.[1];
  expect(reported, error.message).toBeDefined();
  expect(Number(reported)).toBeGreaterThanOrEqual(300);
  expect(Number(reported)).toBeLessThanOrEqual(elapsed);
});
