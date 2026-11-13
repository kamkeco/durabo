// Late claim replies and handlers that ignore their abort, with real network partitions: no user
// code may run once another worker can take the task over. Effects here are unguarded (no
// ensureLease) and recorded on a direct connection, the way an external system sees them.

import { fileURLToPath } from 'node:url';

import { expect } from '../../fixtures/index.ts';
import { attempts, dbNow, enqueue, expectStuckExit, fxSummary, sleep, taskEffects, taskState, test, waitForEffect } from './support.ts';

const stuck = (lease: number): string[] => ['--queues', 'stuck', '--lease', String(lease), '--concurrency', '1', '--poll', '100', '--abandon', '500'];
/** Makes the worker's lease thread throw an uncaught exception (see e2e/workers/typescript/crash-keeper.ts). */
const crashKeeper = (when: 'lease' | 'start', ms: number): Record<string, string> => ({
  NODE_OPTIONS: `--import=${fileURLToPath(new URL('../../workers/typescript/crash-keeper.ts', import.meta.url))}`,
  CRASH_KEEPER: when,
  CRASH_KEEPER_MS: String(ms),
});
const late = ['--queues', 'late', '--lease', '6000', '--concurrency', '1', '--poll', '100'];
/**
 * The lease of a test that requires status 70 or 71 (expectStuckExit's `strict`): its exit margin,
 * 500 ms, leaves the main thread about 400 ms to exit before the SIGKILL fallback, where a 2 s
 * lease leaves 80 ms, too little on a loaded machine (re-review 5, N5-1).
 */
const STRICT_LEASE = 10_000;
// STATUS, lease lengths in tests: a test about lease timing runs on 4 s (2 s leases are lost to
// connection and statement timeouts on a loaded machine); a worker that only takes a task over isn't
// what the test is about, so it gets 10 s.
const HEALTHY_LEASE = 10_000;

async function workerId(proc: { waitForLine(re: RegExp): Promise<{ match: RegExpMatchArray }> }): Promise<string> {
  return (await proc.waitForLine(/worker (\S+) started/)).match[1] as string;
}

test.describe('typescript sdk: stuck handlers and late replies', () => {
  for (const kind of ['ignores its signal', 'blocks the event loop'] as const) {
    test(`a handler that ${kind} past its lease gets the process killed before a takeover`, { timeout: 120_000 }, async ({ db, fx, network, typescript }) => {
      const proxy = await network.proxy();
      const a = await typescript.worker(stuck(4000), { name: 'ts-stuck', env: { RIPRESA_DSN: proxy.url } });
      const id = await enqueue(db, 'stuck', 'stubborn', kind === 'blocks the event loop' ? { spinMs: 15_000 } : {});
      await waitForEffect(fx, id, 'start', { attempt: 1 });
      await sleep(1_600); // a renewal or more (lease / 3)

      proxy.blackhole(); // renewals hang; the handler goes on regardless
      await sleep(300);
      const lease = await db.one<{ expires_at: Date }>('select expires_at from ripresa.leases where task_id = $1', [id]);
      await expectStuckExit(a, /lease not renewed for \S+ s and its handler still runs after the abort; exiting the process with status 70/); // the stuck-handler exit
      const last = (await taskEffects(fx, id)).filter((e) => e.pid === a.pid).at(-1);
      expect(last?.at.getTime()).toBeLessThan(lease.expires_at.getTime());

      await typescript.worker(stuck(HEALTHY_LEASE), { name: 'ts-healthy' });
      await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
      const summary = await fxSummary(fx, id);
      expect(summary['start/done@2']).toBe(1);
      expect(summary['end/done@1']).toBeUndefined(); // the spin never got to finish
      expect((await attempts(db, id))[0]).toMatchObject({ epoch: 1, outcome: 'lost' });
      // The exit ran process.exit through an in-process inspector session: no port was opened.
      expect(a.output()).not.toMatch(/Debugger listening/);
      proxy.pass();
    });
  }

  test('the exit margin is 5% of the lease, at least 100 ms and at most 1 s', { timeout: 60_000 }, async ({ typescript }) => {
    // STATUS, SDK round 3: the process exits at the local lease deadline minus this margin.
    for (const [lease, margin] of [[1000, 100], [6000, 300], [30000, 1000]] as const) {
      const w = await typescript.worker(['--queues', 'stuck', '--lease', String(lease), '--poll', '100'], { name: `ts-margin-${lease}` });
      await expect.poll(() => w.output(), { timeout: 10_000 }).toMatch(new RegExp(` lease=${lease / 1000}s exit-margin=${margin}ms `));
    }
  });

  test('with the inspector listening (--inspect), a handler blocking past its lease is killed with SIGKILL', { timeout: 120_000 }, async ({ db, fx, network, typescript }) => {
    // STATUS, SDK round 3: a debugger may hold the main thread, so the exit doesn't go through it.
    const proxy = await network.proxy();
    const a = await typescript.worker(stuck(4000), { name: 'ts-inspected', env: { RIPRESA_DSN: proxy.url, NODE_OPTIONS: '--inspect=127.0.0.1:0' } });
    const id = await enqueue(db, 'stuck', 'stubborn', { spinMs: 15_000 });
    await waitForEffect(fx, id, 'start', { attempt: 1 });
    proxy.blackhole();
    const exit = await a.waitForExit({ timeoutMs: 15_000 });
    expect(exit).toMatchObject({ code: null, signal: 'SIGKILL' });
    expect(a.output()).toMatch(/still runs after the abort; exiting the process with status 70/);
    // SIGKILL is the fallback, logged with the time left before the deadline (re-review 4).
    expect(a.output()).toMatch(/the process didn't exit with status 70 within \d+ ms; killing it with SIGKILL, -?\d+ ms before its deadline/);
    proxy.pass();
  });

  for (const kind of ['ignores its signal', 'blocks the event loop'] as const) {
    test(`a crashed lease thread kills the process at once while a handler ${kind}`, { timeout: 120_000 }, async ({ db, fx, typescript }) => {
      const a = await typescript.worker(stuck(STRICT_LEASE), { name: 'ts-crashing', env: crashKeeper('lease', 800) });
      const id = await enqueue(db, 'stuck', 'stubborn', kind === 'blocks the event loop' ? { spinMs: 15_000 } : {});
      await waitForEffect(fx, id, 'start', { attempt: 1 });
      // The lease-thread-failure exit. A handler that ignores its signal leaves the main thread free
      // to exit: status 71 is required then, never the fallback.
      await expectStuckExit(a, /the lease thread failed \(Error: injected lease thread crash\); exiting the process with status 71/, { code: 71, timeoutMs: 10_000, strict: kind === 'ignores its signal' });
      const gone = await dbNow(db);

      await typescript.worker(stuck(HEALTHY_LEASE), { name: 'ts-healthy' });
      await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
      const old = (await taskEffects(fx, id)).filter((e) => e.pid === a.pid);
      expect(old.length).toBeGreaterThan(0);
      expect(old.every((e) => e.at.getTime() <= gone.getTime())).toBe(true);
      expect((await fxSummary(fx, id))['end/done@1']).toBeUndefined();
    });
  }

  test('SIGTERM with a handler that ignores its abort: run() never returns, the process dies at the lease deadline', { timeout: 120_000 }, async ({ db, fx, typescript }) => {
    const a = await typescript.worker([...stuck(STRICT_LEASE), '--grace', '0'], { name: 'ts-stopping' });
    const id = await enqueue(db, 'stuck', 'stubborn', {});
    await waitForEffect(fx, id, 'start', { attempt: 1 });
    a.signal('SIGTERM');
    // The handler awaits between its ticks, so the main thread is free to exit: status 70 is required.
    await expectStuckExit(a, /lease not renewed for \S+ s and its handler still runs after the abort; exiting the process with status 70/, { timeoutMs: 20_000, strict: true });
    expect(a.output()).toMatch(/not released, its handler still runs/);
    expect(a.output()).not.toMatch(/worker exited|stopped$/m); // run() never returned

    await typescript.worker(stuck(HEALTHY_LEASE), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    const takeover = await waitForEffect(fx, id, 'start', { attempt: 2 });
    const old = (await taskEffects(fx, id)).filter((e) => e.pid === a.pid);
    expect(old.every((e) => e.at.getTime() < takeover.at.getTime())).toBe(true);
    expect((await attempts(db, id))[0]).toMatchObject({ epoch: 1, outcome: 'lost' });
  });

  test('a crashed lease thread kills an idle worker too', { timeout: 60_000 }, async ({ typescript }) => {
    const a = await typescript.worker(stuck(STRICT_LEASE), { name: 'ts-crashing', env: crashKeeper('start', 300) });
    // The lease-thread-failure exit, from an idle main thread: status 71 is required.
    await expectStuckExit(a, /the lease thread failed \(Error: injected lease thread crash\); exiting the process with status 71/, { code: 71, timeoutMs: 10_000, strict: true });
  });

  test('a step function that ignores its signal after the handler unwound gets the process killed before a takeover', { timeout: 120_000 }, async ({ db, fx, network, typescript }) => {
    const proxy = await network.proxy();
    const a = await typescript.worker(stuck(4000), { name: 'ts-escaped', env: { RIPRESA_DSN: proxy.url } });
    const id = await enqueue(db, 'stuck', 'escaped', { waitMs: 20_000 });
    await waitForEffect(fx, id, 'start', { attempt: 1 });

    proxy.blackhole(); // renewals hang: the step and the handler give up, the step's function runs on
    await expectStuckExit(a, /lease not renewed for \S+ s and its handler still runs after the abort; exiting the process with status 70/); // the stuck-handler exit

    await typescript.worker(stuck(HEALTHY_LEASE), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    const takeover = await waitForEffect(fx, id, 'takeover', { attempt: 2 });
    const old = (await taskEffects(fx, id)).filter((e) => e.pid === a.pid);
    expect(old.map((e) => e.effect.slice(id.length + 1))).toEqual(['start']); // never 'stale'
    expect(old.every((e) => e.at.getTime() < takeover.at.getTime())).toBe(true);
    expect((await attempts(db, id))[0]).toMatchObject({ epoch: 1, outcome: 'lost' });
    proxy.pass();
  });

  test('a claim reply held past the lease: the late worker runs nothing, another takes over', { timeout: 120_000 }, async ({ db, fx, network, sessions, typescript }) => {
    await db.query(`select ripresa_v1.put_queue('late', '{"paused": true}')`);
    const id = await enqueue(db, 'late', 'record', {});
    const proxy = await network.proxy();
    const a = await typescript.worker(late, { name: 'ts-late', env: { RIPRESA_DSN: proxy.url } });
    const aId = await workerId(a);

    // A's claim stops at the lease row an open transaction already inserted, inside the engine.
    const holder = await sessions.open('holder');
    await holder.query('begin');
    await holder.query("insert into ripresa.leases (task_id, expires_at) values ($1, now() + interval '1 hour')", [id]);
    await db.query(`select ripresa_v1.put_queue('late', '{"paused": false}')`);
    await expect.poll(async () => (await db.query<{ pid: number }>(
      "select pid from pg_stat_activity where datname = current_database() and application_name = 'ripresa-worker' and query like '%ripresa_v1.claim%' and wait_event_type = 'Lock'",
    )).length, { timeout: 10_000 }).toBe(1);
    proxy.blackhole(); // the claim's reply can't get back...
    await holder.query('rollback'); // ...but the claim itself goes through
    await expect.poll(async () => (await attempts(db, id)).length, { timeout: 5_000 }).toBe(1);
    expect((await db.one<{ worker_id: string }>('select worker_id from ripresa_test.attempts where task_id = $1', [id])).worker_id).toBe(aId);

    const b = await typescript.worker(['--queues', 'late', '--lease', String(HEALTHY_LEASE), '--concurrency', '1', '--poll', '100'], { name: 'ts-other' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    proxy.pass(); // the late reply, if A still waits for it, arrives now
    await sleep(2_000);

    expect((await taskEffects(fx, id)).map((e) => [e.pid, e.attempt])).toEqual([[b.pid, 2]]);
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'lost' }, { epoch: 2, outcome: 'succeeded' }]);
    expect(a.output()).toMatch(/claim failed/);
  });

  test('a run with less than half its lease left when user code would start is dropped, not run', { timeout: 120_000 }, async ({ db, fx, sessions, typescript }) => {
    // The prefetch waits on a lock (a slow read) while another transaction holds the task row, so
    // every renew answers busy: when the prefetch returns, more than half the lease has passed
    // without a renewal.
    const reads = await sessions.open('reads');
    await reads.query('begin');
    await reads.query('lock table ripresa.checkpoints in access exclusive mode');
    const a = await typescript.worker(late, { name: 'ts-late' });
    const id = await enqueue(db, 'late', 'record', {});
    await expect.poll(async () => (await attempts(db, id)).length, { timeout: 10_000 }).toBe(1);
    const renewals = await sessions.open('renewals');
    await renewals.query('begin');
    await renewals.query('select 1 from ripresa.tasks where id = $1 for update', [id]);
    const { started_at: startedAt } = await db.one<{ started_at: Date }>('select started_at from ripresa_test.attempts where task_id = $1', [id]);

    // Past half the lease (3 s of 6), before the local deadline (4 s): let the prefetch through.
    await sleep(Math.max(0, startedAt.getTime() + 3_400 - (await db.one<{ now: Date }>('select clock_timestamp() as now')).now.getTime()));
    await reads.query('commit');
    await a.waitForLine(/with less than half the lease left.*; dropping it without running it/, { timeoutMs: 10_000 });
    await renewals.query('rollback');

    // The lease runs out, the reaper retries the task, and it runs then.
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'ran/done@2': 1 });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'lost' }, { epoch: 2, outcome: 'succeeded' }]);
  });
});
