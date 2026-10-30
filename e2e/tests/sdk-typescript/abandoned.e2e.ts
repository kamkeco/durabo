// Work that was aborted or abandoned keeps no lease alive: once only such code runs, the lease isn't
// renewed, and code still running at the lease deadline, or 1 s after a suspension, ends the
// process with status 70 (stuckHandler 'exit').

import { existsSync, mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { expect } from '../../fixtures/index.ts';
import { attempts, dbNow, enqueue, expectStuckExit, fxSummary, sleep, taskEffects, taskState, test, waitForEffect } from './support.ts';

const stuck = (lease: number, ...more: string[]): string[] => ['--queues', 'stuck', '--lease', String(lease), '--concurrency', '1', '--poll', '100', '--abandon', '500', ...more];
// STATUS, lease lengths in tests: these tests are about lease timing and run on 4 s leases, with
// their times scaled to them (2 s leases are lost to connection and statement timeouts on a loaded
// machine); a worker that only takes a task over gets 10 s.
const HEALTHY_LEASE = 10_000;

test.describe('typescript sdk: aborted and abandoned work', () => {
  test('a timed-out step whose function never settles, after the handler returned: no renewal, status 70 at the lease deadline, retried elsewhere', { timeout: 120_000 }, async ({ db, fx, typescript }) => {
    const a = await typescript.worker(stuck(4000), { name: 'ts-zombie' });
    const id = await enqueue(db, 'stuck', 'timeout_zombie', {});
    await waitForEffect(fx, id, 'caught', { attempt: 1 });

    // The handler returned 1 while the step's function runs on: the lease isn't renewed any more.
    await sleep(300);
    const first = await db.one<{ expires_at: Date }>('select expires_at from ripresa.leases where task_id = $1', [id]);
    await sleep(1_600); // more than a renewal interval (lease / 3)
    const second = (await db.query<{ expires_at: Date }>('select expires_at from ripresa.leases where task_id = $1', [id]))[0];
    if (second !== undefined) expect(second.expires_at.getTime()).toBe(first.expires_at.getTime());

    // Whichever rule sees it first: the lease's own deadline, or the one the step's function had at its timeout.
    await expectStuckExit(a, /(lease not renewed for \S+ s and its handler still runs after the abort|a step function still runs after its timeout, past the lease deadline it had then); exiting the process with status 70/, { timeoutMs: 15_000 });
    expect((await taskEffects(fx, id)).find((e) => e.effect.endsWith('/caught'))?.detail).toBe('StepTimeoutError');

    // The lease expires and another worker runs the task again.
    await typescript.worker(stuck(HEALTHY_LEASE), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'hangs/start@1': 1, 'caught/done@1': 1, 'hangs/start@2': 1 });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'lost' }, { epoch: 2, outcome: 'succeeded' }]);
  });

  test('a timed-out step whose function never settles, then a sleep: the sleep waits for it (nothing aborted) without renewing the lease for it, so the attempt ends by the lease deadline even with stuckHandler warn', { timeout: 120_000 }, async ({ db, fx, typescript }) => {
    const a = await typescript.worker(stuck(4000, '--stuck', 'warn'), { name: 'ts-zombie-sleep' });
    const id = await enqueue(db, 'stuck', 'timeout_zombie', { sleep: true });
    await waitForEffect(fx, id, 'caught', { attempt: 1 });

    // The sleep waits only for the given-up function: the lease isn't renewed for it.
    await sleep(300);
    const first = await db.one<{ expires_at: Date }>('select expires_at from ripresa.leases where task_id = $1', [id]);
    await sleep(1_600); // more than a renewal interval (lease / 3)
    const second = (await db.query<{ expires_at: Date }>('select expires_at from ripresa.leases where task_id = $1', [id]))[0];
    if (second !== undefined) expect(second.expires_at.getTime()).toBe(first.expires_at.getTime());

    // The lease runs out and the task runs again; the timeout the handler survived was recorded.
    await typescript.worker(stuck(HEALTHY_LEASE), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 40_000 }).toBe('succeeded');
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'lost' }, { epoch: 2, outcome: 'suspended' }, { epoch: 3, outcome: 'succeeded' }]);
    expect(await fxSummary(fx, id)).toEqual({ 'hangs/start@1': 1, 'caught/done@1': 1, 'caught/done@2': 1, 'caught/done@3': 1 });
    expect(a.running).toBe(true); // stuckHandler warn: no exit
  });

  test("a timed-out step's function gets the lease deadline it had then, though the handler's later work keeps renewing", { timeout: 120_000 }, async ({ db, fx, typescript }) => {
    const a = await typescript.worker(stuck(4000), { name: 'ts-given-up' });
    const id = await enqueue(db, 'stuck', 'timeout_retry', {});
    const busy = await waitForEffect(fx, id, 'busy', { phase: 'start', attempt: 1 });

    // The retry succeeded and the 12 s step runs, renewed; the first attempt's function still runs.
    // Only attempt 1 times out (after 1 s): attempt 2, 200 ms slow, can't time out before its write.
    await expectStuckExit(a, /a step function still runs after its timeout, past the lease deadline it had then; exiting the process with status 70/, { timeoutMs: 15_000 });
    const hung = (await taskEffects(fx, id)).find((e) => e.effect.endsWith('/hangs') && e.phase === 'start1');
    expect((await dbNow(db)).getTime() - (hung?.at.getTime() ?? 0)).toBeLessThan(8_000); // not when busy ends
    expect(busy.attempt).toBe(1);

    await typescript.worker(stuck(HEALTHY_LEASE), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'hangs/start1@1': 1, 'hangs/start2@1': 1, 'busy/start@1': 1, 'busy/start@2': 1 });
  });

  test('a handler still running 1 s after its suspension ends the process with status 70, long before its lease deadline', { timeout: 120_000 }, async ({ db, fx, typescript }) => {
    const a = await typescript.worker(stuck(20_000), { name: 'ts-sleepless' });
    const id = await enqueue(db, 'stuck', 'sleepless', { ms: 10_000 });
    const caught = await waitForEffect(fx, id, 'caught', { attempt: 1 });
    expect(caught.detail).toBe('Suspended');

    await expectStuckExit(a, /its handler still runs 1 s after the engine let go of the lease \(a suspension\); exiting the process with status 70/, { timeoutMs: 10_000 });
    // Its code ran on for about the grace, not until the 20 s lease's deadline.
    const ticks = (await taskEffects(fx, id)).filter((e) => e.effect.endsWith('/tick'));
    expect((ticks.at(-1)?.at.getTime() ?? 0) - caught.at.getTime()).toBeLessThan(1_500);
    expect(ticks.length).toBeGreaterThan(3);

    await typescript.worker(stuck(HEALTHY_LEASE), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect((await fxSummary(fx, id))['end/done@1']).toBeUndefined();
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'suspended' }, { epoch: 2, outcome: 'succeeded' }]);
  });

  test("a payload codec's decode is user code too: spinning past the lease ends the process with status 70", { timeout: 120_000 }, async ({ db, fx, network, typescript }) => {
    const proxy = await network.proxy();
    const a = await typescript.worker(stuck(4000), { name: 'ts-decoding', env: { RIPRESA_DSN: proxy.url } });
    const marker = join(mkdtempSync(join(tmpdir(), 'ripresa-decode-')), 'started');
    const id = await enqueue(db, 'stuck', 'slow_decode', { ms: 10_000, marker });
    await expect.poll(() => existsSync(marker), { timeout: 10_000, interval: 20 }).toBe(true);
    proxy.blackhole(); // renewals hang while decode spins

    await expectStuckExit(a, /its handler still runs after the abort; exiting the process with status 70/);
    proxy.pass();
    await typescript.worker(stuck(HEALTHY_LEASE), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 40_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'handler/done@2': 1 });
  });

  test("a result's toJSON is user code too: spinning past the lease ends the process with status 70 before its late write", { timeout: 120_000 }, async ({ db, fx, network, typescript }) => {
    const proxy = await network.proxy();
    const a = await typescript.worker(stuck(4000), { name: 'ts-encoding', env: { RIPRESA_DSN: proxy.url } });
    const marker = join(mkdtempSync(join(tmpdir(), 'ripresa-encode-')), 'started');
    const id = await enqueue(db, 'stuck', 'slow_result', { ms: 10_000, marker });
    await expect.poll(() => existsSync(marker), { timeout: 10_000, interval: 20 }).toBe(true);
    proxy.blackhole(); // renewals hang while toJSON spins

    // Re-review R3-4: the watchdog saw no user code run, and toJSON wrote 2 s after a takeover. On a
    // loaded machine the status may be the logged SIGKILL fallback instead of 70 (re-review 4).
    await expectStuckExit(a, /still runs after the abort; exiting the process with status 70/);
    expect(existsSync(`${marker}.late`)).toBe(false);
    proxy.pass();
    await typescript.worker(stuck(HEALTHY_LEASE), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 40_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'handler/done@1': 1, 'handler/done@2': 1 });
  });

  test("what a payload decoder threw is user code too: its name getter spinning past the lease ends the process before a takeover", { timeout: 120_000 }, async ({ db, fx, network, typescript }) => {
    const proxy = await network.proxy();
    const a = await typescript.worker(stuck(4000), { name: 'ts-decode-error', env: { RIPRESA_DSN: proxy.url } });
    const marker = join(mkdtempSync(join(tmpdir(), 'ripresa-decode-error-')), 'started');
    const id = await enqueue(db, 'stuck', 'slow_decode_error', { ms: 10_000, marker });
    await expect.poll(() => existsSync(marker), { timeout: 10_000, interval: 20 }).toBe(true);
    proxy.blackhole(); // renewals hang while the getter spins

    // Re-review R4-2: the getter ran while the watchdog saw no user code, and wrote 2 s after a takeover.
    await expectStuckExit(a, /still runs after the abort; exiting the process with status 70/);
    expect(existsSync(`${marker}.late`)).toBe(false);
    proxy.pass();
    await typescript.worker(stuck(HEALTHY_LEASE), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 40_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'handler/done@2': 1 });
    expect(existsSync(`${marker}.late`)).toBe(false);
  });

  test("a result's then getter is user code too: read only while tracked, spinning past the lease ends the process before its late write", { timeout: 120_000 }, async ({ db, fx, network, typescript }) => {
    const proxy = await network.proxy();
    const a = await typescript.worker(stuck(4000), { name: 'ts-then', env: { RIPRESA_DSN: proxy.url } });
    const marker = join(mkdtempSync(join(tmpdir(), 'ripresa-then-')), 'started');
    const id = await enqueue(db, 'stuck', 'slow_then', { ms: 10_000, marker });
    await expect.poll(() => existsSync(marker), { timeout: 10_000, interval: 20 }).toBe(true);
    proxy.blackhole(); // renewals hang while the getter spins

    await expectStuckExit(a, /still runs after the abort; exiting the process with status 70/);
    expect(existsSync(`${marker}.late`)).toBe(false);
    proxy.pass();
    await typescript.worker(stuck(HEALTHY_LEASE), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 40_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'handler/done@1': 1, 'handler/done@2': 1 });
  });

  // STATUS, user callbacks are user code: an abort listener the SDK fires, and the application's
  // logger, each count as running while they run. Both cases below run while nothing else of the
  // attempt does (its handler has settled), so before, the lease thread saw no user code: it kept
  // renewing the lease, and the callback ran to its late write. A 4 s lease, the callback 12 s.
  test("an abort listener on a step's signal is user code too: fired as the attempt ends after its handler returned, spinning past the lease ends the process", { timeout: 120_000 }, async ({ db, fx, typescript }) => {
    const a = await typescript.worker(stuck(4000), { name: 'ts-listener' });
    const marker = join(mkdtempSync(join(tmpdir(), 'ripresa-listener-')), 'started');
    const id = await enqueue(db, 'stuck', 'listener_late', { ms: 12_000, marker });
    await expect.poll(() => existsSync(marker), { timeout: 10_000, interval: 20 }).toBe(true);

    await expectStuckExit(a, /lease not renewed for \S+ s and its handler still runs after the abort; exiting the process with status 70/);
    expect(existsSync(`${marker}.late`)).toBe(false);
    await typescript.worker(stuck(HEALTHY_LEASE), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 40_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'handler/start@1': 1, 'handler/start@2': 1 });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'lost' }, { epoch: 2, outcome: 'succeeded' }]);
  });

  test("an abort listener on the handler's signal is user code too: fired when the lease goes after the handler returned, spinning past the lease ends the process", { timeout: 120_000 }, async ({ db, fx, network, typescript }) => {
    const proxy = await network.proxy();
    const a = await typescript.worker(stuck(4000), { name: 'ts-signal', env: { RIPRESA_DSN: proxy.url } });
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-signal-'));
    const [marker, go] = [join(dir, 'started'), join(dir, 'go')];
    const id = await enqueue(db, 'stuck', 'signal_listener', { ms: 12_000, marker, go });
    await waitForEffect(fx, id, 'handler', { phase: 'start', attempt: 1 });
    // The handler returns once renewals hang; the checkpoint of the step failure it survived hangs
    // too, until the lease is no longer renewed in time and the SDK aborts the handler's signal.
    proxy.blackhole();
    writeFileSync(go, 'go');
    await expect.poll(() => existsSync(marker), { timeout: 10_000, interval: 20 }).toBe(true);

    await expectStuckExit(a, /lease not renewed for \S+ s and its handler still runs after the abort; exiting the process with status 70/);
    expect(existsSync(`${marker}.late`)).toBe(false);
    proxy.pass();
    await typescript.worker(stuck(HEALTHY_LEASE), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 40_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'handler/start@1': 1, 'handler/start@2': 1 });
  });

  test('a logger is user code too: one spinning past the lease on the record of a quarantine ends the process before a takeover', { timeout: 120_000 }, async ({ db, typescript }) => {
    const flow = ['--queues', 'flow', '--lease', '4000', '--concurrency', '1', '--poll', '100'];
    const marker = join(mkdtempSync(join(tmpdir(), 'ripresa-logger-')), 'started');
    const spin = JSON.stringify({ match: 'quarantined: replay diverged', ms: 12_000, marker });
    const a = await typescript.worker(flow, { name: 'ts-logger', env: { E2E_SPIN_LOG: spin } });
    // Epoch 1 runs two steps and sleeps; epoch 2 replays one and returns: nondeterminism, logged
    // once the handler has settled, before the quarantine is written.
    const id = await enqueue(db, 'flow', 'skip', { steps: 2, replay: 1 });
    await expect.poll(() => existsSync(marker), { timeout: 20_000, interval: 20 }).toBe(true);

    await expectStuckExit(a, /lease not renewed for \S+ s and its handler still runs after the abort; exiting the process with status 70/);
    expect(existsSync(`${marker}.late`)).toBe(false);
    await typescript.worker(['--queues', 'flow', '--lease', String(HEALTHY_LEASE), '--concurrency', '1', '--poll', '100'], { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 40_000 }).toBe('quarantined');
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'suspended' }, { epoch: 2, outcome: 'lost' }, { epoch: 3, outcome: 'quarantined' }]);
    expect(existsSync(`${marker}.late`)).toBe(false);
  });

  test("the App's logger is user code too: one spinning on an idle producer connection's failure while an outcome is written ends the process before a takeover", { timeout: 120_000 }, async ({ db, fx, network, typescript }) => {
    // Re-review 6, S1: the app's producer pool logged that failure untracked, so the lease thread
    // saw no user code: it kept the process up while the logger ran on past the lease.
    const proxy = await network.proxy();
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-app-logger-'));
    const [marker, go] = [join(dir, 'started'), join(dir, 'go')];
    const spin = JSON.stringify({ match: 'an idle producer connection failed', ms: 12_000, marker });
    // The worker has no logger of its own: it uses the app's (connect's `logger`), as the producer pool does.
    const a = await typescript.worker(stuck(4000), { name: 'ts-app-logger', env: { RIPRESA_DSN: proxy.url, E2E_APP_SPIN_LOG: spin } });
    const id = await enqueue(db, 'stuck', 'producer_then_wait', { go });
    await waitForEffect(fx, id, 'handler', { phase: 'start', attempt: 1 });
    // The handler returns once its outcome can't be written (blackholed), then every connection is
    // reset: the producer pool's idle one fails, and the app's logger spins on its record.
    proxy.blackhole();
    writeFileSync(go, 'go');
    await waitForEffect(fx, id, 'handler', { phase: 'returning', attempt: 1 });
    await sleep(200);
    proxy.reset();
    await expect.poll(() => existsSync(marker), { timeout: 10_000, interval: 20 }).toBe(true);

    await expectStuckExit(a, /lease not renewed for \S+ s and its handler still runs after the abort; exiting the process with status 70/);
    expect(existsSync(`${marker}.late`)).toBe(false);
    proxy.pass();
    await typescript.worker(stuck(HEALTHY_LEASE), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 40_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'handler/start@1': 1, 'handler/returning@1': 1, 'handler/start@2': 1 });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'lost' }, { epoch: 2, outcome: 'succeeded' }]);
  });

  test("with stuckHandler 'warn', a handler running on after its suspension is only logged", { timeout: 120_000 }, async ({ db, fx, typescript }) => {
    const a = await typescript.worker(stuck(20_000, '--stuck', 'warn'), { name: 'ts-warned' });
    const id = await enqueue(db, 'stuck', 'sleepless', { ms: 1_800 });
    await a.waitForLine(/its handler still runs 1 s after the engine let go of the lease \(a suspension\); it may now run alongside another worker \(stuckHandler: 'warn'\)/, { timeoutMs: 10_000 });
    await waitForEffect(fx, id, 'end', { attempt: 1 });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');

    expect(a.running).toBe(true);
    expect((await fxSummary(fx, id))['end/done@1']).toBe(1);
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'suspended' }, { epoch: 2, outcome: 'succeeded' }]);
  });
});
