// Work that was aborted or abandoned keeps no lease alive: once only such code runs, the lease isn't
// renewed, and code still running at the lease deadline, or 1 s after a suspension, ends the
// process with status 70 (stuckHandler 'exit').

import { existsSync, mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { attempts, dbNow, enqueue, fxSummary, sleep, taskEffects, taskState, waitForEffect } from './support.ts';

const stuck = (lease: number, ...more: string[]): string[] => ['--queues', 'stuck', '--lease', String(lease), '--concurrency', '1', '--poll', '100', '--abandon', '500', ...more];

test.describe('typescript sdk: aborted and abandoned work', () => {
  test('a timed-out step whose function never settles, after the handler returned: no renewal, status 70 at the lease deadline, retried elsewhere', { timeout: 120_000 }, async ({ db, fx, typescript }) => {
    const a = await typescript.worker(stuck(2000), { name: 'ts-zombie' });
    const id = await enqueue(db, 'stuck', 'timeout_zombie', {});
    await waitForEffect(fx, id, 'caught', { attempt: 1 });

    // The handler returned 1 while the step's function runs on: the lease isn't renewed any more.
    await sleep(300);
    const first = await db.one<{ expires_at: Date }>('select expires_at from ripresa.leases where task_id = $1', [id]);
    await sleep(800); // more than a renewal interval (lease / 3)
    const second = (await db.query<{ expires_at: Date }>('select expires_at from ripresa.leases where task_id = $1', [id]))[0];
    if (second !== undefined) expect(second.expires_at.getTime()).toBe(first.expires_at.getTime());

    const exit = await a.waitForExit({ timeoutMs: 10_000 });
    expect(exit).toMatchObject({ code: 70, signal: null });
    // Whichever rule sees it first: the lease's own deadline, or the one the step's function had at its timeout.
    expect(a.output()).toMatch(/(lease not renewed for \S+ s and its handler still runs after the abort|a step function still runs after its timeout, past the lease deadline it had then); exiting the process with status 70/);
    expect((await taskEffects(fx, id)).find((e) => e.effect.endsWith('/caught'))?.detail).toBe('StepTimeoutError');

    // The lease expires and another worker runs the task again.
    await typescript.worker(stuck(2000), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'hangs/start@1': 1, 'caught/done@1': 1, 'hangs/start@2': 1 });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'lost' }, { epoch: 2, outcome: 'succeeded' }]);
  });

  test("a timed-out step's function gets the lease deadline it had then, though the handler's later work keeps renewing", { timeout: 120_000 }, async ({ db, fx, typescript }) => {
    const a = await typescript.worker(stuck(2000), { name: 'ts-given-up' });
    const id = await enqueue(db, 'stuck', 'timeout_retry', {});
    const busy = await waitForEffect(fx, id, 'busy', { phase: 'start', attempt: 1 });

    // The retry succeeded and the 6 s step runs, renewed; the first attempt's function still runs.
    const exit = await a.waitForExit({ timeoutMs: 10_000 });
    expect(exit).toMatchObject({ code: 70, signal: null });
    expect(a.output()).toMatch(/a step function still runs after its timeout, past the lease deadline it had then; exiting the process with status 70/);
    const hung = (await taskEffects(fx, id)).find((e) => e.effect.endsWith('/hangs') && e.phase === 'start1');
    expect((await dbNow(db)).getTime() - (hung?.at.getTime() ?? 0)).toBeLessThan(4_000); // not when busy ends
    expect(busy.attempt).toBe(1);

    await typescript.worker(stuck(2000), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'hangs/start1@1': 1, 'hangs/start2@1': 1, 'busy/start@1': 1, 'busy/start@2': 1 });
  });

  test('a handler still running 1 s after its suspension ends the process with status 70, long before its lease deadline', { timeout: 120_000 }, async ({ db, fx, typescript }) => {
    const a = await typescript.worker(stuck(20_000), { name: 'ts-sleepless' });
    const id = await enqueue(db, 'stuck', 'sleepless', { ms: 10_000 });
    const caught = await waitForEffect(fx, id, 'caught', { attempt: 1 });
    expect(caught.detail).toBe('Suspended');

    const exit = await a.waitForExit({ timeoutMs: 10_000 });
    expect(exit).toMatchObject({ code: 70, signal: null });
    expect(a.output()).toMatch(/its handler still runs 1 s after the engine let go of the lease \(a suspension\); exiting the process with status 70/);
    // Its code ran on for about the grace, not until the 20 s lease's deadline.
    const ticks = (await taskEffects(fx, id)).filter((e) => e.effect.endsWith('/tick'));
    expect((ticks.at(-1)?.at.getTime() ?? 0) - caught.at.getTime()).toBeLessThan(1_500);
    expect(ticks.length).toBeGreaterThan(3);

    await typescript.worker(stuck(2000), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect((await fxSummary(fx, id))['end/done@1']).toBeUndefined();
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'suspended' }, { epoch: 2, outcome: 'succeeded' }]);
  });

  test("a payload codec's decode is user code too: spinning past the lease ends the process with status 70", { timeout: 120_000 }, async ({ db, fx, network, typescript }) => {
    const proxy = await network.proxy();
    const a = await typescript.worker(stuck(2000), { name: 'ts-decoding', env: { RIPRESA_DSN: proxy.url } });
    const marker = join(mkdtempSync(join(tmpdir(), 'ripresa-decode-')), 'started');
    const id = await enqueue(db, 'stuck', 'slow_decode', { ms: 8_000, marker });
    await expect.poll(() => existsSync(marker), { timeout: 10_000, interval: 20 }).toBe(true);
    proxy.blackhole(); // renewals hang while decode spins

    const exit = await a.waitForExit({ timeoutMs: 15_000 });
    expect(exit).toMatchObject({ code: 70, signal: null });
    expect(a.output()).toMatch(/its handler still runs after the abort; exiting the process with status 70/);
    proxy.pass();
    await typescript.worker(stuck(2000), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 40_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'handler/done@2': 1 });
  });

  test("a result's toJSON is user code too: spinning past the lease ends the process with status 70 before its late write", { timeout: 120_000 }, async ({ db, fx, network, typescript }) => {
    const proxy = await network.proxy();
    const a = await typescript.worker(stuck(2000), { name: 'ts-encoding', env: { RIPRESA_DSN: proxy.url } });
    const marker = join(mkdtempSync(join(tmpdir(), 'ripresa-encode-')), 'started');
    const id = await enqueue(db, 'stuck', 'slow_result', { ms: 8_000, marker });
    await expect.poll(() => existsSync(marker), { timeout: 10_000, interval: 20 }).toBe(true);
    proxy.blackhole(); // renewals hang while toJSON spins

    // Re-review R3-4: the watchdog saw no user code run, and toJSON wrote 2 s after a takeover.
    const exit = await a.waitForExit({ timeoutMs: 15_000 });
    expect(exit).toMatchObject({ code: 70, signal: null });
    expect(a.output()).toMatch(/still runs after the abort; exiting the process with status 70/);
    expect(existsSync(`${marker}.late`)).toBe(false);
    proxy.pass();
    await typescript.worker(stuck(2000), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 40_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'handler/done@1': 1, 'handler/done@2': 1 });
  });

  test("what a payload decoder threw is user code too: its name getter spinning past the lease ends the process before a takeover", { timeout: 120_000 }, async ({ db, fx, network, typescript }) => {
    const proxy = await network.proxy();
    const a = await typescript.worker(stuck(2000), { name: 'ts-decode-error', env: { RIPRESA_DSN: proxy.url } });
    const marker = join(mkdtempSync(join(tmpdir(), 'ripresa-decode-error-')), 'started');
    const id = await enqueue(db, 'stuck', 'slow_decode_error', { ms: 8_000, marker });
    await expect.poll(() => existsSync(marker), { timeout: 10_000, interval: 20 }).toBe(true);
    proxy.blackhole(); // renewals hang while the getter spins

    // Re-review R4-2: the getter ran while the watchdog saw no user code, and wrote 2 s after a takeover.
    const exit = await a.waitForExit({ timeoutMs: 15_000 });
    expect(exit).toMatchObject({ code: 70, signal: null });
    expect(a.output()).toMatch(/still runs after the abort; exiting the process with status 70/);
    expect(existsSync(`${marker}.late`)).toBe(false);
    proxy.pass();
    await typescript.worker(stuck(2000), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 40_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'handler/done@2': 1 });
    expect(existsSync(`${marker}.late`)).toBe(false);
  });

  test("a result's then getter is user code too: read only while tracked, spinning past the lease ends the process before its late write", { timeout: 120_000 }, async ({ db, fx, network, typescript }) => {
    const proxy = await network.proxy();
    const a = await typescript.worker(stuck(2000), { name: 'ts-then', env: { RIPRESA_DSN: proxy.url } });
    const marker = join(mkdtempSync(join(tmpdir(), 'ripresa-then-')), 'started');
    const id = await enqueue(db, 'stuck', 'slow_then', { ms: 8_000, marker });
    await expect.poll(() => existsSync(marker), { timeout: 10_000, interval: 20 }).toBe(true);
    proxy.blackhole(); // renewals hang while the getter spins

    const exit = await a.waitForExit({ timeoutMs: 15_000 });
    expect(exit).toMatchObject({ code: 70, signal: null });
    expect(a.output()).toMatch(/still runs after the abort; exiting the process with status 70/);
    expect(existsSync(`${marker}.late`)).toBe(false);
    proxy.pass();
    await typescript.worker(stuck(2000), { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 40_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'handler/done@1': 1, 'handler/done@2': 1 });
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
