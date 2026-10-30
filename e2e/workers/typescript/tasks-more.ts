// More tasks for the TypeScript SDK's e2e tests (round 3), on the app and ledger of tasks.ts.
// worker.ts imports this file, so its workers run these too.

import { existsSync, writeFileSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';

import { spinThenLate } from './spin.ts';
import { app, fx } from './tasks.ts';

import { rethrowControlFlow, StepTimeoutError } from '../../../sdk/typescript/src/index.ts';

/**
 * Survives a step's failure, then returns a result the value profile refuses (a BigInt) on epoch 1;
 * later attempts return what the step threw.
 */
export const surviveThenBadResult = app.task<Record<string, never>, unknown>('survive_then_bad_result', { queue: 'flow' }, async (ctx) => {
  let seen = 'nothing';
  try {
    await ctx.step('a', async () => {
      await fx(ctx, 'a', 'done', { fenced: false });
      throw new Error('a failed');
    });
  } catch (err) {
    rethrowControlFlow(err);
    seen = (err as Error).message;
  }
  return ctx.epoch === 1 ? 1n : seen;
});

/**
 * ctx.race over a sleep (re-review R3-6): `sleeps` races two sleeps, `step` a sleep and a 300 ms
 * step. A sleep suspends the run instead of settling in it, so the race must be refused at the
 * call, before it takes a seq. The handler records what the race did, then waits for each call
 * itself and runs a step whose seq shows whether the race took one.
 */
export const raceSuspending = app.task<{ mode: 'sleeps' | 'step' }, string>('race_suspending', { queue: 'flow' }, async (ctx, p) => {
  const nap = ctx.sleep(100, { name: 'nap' });
  const other: Promise<unknown> = p.mode === 'sleeps'
    ? ctx.sleep(200, { name: 'longer' })
    : ctx.step('other', async () => {
      await delay(300);
      await fx(ctx, 'other', 'done', { fenced: false });
      return 'step';
    });
  let raced: string;
  try {
    raced = `accepted: ${JSON.stringify(await ctx.race([nap, other]))}`;
  } catch (err) {
    rethrowControlFlow(err);
    raced = `${(err as Error).name}: ${(err as Error).message}`;
  }
  await fx(ctx, 'raced', 'done', { fenced: false, detail: raced });
  await Promise.all([nap, other]);
  return ctx.step('after', () => raced);
});

/**
 * Errors the SDK makes, stored (STATUS, SDK round 3): a step that times out, caught, then a sleep;
 * each run records what it caught. After the sleep, a ValueProfileError the SDK throws (an empty
 * ctx.race) fails the task.
 */
export const sdkTypes = app.task<Record<string, never>, never>('sdk_types', { queue: 'flow' }, async (ctx) => {
  let caught: unknown = 'nothing';
  try {
    await ctx.step('slow', ({ signal }) => delay(5_000, undefined, { signal }), { timeoutMs: 50 });
  } catch (err) {
    rethrowControlFlow(err);
    caught = { name: (err as Error).name, timeout: err instanceof StepTimeoutError };
  }
  await fx(ctx, 'caught', 'done', { fenced: false, detail: caught });
  await ctx.sleep(100);
  return ctx.race([]);
});

/**
 * A step the handler starts and doesn't await (STATUS, SDK round 3), waiting on its signal for 5 s
 * on epoch 1 (10 ms later): once it runs (or is replayed), the handler sleeps 100 ms (`sleep`: the
 * sleep waits for it) or returns at once (`return`: the completion aborts it). Each run of the step
 * records its start, and its abort with the abort's reason.
 */
export const leftRunning = app.task<{ then: 'sleep' | 'return' }, string>('left_running', { queue: 'flow' }, async (ctx, p) => {
  let started = (): void => undefined;
  const ready = new Promise<void>((resolve) => (started = resolve));
  const bg = ctx.step('bg', async ({ signal }) => {
    await fx(ctx, 'bg', 'start', { fenced: false });
    started();
    try {
      await delay(ctx.epoch === 1 ? 5_000 : 10, undefined, { signal });
    } catch (err) {
      await fx(ctx, 'bg', 'aborted', { fenced: false, detail: (signal.reason as Error | undefined)?.name ?? null });
      throw err;
    }
    return 'bg';
  });
  void bg.then(started, started); // a replay returns the step's record without running it
  await ready;
  if (p.then === 'return') return 'returned';
  await ctx.sleep(100);
  return bg;
});

/**
 * Re-review R3-6's last case: ctx.race of a sleep and a step that settles only when aborted. The
 * race is refused, and the handler returns the refusal.
 */
export const raceStuck = app.task<Record<string, never>, string>('race_stuck', { queue: 'flow' }, async (ctx) => {
  const calls = [
    ctx.sleep(100, { name: 'nap' }),
    ctx.step('stuck', ({ signal }) => new Promise<never>((_, reject) => signal.addEventListener('abort', () => reject(signal.reason as Error), { once: true }))),
  ];
  try {
    await ctx.race(calls);
    return 'accepted';
  } catch (err) {
    rethrowControlFlow(err);
    return `${(err as Error).name}: ${(err as Error).message}`;
  }
});

/** A step that takes `ms` (an e2e test writes its checkpoint meanwhile), then a step after it. */
export const slowFirstStep = app.task<{ ms: number }, string>('slow_first_step', { queue: 'flow' }, async (ctx, p) => {
  await ctx.step('s', async () => {
    await fx(ctx, 's', 'start', { fenced: false });
    await delay(p.ms);
    return 1;
  });
  await ctx.step('after', () => fx(ctx, 'after', 'done', { fenced: false }));
  return 'done';
});

/**
 * Returns, on epoch 1, an object whose toJSON (user code the SDK runs to encode the result) writes
 * `marker`, spins the CPU for `ms` without yielding, then writes `<marker>.late` (re-review R3-4).
 */
export const slowResult = app.task<{ ms: number; marker: string }, unknown>('slow_result', { queue: 'stuck' }, async (ctx, p) => {
  await fx(ctx, 'handler', 'done', { fenced: false });
  if (ctx.epoch > 1) return 'serialized';
  return {
    toJSON: () => {
      writeFileSync(p.marker, 'encoding');
      const end = performance.now() + p.ms;
      while (performance.now() < end) {
        // spin
      }
      writeFileSync(`${p.marker}.late`, 'late');
      return 'late';
    },
  };
});

/**
 * A payload codec whose decode throws, until `marker` exists, an error whose `name` getter (user code
 * the SDK runs to quarantine the task) runs spinThenLate (re-review R4-2); then it decodes.
 */
export const slowDecodeError = app.task<{ ms: number; marker: string }, string>('slow_decode_error', {
queue: 'stuck',
codec: {
  encode: (value) => value,
  decode: (json) => {
    const p = json as { ms: number; marker: string };
    if (existsSync(p.marker)) return p;
    throw {
      get name(): string {
        spinThenLate(p.marker, p.ms);
        return 'Error';
      },
    };
  },
},
}, async (ctx) => {
await fx(ctx, 'handler', 'done', { fenced: false });
return 'decoded';
});

/**
 * Returns, on epoch 1, an object whose `then` getter runs spinThenLate on its second read: the first
 * resolves the handler's own promise; the SDK read it again once the handler had settled, untracked
 * (re-review R4-2), where now only encoding the result reads it, tracked.
 */
export const slowThen = app.task<{ ms: number; marker: string }, unknown>('slow_then', { queue: 'stuck' }, async (ctx, p) => {
await fx(ctx, 'handler', 'done', { fenced: false });
if (ctx.epoch > 1) return 'resolved';
let reads = 0;
return {
  get then(): undefined {
    reads += 1;
    if (reads === 2) spinThenLate(p.marker, p.ms);
    return undefined;
  },
};
});

/**
 * On epoch 1, a step whose function adds a listener to its abort signal and returns at once, while
 * the handler goes on as soon as the function ran and returns without awaiting the step. The SDK
 * fires the listener (user code: STATUS, abort listeners are user code) as the step's attempt ends,
 * after the function and the handler have both settled (re-review 5's follow-up), and it runs
 * spinThenLate. Later epochs return at once.
 */
export const listenerLate = app.task<{ ms: number; marker: string }, string>('listener_late', { queue: 'stuck' }, async (ctx, p) => {
  await fx(ctx, 'handler', 'start', { fenced: false });
  if (ctx.epoch > 1) return 'done';
  let ran = (): void => undefined;
  const running = new Promise<void>((resolve) => (ran = resolve));
  void ctx.step('s', ({ signal }) => {
    signal.addEventListener('abort', () => spinThenLate(p.marker, p.ms), { once: true });
    ran();
    return 1;
  });
  await running;
  return 'returned';
});

/**
 * Survives a failed step and returns. On epoch 1 it first adds a listener to the handler's own
 * signal that runs spinThenLate, and returns only once the file `go` exists: the failure's
 * checkpoint is written once the handler has settled, and if the lease goes meanwhile the SDK fires
 * the signal, with nothing else of the attempt running. Later epochs replay the failure, or run the
 * step again if its checkpoint never got through.
 */
export const signalListener = app.task<{ ms: number; marker: string; go: string }, string>('signal_listener', { queue: 'stuck' }, async (ctx, p) => {
  await fx(ctx, 'handler', 'start', { fenced: false });
  if (ctx.epoch === 1) ctx.signal.addEventListener('abort', () => spinThenLate(p.marker, p.ms), { once: true });
  try {
    await ctx.step('fails', () => {
      throw new Error('fails');
    });
  } catch (err) {
    rethrowControlFlow(err);
  }
  while (ctx.epoch === 1 && !existsSync(p.go)) await delay(20);
  return 'returned';
});

/**
 * On epoch 1, reads its own task through the app's producer API, so the app's producer pool keeps
 * an idle connection, then records `handler/start`, and returns once the file `go` exists, recording
 * `handler/returning` first (S1: the test makes that idle connection fail while the outcome is
 * written). Later epochs return at once.
 */
export const producerThenWait = app.task<{ go: string }, string>('producer_then_wait', { queue: 'stuck' }, async (ctx, p) => {
  if (ctx.epoch === 1) await app.info(ctx.taskId); // before `start`: once the test sees it, the connection is idle
  await fx(ctx, 'handler', 'start', { fenced: false });
  if (ctx.epoch > 1) return 'done';
  while (!existsSync(p.go)) await delay(20);
  await fx(ctx, 'handler', 'returning', { fenced: false });
  return 'returned';
});
