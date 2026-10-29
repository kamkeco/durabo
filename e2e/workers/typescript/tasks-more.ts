// More tasks for the TypeScript SDK's e2e tests (round 3), on the app and ledger of tasks.ts.
// worker.ts imports this file, so its workers run these too.

import { writeFileSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';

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
