// More tasks for the TypeScript SDK's e2e tests (round 3), on the app and ledger of tasks.ts.
// worker.ts imports this file, so its workers run these too.

import { app, fx } from './tasks.ts';

import { rethrowControlFlow } from '../../../sdk/typescript/src/index.ts';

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
