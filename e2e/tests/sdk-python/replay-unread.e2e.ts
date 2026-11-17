// A replay that returns with a recorded checkpoint left unread diverged from its history, and is
// quarantined (core contract, section 6, item 14), however the code got past that checkpoint (final
// review, slice B, B1). On 39c776ac the check at the handler's return looked only at seqs from the
// reservation counter on, so a step reserved and then cancelled or closed before it ran hid the
// checkpoint at its seq, and the task succeeded with it unread. With a checkpoint page of 1, every
// seq is on its own page.

import { expect, test } from '../../fixtures/index.ts';
import type { PythonScripts } from '../../fixtures/python.ts';

type Out = {
  task: { state: string; epoch: number; result: unknown; error: Record<string, unknown> | null };
  history: Array<{ seq: number; kind: string; name: string }>;
};

async function replay(python: PythonScripts, mode: string, page: number): Promise<Out> {
  const run = await python.run('replay_unread.py', [mode, String(page)], { name: `replay-unread-${mode}-${page}`, timeoutMs: 50_000 });
  expect(run.code, run.process.output()).toBe(0);
  return JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as Out;
}

const HISTORY = [
  { seq: 0, kind: 'step', name: 'charge' },
  { seq: 1, kind: 'step', name: 'fee' },
  { seq: 2, kind: 'step', name: 'total' },
];

test.describe('python sdk: a replay that leaves a recorded checkpoint unread', () => {
  for (const page of [500, 1]) {
    for (const mode of ['omit', 'cancel', 'close']) {
      test(`a step it ${mode === 'omit' ? "doesn't call" : mode === 'cancel' ? 'reserves and cancels before it starts' : 'reserves and closes unstarted'} leaves its checkpoint unread: quarantined, not completed (${mode}, page ${page})`, { timeout: 60_000 }, async ({ python }) => {
        const out = await replay(python, mode, page);
        expect(out.task.state).toBe('quarantined');
        expect(out.task.result).toBeNull();
        // Exactly the contract's reason ("Changing workflow code (E11)"): the first unread seq,
        // whatever the reservation counter says.
        expect(out.task.error).toEqual({
          type: 'nondeterminism',
          message: "replay diverged at seq 0: the handler returned, the history has step 'charge' there",
          seq: 0,
          replayed: { kind: 'return' },
          recorded: { kind: 'step', name: 'charge' },
        });
        expect(out.history).toEqual(HISTORY); // the reserved step ran nothing and wrote nothing
      });
    }

    for (const [mode, result] of [['replay', 'replayed'], ['deferred', "deferred [2, 1, 'paid']"]] as const) {
      test(`a replay that reads every checkpoint completes (${mode}, page ${page})`, { timeout: 60_000 }, async ({ python }) => {
        const out = await replay(python, mode, page);
        // (task().error keeps epoch 1's failure, the attempt's last error.)
        expect(out.task, JSON.stringify(out.task.error)).toMatchObject({ state: 'succeeded', epoch: 2, result });
        expect(out.history).toEqual(HISTORY);
      });
    }
  }
});
