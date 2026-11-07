// RP005 maps to ripresa.WaitDeadlock (Python round 18, item 4; core contract, "Flow control (E09)",
// "Keeping slots while waiting for children"; e2e/workers/python/wait_deadlock.py). A parent keeping
// the only slot of its queue's limit waits without a timeout for a child that needs that slot: the
// engine refuses the wait before storing anything. The coordinator's decision (STATUS, "Flow
// control's slice 4, its questions"): the SDKs map it as a workflow's programming error, not retried.
// Before the fix (80e35c0c with this SQL) the SDK raised a plain DatabaseError, which the handler
// couldn't catch as WaitDeadlock and the worker retried: both tasks ran again in epoch 2.

import { expect, test } from '../../fixtures/index.ts';

type Outcome = { result?: string; failed?: string; row: [string, number, number, string | null] };

test.describe('python sdk: a wait that would deadlock a concurrency limit', () => {
  test('RP005 raises WaitDeadlock: uncaught, the task fails once without retrying, stored as wait_deadlock; caught, the handler goes on', { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('wait_deadlock.py', [], { timeoutMs: 100_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as { uncaught: Outcome; caught: Outcome; messages: string[] };
    expect(out.uncaught.failed).toBeDefined();
    expect(out.uncaught.row, 'failed in epoch 1, not retried (max_attempts 3)').toEqual(['failed', 1, 1, 'wait_deadlock']);
    expect(out.caught.result).toBe('caught');
    expect(out.caught.row.slice(0, 2)).toEqual(['succeeded', 1]);
    expect(out.messages).toHaveLength(2);
    for (const message of out.messages) {
      expect(message).toMatch(/^WaitDeadlock: wait would deadlock a concurrency limit: the task keeps the only slot of queue wd's own limit, which child \S+ needs/);
    }
  });
});
