// Behaviour the coordinator confirmed as built, which had no test of its own: durable calls refused
// inside a step's function, and shutdown with stuckHandler 'warn' returning at the lease deadline.

import { expect } from '../../fixtures/index.ts';
import { enqueue, taskRow, taskState, test, waitForEffect } from './support.ts';

test.describe('typescript sdk: confirmed behaviour', () => {
  test("durable calls inside a step's function are refused before taking a seq", { timeout: 60_000 }, async ({ db, typescript }) => {
    await typescript.worker(['--queues', 'flow', '--lease', '10000', '--poll', '100']);
    const id = await enqueue(db, 'flow', 'nested', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    const told = (await taskRow(db, id)).result as string[];
    expect(told).toHaveLength(3);
    expect(told[0]).toMatch(/^RipresaError: ctx\.step can't be called inside a step's function/);
    expect(told[1]).toMatch(/^RipresaError: ctx\.sleep can't be called inside a step's function/);
    expect(told[2]).toMatch(/^RipresaError: ctx\.sleep can't be called inside a step's function/);
    const history = await db.query<{ seq: number; name: string }>('select seq, name from ripresa_v1.checkpoints($1) order by seq', [id]);
    expect(history).toEqual([{ seq: 0, name: 'outer' }]);
  });

  test("with stuckHandler 'warn', shutdown returns at the lease deadline, logging that the handler runs on unfenced", { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    const a = await typescript.worker(['--queues', 'stuck', '--lease', '4000', '--poll', '100', '--abandon', '500', '--grace', '0', '--stuck', 'warn'], { name: 'ts-warn-stop' });
    const id = await enqueue(db, 'stuck', 'stubborn', {});
    await waitForEffect(fx, id, 'start', { attempt: 1 });
    const stopping = Date.now();
    a.signal('SIGTERM');
    const exit = await a.waitForExit({ timeoutMs: 20_000 });

    expect(exit.code).toBe(0);
    expect(Date.now() - stopping).toBeGreaterThan(3_000); // about the lease, not at once
    expect(a.output()).toMatch(/stopping: code of task \S+ still runs after its abort; waiting until its lease deadline \(stuckHandler: warn\)/);
    expect(a.output()).toMatch(/stopped while code of task \S+ still runs, unfenced \(stuckHandler: warn\)/);
    expect(a.output()).toMatch(/worker exited/);
  });
});
