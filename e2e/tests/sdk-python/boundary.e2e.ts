// The testing observer, boundary(point, info, signal) (Python round 12, item 7; conformance's
// runner-protocol.md, "The SDK testing observer"): awaited at fixed points on an attempt's own path,
// with info that names the attempt and the operation and never a value; its signal aborts on a lost
// lease, a cancellation and a stop, ending the hold, and the SDK then carries on with its stop
// handling, never with the operation that came next. e2e/workers/python/boundary.py records every
// point. At f9ba44e there was no observer: Worker took no boundary.

import { expect, test } from '../../fixtures/index.ts';

interface Event {
  readonly point: string;
  readonly task_id?: string;
  readonly epoch?: number;
  readonly seq?: number;
  readonly kind?: string;
  readonly name?: string;
  readonly replayed?: boolean;
  readonly outcome?: string;
}

interface Out {
  readonly events: Event[];
  readonly effects: string[];
  readonly held: boolean;
  readonly ids: string[];
  readonly states: Record<string, string>;
}

async function observed(python: { run: (script: string, args: string[], opts: { timeoutMs: number }) => Promise<{ code: number | null; stdout: string; process: { output: () => string } }> }, mode: string): Promise<Out> {
  const run = await python.run('boundary.py', [mode], { timeoutMs: 100_000 });
  expect(run.code, run.process.output()).toBe(0);
  return JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as Out;
}

const of = (out: Out, id: string | undefined): Omit<Event, 'task_id'>[] =>
  out.events.filter((e) => e.task_id === id).map(({ task_id: _id, ...rest }) => rest);

const FLOW = [
  { point: 'after_claim', epoch: 1 },
  { point: 'after_checkpoint', epoch: 1, seq: 0, kind: 'step', name: 'first' },
  { point: 'after_checkpoint', epoch: 1, seq: 1, kind: 'step', name: 'flaky' },
  { point: 'after_checkpoint', epoch: 1, seq: 2, kind: 'transaction', name: 'ledger' },
  { point: 'before_sleep', epoch: 1, seq: 3, kind: 'sleep', name: 'nap', replayed: false },
  { point: 'after_sleep', epoch: 1, seq: 3, kind: 'sleep', name: 'nap', replayed: false, outcome: 'suspended' },
  { point: 'attempt_ended', epoch: 1, outcome: 'suspended' },
  { point: 'after_claim', epoch: 2 },
  { point: 'before_complete', epoch: 2 },
  { point: 'after_complete', epoch: 2, outcome: 'ok' },
  { point: 'attempt_ended', epoch: 2, outcome: 'completed' },
];

test.describe('python sdk: the testing observer, boundary(point, info, signal)', () => {
  test('every point in order, for async and sync handlers and a failing one, with info and never a value', { timeout: 120_000 }, async ({ python }) => {
    const out = await observed(python, 'points');
    const [flow, flowSync, fails] = out.ids;
    expect(out.events[0]).toEqual({ point: 'worker_ready' });
    expect(out.events.filter((e) => e.point === 'worker_ready')).toHaveLength(1);
    expect(of(out, flow)).toEqual(FLOW);
    expect(of(out, flowSync)).toEqual(FLOW);
    expect(of(out, fails)).toEqual([
      { point: 'after_claim', epoch: 1 },
      { point: 'before_fail', epoch: 1 },
      { point: 'after_fail', epoch: 1, outcome: 'failed' },
      { point: 'attempt_ended', epoch: 1, outcome: 'failed' },
    ]);
    expect(out.ids.map((id) => out.states[id])).toEqual(['succeeded', 'succeeded', 'failed']);
  });

  test('a lost lease aborts the signal: the hold ends, and nothing after it runs in that attempt', { timeout: 120_000 }, async ({ python }) => {
    const out = await observed(python, 'lost');
    expect(out.held).toBe(true);
    const first = of(out, out.ids[0]).filter((e) => e.epoch === 1);
    expect(first).toEqual([FLOW[0], FLOW[1], { point: 'attempt_ended', epoch: 1, outcome: 'lease_lost' }]);
    expect(out.effects.filter((e) => e.endsWith('@1'))).toEqual(['first@1']);
  });

  test('a cancellation aborts the signal: held after the claim, the task is cancelled and its handler never runs', { timeout: 120_000 }, async ({ python }) => {
    const out = await observed(python, 'cancel');
    expect(out.held).toBe(true);
    expect(of(out, out.ids[0])).toEqual([FLOW[0], { point: 'attempt_ended', epoch: 1, outcome: 'cancelled' }]);
    expect(out.effects).toEqual([]);
    expect(out.states[out.ids[0] ?? '']).toBe('cancelled');
  });

  // Conformance round 9 (cancel/forced-one-lease-after-request): an acknowledge_cancel answered
  // lease_lost ends the attempt lease_lost, as any call answered so does; at 3cc547d it said aborted,
  // which reads as the runner itself failing.
  test('a cancellation whose acknowledge_cancel is answered lease_lost ends the attempt lease_lost, not aborted', { timeout: 120_000 }, async ({ python }) => {
    const out = await observed(python, 'cancel_lost');
    expect(out.held).toBe(true);
    expect(of(out, out.ids[0])).toEqual([FLOW[0], { point: 'attempt_ended', epoch: 1, outcome: 'lease_lost' }]);
    expect(out.effects).toEqual([]);
  });

  test('a stop aborts the signal: held before the completion, the attempt is released instead of completing', { timeout: 120_000 }, async ({ python }) => {
    const out = await observed(python, 'stop');
    expect(out.held).toBe(true);
    const second = of(out, out.ids[0]).filter((e) => e.epoch === 2);
    expect(second).toEqual([FLOW[7], FLOW[8], { point: 'attempt_ended', epoch: 2, outcome: 'released' }]);
  });

  test('an observer that raises is the test\'s error: logged, and the attempt stops as at a shutdown, released', { timeout: 120_000 }, async ({ python }) => {
    const out = await observed(python, 'raises');
    expect(of(out, out.ids[0]).filter((e) => e.epoch === 1)).toEqual([FLOW[0], { point: 'attempt_ended', epoch: 1, outcome: 'released' }]);
    expect(out.effects.filter((e) => e.endsWith('@1'))).toEqual([]);
  });
});
