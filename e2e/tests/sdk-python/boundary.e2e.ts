// The testing observer, boundary(point, info, signal) (Python round 12, item 7; conformance's
// runner-protocol.md, "The SDK testing observer"): awaited at fixed points on an attempt's own path,
// with info that names the attempt and the operation and never a value; its signal aborts on a lost
// lease, a cancellation and a stop, ending the hold, and the SDK then carries on with its stop
// handling, never with the operation that came next. e2e/workers/python/boundary.py records every
// point. At f9ba44e there was no observer: Worker took no boundary.

import type { FxEntry } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import { enqueue, taskEffects, taskRow, waitForEffect } from './support.ts';

const EXIT_STUCK_HANDLER = 70;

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

const of = (out: Pick<Out, 'events'>, id: string | undefined): Omit<Event, 'task_id'>[] =>
  out.events.filter((e) => e.task_id === id).map(({ task_id: _id, ...rest }) => rest);

/** What the observer of attempt 1 did itself, and the task it started: boundary.py's stubborn ticks. */
const observerWork = (effects: FxEntry[], id: string): FxEntry[] =>
  effects.filter((e) => e.attempt === 1 && (e.effect === `${id}/observer` || e.effect === `${id}/child`));

/** The lease's expiry on the database's clock, as boundary.py read it once the hold began (ms). */
function leaseExpiry(effects: FxEntry[], id: string): number {
  const lease = effects.find((e) => e.effect === `${id}/lease`);
  expect(lease, 'the lease entry').toBeDefined();
  return (lease?.detail as { expires_ms: number }).expires_ms;
}

function pointEntry(effects: FxEntry[], id: string, point: string, epoch: number): FxEntry {
  const entry = effects.find((e) => e.effect === `${id}/point:${point}` && e.attempt === epoch);
  expect(entry, `${point} of attempt ${epoch}`).toBeDefined();
  return entry as FxEntry;
}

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

  // Astra's PY12-S1: at da65435 an exception raised while calling the observer, before it returned
  // an awaitable, escaped the hold and failed the task (failures 1, attempt_ended failed).
  test('a callable observer that raises before it returns an awaitable is the test\'s error too: released, nothing charged', { timeout: 120_000 }, async ({ db, python }) => {
    const out = await observed(python, 'sync_raises');
    expect(of(out, out.ids[0]).filter((e) => e.epoch === 1)).toEqual([FLOW[0], { point: 'attempt_ended', epoch: 1, outcome: 'released' }]);
    expect(out.effects.filter((e) => e.endsWith('@1'))).toEqual([]);
    expect(await taskRow(db, out.ids[0] ?? '')).toMatchObject({ failures: 0 });
  });

  // Astra's PY12-B1: at da65435 the observer ran untracked, and an aborted hold cancelled it without
  // waiting, so one that ignored its signal and swallowed its cancellation acted on past the lease and
  // beside the next attempt, while attempt_ended already said lease_lost. Now the observer, and what
  // it starts, is tracked work of the attempt, like its handler. boundary.py's stubborn observer, held
  // at after_claim with a 4 s lease, ignores both for 9 s, and so does a task it starts; the script
  // holds the task's row lock, so no renewal gets through.
  test("an observer that ignores its signal and swallows its cancellation is the attempt's work: the process ends at the local lease deadline, and nothing of it acts after the lease or beside the next attempt", { timeout: 120_000 }, async ({ db, fx, python }) => {
    const id = await enqueue(db, 'bnd_effect', 'bnd_effect', {});
    const a = await python.spawn('boundary.py', ['stubborn', 'exit', id], { name: 'worker-a' });
    await waitForEffect(fx, id, 'lease', { phase: 'expires', timeoutMs: 30_000 });
    const b = await python.spawn('boundary.py', ['takeover', id], { name: 'worker-b' });

    const exit = await a.waitForExit({ timeoutMs: 30_000 });
    expect(exit.code, a.output()).toBe(EXIT_STUCK_HANDLER);
    expect(a.output()).toContain(`task ${id} (epoch 1): user code of this attempt is still running at its local lease deadline`);
    expect((await b.waitForExit({ timeoutMs: 60_000 })).code, b.output()).toBe(0);

    const effects = await taskEffects(fx, id);
    const work = observerWork(effects, id);
    expect(new Set(work.map((e) => e.effect))).toEqual(new Set([`${id}/observer`, `${id}/child`]));
    expect(work.filter((e) => e.at.getTime() >= leaseExpiry(effects, id))).toEqual([]);
    const handler = effects.filter((e) => e.effect === `${id}/handler`);
    expect(handler.map((e) => `${e.attempt}@${e.pid}`)).toEqual([`2@${b.pid}`]);
    expect(work.filter((e) => e.at.getTime() >= Math.min(...handler.map((h) => h.at.getTime())))).toEqual([]);
    expect(await taskRow(db, id)).toMatchObject({ state: 'succeeded' });
  });

  test("with stuck_handler='warn', that observer runs on unguarded past the deadline, and its attempt ends only once it and its task have ended: nothing of it beside the next attempt", { timeout: 120_000 }, async ({ db, fx, python }) => {
    const id = await enqueue(db, 'bnd_effect', 'bnd_effect', {});
    const run = await python.run('boundary.py', ['stubborn', 'warn', id], { name: 'worker-a', timeoutMs: 90_000 });
    expect(run.code, run.process.output()).toBe(0);
    expect(run.process.output()).toContain(`task ${id} (epoch 1): user code of this attempt is still running at its local lease deadline`);
    expect(run.process.output()).toContain("stuck_handler='warn': it keeps running unguarded");
    const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as { events: Event[]; state: string };
    expect(out.state).toBe('succeeded');
    expect(of(out, id).filter((e) => e.epoch === 1)).toEqual([FLOW[0], { point: 'attempt_ended', epoch: 1, outcome: 'lease_lost' }]);

    const effects = await taskEffects(fx, id);
    const work = observerWork(effects, id);
    expect(new Set(work.map((e) => e.effect))).toEqual(new Set([`${id}/observer`, `${id}/child`]));
    expect(work.some((e) => e.at.getTime() >= leaseExpiry(effects, id))).toBe(true); // unguarded, as 'warn' says
    const ended = pointEntry(effects, id, 'attempt_ended', 1);
    expect(Math.max(...work.map((e) => e.id))).toBeLessThan(ended.id);
    const handler = effects.filter((e) => e.effect === `${id}/handler`);
    expect(handler.map((e) => e.attempt)).toEqual([2]);
    expect(ended.id).toBeLessThan(Math.min(...handler.map((e) => e.id)));
  });

  test('an observer that ends when cancelled, and the task it started, let the attempt end at once: a stop releases it, both cancelled first, long before its lease runs out', { timeout: 120_000 }, async ({ db, fx, python }) => {
    const id = await enqueue(db, 'bnd_effect', 'bnd_effect', {});
    const run = await python.run('boundary.py', ['polite', id], { timeoutMs: 90_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as { events: Event[]; state: string };
    expect(of(out, id)).toEqual([FLOW[0], { point: 'attempt_ended', epoch: 1, outcome: 'released' }]);

    const effects = await taskEffects(fx, id);
    const cancelled = effects.filter((e) => e.phase === 'cancelled');
    expect(cancelled.map((e) => e.effect).sort()).toEqual([`${id}/child`, `${id}/observer`]);
    const ended = pointEntry(effects, id, 'attempt_ended', 1);
    expect(Math.max(...cancelled.map((e) => e.id))).toBeLessThan(ended.id);
    // Its lease is 60 s: an attempt waiting for its deadline would end 57 s on.
    expect(ended.at.getTime()).toBeLessThan(leaseExpiry(effects, id) - 30_000);
    expect(effects.filter((e) => e.effect === `${id}/handler`)).toEqual([]);
    expect(await taskRow(db, id)).toMatchObject({ failures: 0 });
  });
});
