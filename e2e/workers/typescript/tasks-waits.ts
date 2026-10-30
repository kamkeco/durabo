// E06's tasks for the TypeScript SDK's e2e tests (waits, mailboxes and child workflows), on the app
// and ledger of tasks.ts. Parents run on queue `waits`, children on `kids`, so a test decides when
// children run by starting a worker for `kids`. worker.ts imports this file.

import { existsSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';

import { app, fx } from './tasks.ts';

import { type Child, type Context, NonRetryableError, rethrowControlFlow, TaskBoundError } from '../../../sdk/typescript/src/index.ts';

interface Kid {
  readonly n: number;
  /** Fails for good. */
  readonly fail?: boolean;
  /** Runs until this file exists (or its signal aborts). */
  readonly hold?: string;
}

/** A child: records `kid/done`, then returns n × 2 (or fails, or holds until `hold` exists). */
export const kid = app.task<Kid, number>('kid', { queue: 'kids' }, async (ctx, p) => {
  await fx(ctx, 'kid', 'start', { fenced: false });
  if (p.hold !== undefined) {
    while (!existsSync(p.hold)) await delay(20, undefined, { signal: ctx.signal });
  }
  if (p.fail === true) throw new NonRetryableError(`kid ${p.n} failed`);
  await fx(ctx, 'kid', 'done', { fenced: false, detail: p.n });
  return p.n * 2;
});

/** A child whose payload can't be decoded: quarantined by every worker that claims it. */
export const badKid = app.task<{ n: number }, number>('bad_kid', {
  queue: 'kids',
  codec: {
    encode: (value) => value,
    decode: () => {
      throw new Error('undecodable on purpose');
    },
  },
}, () => 0);

interface Fanout {
  readonly kids: readonly Kid[];
  readonly bad?: number;
  /** Spawn the undecodable kids before the others. */
  readonly badFirst?: boolean;
  /** After a timeout, wait for all of them again, without a timeout: returns `{ first, then }`. */
  readonly rewait?: boolean;
  readonly mode?: 'all' | 'first';
  readonly timeoutMs?: number;
  readonly cancelOnTimeout?: boolean;
  /** Return counts instead of every child's outcome. */
  readonly summary?: boolean;
}

/**
 * Records `before` in a step, spawns a kid per item (and `bad` undecodable ones after them), waits
 * for all or the first, records `after`, and returns the wait's outcome (or a summary of it).
 */
export const fanout = app.task<Fanout, unknown>('fanout', { queue: 'waits' }, async (ctx, p) => {
  await ctx.step('before', () => fx(ctx, 'before'));
  const children: Array<Child<number>> = [];
  const spawnBad = async (): Promise<void> => {
    for (let i = 0; i < (p.bad ?? 0); i += 1) children.push(await ctx.spawn(badKid, { n: i }));
  };
  if (p.badFirst === true) await spawnBad();
  for (const k of p.kids) children.push(await ctx.spawn(kid, k));
  if (p.badFirst !== true) await spawnBad();
  const options = { ...(p.cancelOnTimeout === undefined ? {} : { cancelOnTimeout: p.cancelOnTimeout }) };
  const outcome = p.mode === 'first'
    ? p.timeoutMs === undefined ? await ctx.waitFirst(children, options) : await ctx.waitFirst(children, { ...options, timeoutMs: p.timeoutMs })
    : p.timeoutMs === undefined ? await ctx.waitAll(children, options) : await ctx.waitAll(children, { ...options, timeoutMs: p.timeoutMs });
  if (p.rewait === true && outcome.outcome === 'timeout') return { first: outcome, then: await ctx.waitAll(children, { name: 'rewait' }) };
  await ctx.step('after', () => fx(ctx, 'after'));
  if (p.summary !== true || outcome.outcome === 'timeout' || !('children' in outcome)) return outcome;
  let sum = 0;
  const states: Record<string, number> = {};
  outcome.children.forEach((c, i) => {
    states[c.state] = (states[c.state] ?? 0) + 1;
    if (c.state === 'succeeded') sum += c.result;
    if (c.taskId !== children[i]?.taskId) throw new Error(`child ${i} is out of order`);
  });
  return { count: outcome.children.length, states, sum };
});

/**
 * Records `before`, waits for the file `go` if given (plain handler code: a test requests
 * cancellation meanwhile), receives on `topic` (with `timeoutMs` if given), records `after`, and
 * returns what it received.
 */
export const inbox = app.task<{ topic: string; timeoutMs?: number; go?: string }, unknown>('inbox', { queue: 'waits' }, async (ctx, p) => {
  await ctx.step('before', () => fx(ctx, 'before'));
  if (p.go !== undefined) while (!existsSync(p.go)) await delay(20);
  const received = p.timeoutMs === undefined ? await ctx.receive(p.topic) : await ctx.receive(p.topic, { timeoutMs: p.timeoutMs });
  await ctx.step('after', () => fx(ctx, 'after'));
  return received;
});

/** Sends `value` to `target` on `topic` as a durable operation, sleeps (a replay follows), returns what the send did. */
export const sender = app.task<{ target: string; topic: string; value: unknown }, unknown>('sender', { queue: 'waits' }, async (ctx, p) => {
  const sent = await ctx.send(p.target, p.topic, p.value);
  await fx(ctx, 'sent', 'done', { fenced: false, detail: sent });
  await ctx.sleep(10);
  return sent;
});

/**
 * Each run records `run<n>` in a step and takes one message on `inc`; until `upto` runs, it
 * continues as new with what it has seen so far. Returns every message it took, in order.
 */
export const counter = app.task<{ n: number; seen: number[]; upto: number }, unknown>('counter', { queue: 'waits' }, async (ctx, p) => {
  await ctx.step(`run${p.n}`, () => fx(ctx, `run${p.n}`));
  const message = await ctx.receive<number>('inc');
  const seen = [...p.seen, message.value];
  if (p.n + 1 < p.upto) await ctx.continueAsNew({ n: p.n + 1, seen, upto: p.upto });
  return { runs: p.n + 1, seen };
});

interface Again {
  readonly n: number;
  readonly keys: readonly string[];
  /** Runs in all. Default 3. */
  readonly upto?: number;
  /** Run 2's step waits for this file (a test kills the worker meanwhile). */
  readonly hold?: string;
}

/**
 * Review 7's `rv_again`: each run takes the step `charge`, which records its idempotency key (and
 * ctx.idempotencyKey's, and the run) as `charge/start` and returns it, receives with a timeout of 0
 * and spawns a kid, then continues as new until `upto` runs. Returns every run's key.
 */
export const again = app.task<Again, unknown>('again', { queue: 'waits' }, async (ctx, p) => {
  const key = await ctx.step('charge', async ({ idempotencyKey, signal }) => {
    await fx(ctx, 'charge', 'start', { fenced: false, detail: { run: ctx.run, key: idempotencyKey, ctx: ctx.idempotencyKey('charge') } });
    if (p.hold !== undefined && ctx.run === 2) while (!existsSync(p.hold)) await delay(20, undefined, { signal });
    return idempotencyKey;
  });
  const received = await ctx.receive('t', { timeoutMs: 0 });
  const child = await ctx.spawn(kid, { n: p.n });
  if (p.n + 1 < (p.upto ?? 3)) await ctx.continueAsNew({ ...p, n: p.n + 1, keys: [...p.keys, key] });
  return { keys: [...p.keys, key], run: ctx.run, received: received.outcome, created: child.created };
});

/** A step of `ms` that records `<name>/start` and `<name>/done`, and returns 1. */
function slowStep(ctx: Context, name: string, ms: number): Promise<number> {
  return ctx.step(name, async ({ signal }) => {
    await fx(ctx, name, 'start', { fenced: false });
    await delay(ms, undefined, { signal });
    await fx(ctx, name, 'done', { fenced: false });
    return 1;
  });
}

/** Review 7's `rv_concurrent`: a 300 ms step beside a receive with a timeout of 0, which resolves at once. */
export const rvConcurrent = app.task<Record<string, never>, unknown>('rv_concurrent', { queue: 'waits' }, async (ctx) => {
  const [s, r] = await Promise.all([slowStep(ctx, 'slow', 300), ctx.receive('none', { timeoutMs: 0 })]);
  return { s, r };
});

/** A 300 ms step beside a sleep, which suspends the run: the step finishes and is recorded first. */
export const sleepBeside = app.task<Record<string, never>, unknown>('sleep_beside', { queue: 'waits' }, async (ctx) => {
  const [s] = await Promise.all([slowStep(ctx, 'slow', 300), ctx.sleep(10)]);
  return s;
});

/**
 * A step made while a receive on `go` is in flight: it runs once the receive is answered, after the
 * replay if it suspends. A rejection of the step is recorded as `held/done`, with its name, and rethrown.
 */
export const heldStep = app.task<Record<string, never>, unknown>('held_step', { queue: 'waits' }, async (ctx) => {
  const [r, s] = await Promise.allSettled([ctx.receive<string>('go'), ctx.step('after', () => fx(ctx, 'after'))]);
  if (s.status === 'rejected') {
    await fx(ctx, 'held', 'done', { fenced: false, detail: (s.reason as Error).name });
    throw s.reason;
  }
  if (r.status === 'rejected') throw r.reason;
  return { r: r.value.value, s: s.value };
});

/** Two concurrent receives, on `a` then `b`: made one after the other, in seq order. */
export const twoReceives = app.task<Record<string, never>, unknown>('two_receives', { queue: 'waits' }, async (ctx) => {
  const [a, b] = await Promise.all([ctx.receive<string>('a'), ctx.receive<string>('b')]);
  return [a.value, b.value];
});

/** Spawns kids until a TaskBoundError (RP003), which it lets propagate: the task fails with it. */
export const boundFails = app.task<Record<string, never>, never>('bound_fails', { queue: 'waits' }, async (ctx) => {
  for (let i = 0; ; i += 1) await ctx.spawn(kid, { n: i });
});

/**
 * Run 1 spawns kids until a TaskBoundError (RP003), which leaves its seq without a record (no
 * durable call may follow it), then continues as new (rule 9 allows it); later runs return their
 * run and payload.
 */
export const spentContinue = app.task<{ n: number }, unknown>('spent_continue', { queue: 'waits' }, async (ctx, p) => {
  if (ctx.run > 1) return { run: ctx.run, n: p.n };
  try {
    for (let i = 0; ; i += 1) await ctx.spawn(kid, { n: i });
  } catch (err) {
    rethrowControlFlow(err);
    if (!(err instanceof TaskBoundError)) throw err;
  }
  return ctx.continueAsNew({ n: p.n + 1 });
});

/**
 * Spawns `n` kids; a TaskBoundError (RP003) is recorded as `bound`, and the durable call after it
 * as `next` (it throws: the spawn left its seq without a record). Returns how many it spawned.
 */
export const bounded = app.task<{ n: number }, number>('bounded', { queue: 'waits' }, async (ctx, p) => {
  let spawned = 0;
  try {
    for (; spawned < p.n; spawned += 1) await ctx.spawn(kid, { n: spawned });
  } catch (err) {
    rethrowControlFlow(err);
    await fx(ctx, 'bound', 'done', { fenced: false, detail: { name: (err as Error).name, bound: err instanceof TaskBoundError ? err.bound : null } });
    try {
      await ctx.step('next', () => 1);
    } catch (next) {
      rethrowControlFlow(next);
      await fx(ctx, 'next', 'done', { fenced: false, detail: (next as Error).message });
    }
  }
  return spawned;
});
