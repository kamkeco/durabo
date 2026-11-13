// Tasks the TypeScript SDK's e2e tests run. Side effects are recorded in the e2e ledger (e2e.fx,
// the `fx` fixture), each on its own connection to FX_URL, the way a call to an external API
// lands, so tests count executions exactly. An effect is named `<task_id>/<step>`, with the phase
// `done` (or `start`, `end`, `cancelled`) and the epoch as its attempt.

import { writeFileSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';
import { types } from 'node:util';

import pg from 'pg';

import { connect, ConsoleLogger, type Context, NonRetryableError, registerError, rethrowControlFlow, StepError } from '../../../sdk/typescript/src/index.ts';
import { type SpinSpec, spinningWrite } from './spin.ts';

// E2E_APP_SPIN_LOG={"match": text, "ms": n, "marker": path} gives the app (connect's `logger`, which
// a worker without a logger of its own uses too) a ConsoleLogger whose write runs spinThenLate on the
// first record containing `match`.
const appSpin = process.env.E2E_APP_SPIN_LOG;

export const app = connect(appSpin ? { logger: new ConsoleLogger({ write: spinningWrite(JSON.parse(appSpin) as SpinSpec) }) } : {});

const FX_URL = process.env.FX_URL ?? app.url;
const fxPool = new pg.Pool({ connectionString: FX_URL, max: 4, application_name: 'ripresa-ts-fx' });
fxPool.on('error', () => undefined);

export async function closeFx(): Promise<void> {
  await fxPool.end();
}

/**
 * Records `<task_id>/<step>` in `phase`; returns how often the task has recorded it. Fenced effects
 * first check the lease by the local deadline (ctx.ensureLease()), the way production code should
 * guard an external call.
 */
export async function fx(ctx: Context, step: string, phase = 'done', options: { fenced?: boolean; detail?: unknown } = {}): Promise<number> {
  if (options.fenced !== false) ctx.ensureLease();
  const effect = `${ctx.taskId}/${step}`;
  await fxPool.query('select e2e.fx_record($1, $2, $3, $4, $5, $6::jsonb)', [
    effect, phase, ctx.taskId, ctx.epoch, process.pid, JSON.stringify(options.detail ?? null),
  ]);
  const { rows } = await fxPool.query<{ n: number }>('select count(*)::int as n from e2e.fx where effect = $1 and phase = $2', [effect, phase]);
  return rows[0]?.n ?? 0;
}

/** A slice of a slow step that doesn't yield: `blocking` sleeps the thread, `busy` spins the CPU. */
function work(body: string, ms: number): void {
  if (body === 'blocking') {
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
  } else {
    const end = performance.now() + ms;
    while (performance.now() < end) {
      // spin
    }
  }
}

interface Slow {
  readonly stepMs: number;
  readonly body?: 'async' | 'blocking' | 'busy';
  readonly recordCancel?: boolean;
}

/** s1, then a slow s2 (awaiting a timer, blocking the event loop, or spinning), then an unstepped s3. */
export const slow = app.task<Slow, { ok: boolean; epoch: number }>('slow', { queue: 'fencing' }, async (ctx, p) => {
  await ctx.step('s1', () => fx(ctx, 's1'));
  await ctx.step('s2', async ({ signal }) => {
    await fx(ctx, 's2', 'start');
    const body = p.body ?? 'async';
    try {
      if (body === 'async') {
        const started = Date.now();
        while (Date.now() - started < p.stepMs) await delay(100, undefined, { signal });
      } else {
        work(body, p.stepMs); // the whole step without yielding once
      }
    } catch (err) {
      if (p.recordCancel) await fx(ctx, 's2', 'cancelled', { fenced: false });
      throw err;
    }
    await fx(ctx, 's2', 'end');
    return 2;
  });
  await fx(ctx, 's3');
  return { ok: true, epoch: ctx.epoch };
});

/** User code that catches around a durable sleep: swallowing it, converting it, or returning. */
export const swallow = app.task<{ ms?: number; mode?: 'swallow' | 'convert' | 'return' }, string>('swallow', { queue: 'flow' }, async (ctx, p) => {
  await ctx.step('t0', () => fx(ctx, 't0'));
  try {
    await ctx.sleep(p.ms ?? 1500);
  } catch (err) {
    await fx(ctx, 'caught', 'done', { fenced: false, detail: { name: (err as Error).name } });
    if (p.mode === 'convert') throw new Error('a suspension turned into an error');
    if (p.mode === 'return') return 'returned early';
  }
  try {
    await ctx.step('after', () => fx(ctx, 'after'));
  } catch (err) {
    await fx(ctx, 'caught-after', 'done', { fenced: false, detail: { name: (err as Error).name } });
  }
  return 'done';
});

/** Code that changed between attempts: the replay meets step b where the history has a. */
export const diverge = app.task<{ ms?: number; secret?: string }, string>('diverge', { queue: 'flow' }, async (ctx, p) => {
  await ctx.step(ctx.epoch === 1 ? 'a' : 'b', () => (p.secret === undefined ? 1 : { secret: p.secret }));
  await ctx.sleep(p.ms ?? 200);
  return 'unreachable after the change';
});

/** Epoch 1 runs `steps` steps and sleeps; a later attempt replays only `replay` of them and returns. */
export const skip = app.task<{ steps: number; replay: number }, string>('skip', { queue: 'flow' }, async (ctx, p) => {
  const steps = ctx.epoch === 1 ? p.steps : p.replay;
  for (let i = 0; i < steps; i += 1) await ctx.step(`s${i}`, () => i);
  if (ctx.epoch === 1) await ctx.sleep(100);
  return 'returned early';
});

/** The same step name three times, with a replay in the middle: 1, 2, 3 and distinct keys. */
export const repeat = app.task<{ ms?: number }, number[]>('repeat', { queue: 'flow' }, async (ctx, p) => {
  const x = (): Promise<number> => ctx.step('x', () => fx(ctx, 'x', 'done', { detail: ctx.idempotencyKey('x') }));
  const values = [await x(), await x()];
  await ctx.sleep(p.ms ?? 300);
  values.push(await x());
  return values;
});

/**
 * Absurd's occurrence-suffix collision (research/astra-report.md:39, A16): steps named literally x,
 * x and x#2, returning 1, 2 and 3, with a sleep (so a replay) before x#2. A scheme that names the
 * second x "x#2" hands the third step the second one's 2.
 */
export const suffix = app.task<{ ms?: number }, number[]>('suffix', { queue: 'flow' }, async (ctx, p) => {
  const step = (name: string, value: number): Promise<number> =>
    ctx.step(name, async () => {
      await fx(ctx, name, 'done', { detail: ctx.idempotencyKey(name) });
      return value;
    });
  const values = [await step('x', 1), await step('x', 2)];
  await ctx.sleep(p.ms ?? 300);
  values.push(await step('x#2', 3));
  return values;
});

/** A step that fails twice before it works, and one that always outlives its timeout. */
export const retrying = app.task<Record<string, never>, { flaky: number; timedOut: boolean }>('retrying', { queue: 'flow' }, async (ctx) => {
  const flaky = await ctx.step('flaky', async () => {
    const n = await fx(ctx, 'flaky');
    if (n < 3) throw new Error(`attempt ${n} failed`);
    return n;
  }, { retry: { maxAttempts: 3, delayMs: 100 } });
  let timedOut = false;
  try {
    await ctx.step('hangs', async ({ signal }) => {
      await fx(ctx, 'hangs', 'start');
      await delay(5_000, undefined, { signal });
      return 0;
    }, { retry: { maxAttempts: 2, delayMs: 0 }, timeoutMs: 300 });
  } catch (err) {
    rethrowControlFlow(err);
    timedOut = true;
  }
  return { flaky, timedOut };
});

class PaymentDeclined extends Error {
  override name = 'PaymentDeclined';
  readonly code: string;
  constructor(message: string, code: string) {
    super(message);
    this.code = code;
  }
}
registerError(PaymentDeclined);

class Unregistered extends Error {
  override name = 'Unregistered';
  retryIn = 5;
}

/** Step failures the handler catches and moves past: a replay must throw the same errors again. */
export const caught = app.task<{ ms?: number }, { x: string; z: unknown }>('caught', { queue: 'flow' }, async (ctx, p) => {
  let x: string;
  try {
    x = await ctx.step('x', async () => {
      const n = await fx(ctx, 'x');
      if (n === 1) throw new PaymentDeclined('card declined', 'R01');
      return 'success';
    });
  } catch (err) {
    rethrowControlFlow(err);
    x = err instanceof PaymentDeclined ? `declined:${err.code}` : `other:${String(err)}`;
  }
  let z: unknown = null;
  try {
    await ctx.step('z', () => {
      throw new Unregistered('nope');
    });
  } catch (err) {
    rethrowControlFlow(err);
    const e = err as StepError;
    z = { name: e.name, message: e.message, type: e.type, isStepError: e instanceof StepError, isUnregistered: e instanceof Unregistered };
  }
  await fx(ctx, 'seen', 'done', { fenced: false, detail: { x, z } });
  await ctx.sleep(p.ms ?? 200);
  await ctx.step('y', () => fx(ctx, 'y'));
  return { x, z };
});

class Gone extends Error {
  override name = 'Gone';
}
if (process.env.E2E_REGISTER_GONE === '1') registerError(Gone);

/** A caught failure of a class only some workers register: a replay elsewhere can't rebuild it. */
export const gone = app.task<{ ms?: number }, string>('gone', { queue: 'flow' }, async (ctx, p) => {
  try {
    await ctx.step('fails', () => {
      throw new Gone('gone');
    });
  } catch (err) {
    rethrowControlFlow(err);
  }
  await ctx.sleep(p.ms ?? 300);
  return 'replayed';
});

/** What a handler can observe of a step failure. */
function look(err: unknown, depth = 0): unknown {
  if (typeof err !== 'object' || err === null) return { typeof: typeof err, value: err ?? null };
  const e = err as Error & { code?: unknown; errors?: unknown[]; type?: unknown };
  return {
    class: e.constructor.name,
    name: e.name,
    message: e.message,
    type: e.type ?? null,
    code: e.code ?? null,
    errors: Array.isArray(e.errors) && depth < 3 ? e.errors.map((x) => look(x, depth + 1)) : null,
    cause: e.cause === undefined || depth >= 3 ? null : look(e.cause, depth + 1),
    keys: Object.keys(e),
    stepError: e instanceof StepError,
  };
}

/** Step failures of every kind, caught: the handler records what it saw, on each run. */
export const thrown = app.task<Record<string, never>, unknown[]>('thrown', { queue: 'flow' }, async (ctx) => {
  const cases: Array<[string, () => unknown]> = [
    ['primitive', () => { throw 42; }],
    ['text', () => { throw 'plain text'; }],
    ['nothing', () => { throw null; }],
    ['aggregate', () => { throw new AggregateError([new TypeError('t'), 7], 'many', { cause: new PaymentDeclined('declined', 'R05') }); }],
    ['cause', () => { throw new RangeError('out', { cause: 17 }); }],
    ['unregistered', () => { throw new Unregistered('nope'); }],
    ['symbol', () => { throw Symbol('s'); }],
    ['dated', () => { throw Object.assign(new Error('when'), { at: new Date(0) }); }],
  ];
  const seen: unknown[] = [];
  for (const [name, fn] of cases) {
    try {
      await ctx.step(name, fn);
    } catch (err) {
      rethrowControlFlow(err);
      seen.push(look(err));
    }
  }
  // A value comes back as jsonb stores it on the first run too, key order included.
  seen.push({ keys: Object.keys(await ctx.step('order', () => ({ name: 1, b: 2, aa: 3 }))) });
  await fx(ctx, 'seen', 'done', { fenced: false, detail: seen });
  await ctx.sleep(100);
  return seen;
});

/** Records an effect first thing, unguarded, the way a call to an external system would. */
export const record = app.task<Record<string, never>, string>('record', { queue: 'late' }, async (ctx) => {
  await fx(ctx, 'ran', 'done', { fenced: false });
  return 'ran';
});

/** Ignores its AbortSignal: records unguarded ticks forever (the first attempt), or spins the CPU. */
export const stubborn = app.task<{ spinMs?: number }, string>('stubborn', { queue: 'stuck' }, async (ctx, p) => {
  await fx(ctx, 'start', 'done', { fenced: false });
  if (ctx.epoch > 1) return 'done';
  if (p.spinMs !== undefined) {
    work('busy', p.spinMs);
    await fx(ctx, 'end', 'done', { fenced: false });
    return 'spun';
  }
  for (;;) {
    await fx(ctx, 'tick', 'done', { fenced: false });
    await delay(100);
  }
});

/**
 * A step that times out after 50 ms while its function never settles and ignores its signal (epoch
 * 1); the handler catches the timeout and returns 1 (with `sleep`, after a sleep of 10 ms). Later
 * attempts' functions return at once.
 */
export const timeoutZombie = app.task<{ sleep?: boolean }, number>('timeout_zombie', { queue: 'stuck' }, async (ctx, p) => {
  try {
    await ctx.step('hangs', async () => {
      await fx(ctx, 'hangs', 'start', { fenced: false });
      if (ctx.epoch === 1) await new Promise(() => undefined);
      return 0;
    }, { timeoutMs: ctx.epoch === 1 ? 50 : 30_000 }); // later epochs return at once, however loaded the machine
  } catch (err) {
    rethrowControlFlow(err);
    await fx(ctx, 'caught', 'done', { fenced: false, detail: (err as Error).name });
  }
  if (p.sleep === true) await ctx.sleep(10);
  return 1;
});

/**
 * A step whose first attempt times out after 1 s while its function never settles (epoch 1); the
 * retry succeeds and the handler goes on with a 12 s step, renewed as usual. Later epochs are quick.
 * Only attempt 1 times out: attempt 2 takes 200 ms before its ledger write, as on a loaded machine,
 * and has the rest of the second (re-review 6: with 50 ms, a slow write timed attempt 2 out too).
 */
export const timeoutRetry = app.task<Record<string, never>, string>('timeout_retry', { queue: 'stuck' }, async (ctx) => {
  await ctx.step('hangs', async ({ attempt }) => {
    if (attempt === 2) await delay(200);
    await fx(ctx, 'hangs', `start${attempt}`, { fenced: false });
    if (ctx.epoch === 1 && attempt === 1) await new Promise(() => undefined);
    return attempt;
  }, { timeoutMs: 1_000, retry: { maxAttempts: 2, delayMs: 0 } });
  await ctx.step('busy', async ({ signal }) => {
    await fx(ctx, 'busy', 'start', { fenced: false });
    await delay(ctx.epoch === 1 ? 12_000 : 10, undefined, { signal });
    return 1;
  });
  return 'done';
});

/**
 * Catches the suspension of ctx.sleep and runs on, unfenced, for `ms`, recording a tick every
 * 100 ms (epoch 1); on later attempts the sleep is over and the handler returns.
 */
export const sleepless = app.task<{ ms: number }, string>('sleepless', { queue: 'stuck' }, async (ctx, p) => {
  try {
    await ctx.sleep(100);
  } catch (err) {
    if (ctx.epoch > 1) throw err;
    await fx(ctx, 'caught', 'done', { fenced: false, detail: (err as Error).name });
    const end = Date.now() + p.ms;
    while (Date.now() < end) {
      await fx(ctx, 'tick', 'done', { fenced: false });
      await delay(100);
    }
    await fx(ctx, 'end', 'done', { fenced: false });
  }
  return 'woke';
});

/** A step whose function ignores its signal (epoch 1); a later attempt records the takeover. */
export const escaped = app.task<{ waitMs?: number }, string>('escaped', { queue: 'stuck' }, async (ctx, p) => {
  if (ctx.epoch > 1) {
    await fx(ctx, 'takeover', 'done', { fenced: false });
    return 'taken over';
  }
  return ctx.step('work', async () => {
    await fx(ctx, 'start', 'done', { fenced: false });
    await delay(p.waitMs ?? 20_000); // no signal: runs on after an abort
    await fx(ctx, 'stale', 'done', { fenced: false });
    return 'stale';
  });
});

/** Promise.all rejects once step a fails (epoch 1), while step b still runs. */
export const straggler = app.task<{ ms: number }, string[]>('straggler', { queue: 'flow' }, async (ctx, p) => {
  return Promise.all([
    ctx.step('a', async () => {
      await fx(ctx, 'a', 'done', { fenced: false });
      if (ctx.epoch === 1) throw new Error('a failed');
      return 'a';
    }),
    ctx.step('b', async () => {
      await fx(ctx, 'b', 'start', { fenced: false });
      await delay(p.ms);
      await fx(ctx, 'b', 'end', { fenced: false });
      return 'b';
    }),
  ]);
});

/** A step still running when the handler sleeps (the sleep waits for it): awaited (and caught) after the sleep, or never. */
export const leftBehind = app.task<{ awaitIt?: boolean }, string>('left_behind', { queue: 'flow' }, async (ctx, p) => {
  const work = ctx.step('long', async () => {
    await fx(ctx, 'long', 'start', { fenced: false });
    await delay(350);
    throw new Error('late');
  });
  await ctx.sleep(100);
  if (p.awaitIt) {
    try {
      await work;
    } catch (err) {
      rethrowControlFlow(err);
      return 'caught';
    }
  }
  return 'done';
});

/**
 * Survives a step's failure, then fails, or with `wait` waits on its signal for 10 s, with no durable
 * call in between (epoch 1); later attempts return what the step threw.
 */
export const surviveThenFail = app.task<{ wait?: boolean }, string>('survive_then_fail', { queue: 'flow' }, async (ctx, p) => {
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
  if (ctx.epoch === 1) {
    await fx(ctx, 'survived', 'done', { fenced: false });
    if (p.wait === true) await delay(10_000, undefined, { signal: ctx.signal });
    throw new Error('the handler failed');
  }
  return seen;
});

/**
 * Step failures JSON can't carry exactly (a -0, an array element that's a getter, an object held by
 * two properties; re-review R3-1: an entry of an AggregateError's errors that's a getter, an object
 * held by the error and by its cause; re-review R4-1: an errors list held by a property of the
 * error, by its cause's errors, or by a property of its cause met first) and a plain Error, each
 * caught; each run records what the handler saw, then sleeps.
 */
export const failureShapes = app.task<Record<string, never>, unknown[]>('failure_shapes', { queue: 'flow' }, async (ctx) => {
  const shared = { k: 1 };
  const makers: Array<() => unknown> = [
    () => new Error('plain'),
    () => Object.assign(new Error('negative zero'), { n: -0 }),
    () => {
      const list = [0];
      let reads = 0;
      Object.defineProperty(list, 0, { get: () => (reads += 1), enumerable: true });
      return Object.assign(new Error('array getter'), { list });
    },
    () => Object.assign(new Error('aliases'), { a: shared, b: shared }),
    () => {
      const aggregate = new AggregateError([0], 'aggregate getter');
      let reads = 0;
      Object.defineProperty(aggregate.errors, 0, { get: () => (reads += 1), enumerable: true, configurable: true });
      return aggregate;
    },
    () => {
      const both = { n: 1 };
      return Object.assign(new Error('shared with its cause', { cause: Object.assign(new Error('cause'), { details: both }) }), { details: both });
    },
      () => {
      const e = new AggregateError([1, 2], 'shared errors list');
      return Object.assign(e, { details: e.errors });
    },
    () => {
      const cause = new AggregateError([1], 'cause');
      const e = new AggregateError([], 'errors list shared with its cause', { cause });
      Object.defineProperty(e, 'errors', { value: cause.errors, writable: true, configurable: true, enumerable: false });
      return e;
    },
    () => {
      // The cause comes before errors among the error's keys: the list is met first as a property.
      const list = [3];
      const e = new AggregateError([], 'errors list held by its cause', { cause: Object.assign(new Error('cause'), { details: list }) });
      Object.defineProperty(e, 'errors', { value: list, writable: true, configurable: true, enumerable: false });
      return e;
    },
  ];
  const seen: unknown[] = [];
  for (const [i, make] of makers.entries()) {
    try {
      await ctx.step(`f${i}`, () => {
        throw make();
      });
    } catch (err) {
      rethrowControlFlow(err);
      const e = err as Error & { n?: number; list?: unknown; a?: unknown; b?: unknown; errors?: unknown[]; details?: unknown };
      const shape: Record<string, unknown> = { name: e.name, message: e.message, native: types.isNativeError(e), negativeZero: Object.is(e.n, -0), hasList: e.list !== undefined, alias: e.a === undefined ? null : e.a === e.b };
      if (e.errors !== undefined) shape.firstError = e.errors[0];
      if (e.details !== undefined) shape.sharedWithCause = (e.cause as { details?: unknown } | undefined)?.details === e.details;
      const cause = e.cause as { errors?: unknown; details?: unknown } | undefined;
      if (e.errors !== undefined) shape.listShared = e.errors === e.details || e.errors === cause?.errors || e.errors === cause?.details;
      seen.push(shape);
    }
  }
  await fx(ctx, 'seen', 'done', { fenced: false, detail: seen });
  await ctx.sleep(100);
  return seen;
});

/** A step function that tries durable calls of its own: it returns how each was refused. */
export const nested = app.task<Record<string, never>, string[]>('nested', { queue: 'flow' }, async (ctx) => {
  return ctx.step('outer', async () => {
    const told: string[] = [];
    for (const call of [() => ctx.step('inner', () => 1), () => ctx.sleep(10), () => ctx.sleepUntil(new Date())]) {
      try {
        await call();
        told.push('ran');
      } catch (err) {
        told.push(`${(err as Error).name}: ${(err as Error).message}`);
      }
    }
    return told;
  });
});

/** A durable sleep of `ms`, then a return. */
export const nap = app.task<{ ms: number }, string>('nap', { queue: 'flow' }, async (ctx, p) => {
  await ctx.sleep(p.ms);
  return 'awake';
});

/** A step value whose keys jsonb reorders: each run records the key order it saw, then sleeps once. */
export const keyOrder = app.task<Record<string, never>, string[]>('key_order', { queue: 'flow' }, async (ctx) => {
  const value = await ctx.step('obj', () => ({ name: 'x', b: 1, aa: 2 }));
  await fx(ctx, 'keys', 'done', { fenced: false, detail: Object.keys(value) });
  await ctx.sleep(100);
  return Object.keys(value);
});

/** Promise.race of a slow and a fast step, then a sleep. */
export const race = app.task<Record<string, never>, string>('race', { queue: 'flow' }, async (ctx) => {
  await Promise.race([
    ctx.step('slow', async () => {
      await delay(650);
      await fx(ctx, 'slow', 'done', { fenced: false });
      return 1;
    }),
    ctx.step('fast', async () => {
      await fx(ctx, 'fast', 'done', { fenced: false });
      return 2;
    }),
  ]);
  await ctx.sleep(150);
  return 'raced';
});

/**
 * ctx.race of a slow and a fast step (which can fail), then a sleep once both have settled (a sleep
 * would wait for steps still running). Each run records what the race gave it. On the replay both steps
 * resolve at once, slow first; `shrink` passes only slow then.
 */
export const ctxRace = app.task<{ failFast?: boolean; shrink?: boolean }, unknown>('ctx_race', { queue: 'flow' }, async (ctx, p) => {
  const calls = [
    ctx.step('slow', async () => {
      await delay(600);
      await fx(ctx, 'slow', 'done', { fenced: false });
      return 1;
    }),
    ctx.step('fast', async () => {
      await fx(ctx, 'fast', 'done', { fenced: false });
      if (p.failFast) throw new TypeError('fast failed');
      return 2;
    }),
  ];
  let seen: unknown;
  try {
    seen = await ctx.race(p.shrink === true && ctx.epoch > 1 ? calls.slice(0, 1) : calls);
  } catch (err) {
    rethrowControlFlow(err);
    seen = `${(err as Error).name}: ${(err as Error).message}`;
  }
  await fx(ctx, 'seen', 'done', { fenced: false, detail: seen });
  await Promise.allSettled(calls);
  await ctx.sleep(150);
  return seen;
});

/** What ctx.race and ctx.step refuse, each before taking a seq: the step after them gets seq 0. */
export const raceRefusals = app.task<Record<string, never>, string[]>('race_refusals', { queue: 'flow' }, async (ctx) => {
  const refused: string[] = [];
  const tryIt = async (call: () => Promise<unknown>): Promise<void> => {
    try {
      await call();
      refused.push('accepted');
    } catch (err) {
      rethrowControlFlow(err);
      refused.push(`${(err as Error).name}: ${(err as Error).message}`);
    }
  };
  await tryIt(() => ctx.step('ripresa:mine', () => 1));
  await tryIt(() => ctx.race([]));
  await tryIt(() => ctx.race([Promise.resolve(1)]));
  await tryIt(() => ctx.race('not an array' as unknown as []));
  await tryIt(() => ctx.step('outer', () => ctx.race([ctx.step('inner', () => 1)])));
  const twice = ctx.step('twice', () => 2);
  await tryIt(() => ctx.race([twice, twice]));
  await twice;
  await ctx.step('after', () => 'after');
  return refused;
});

/** After a caught failure, two steps started together, then a sleep: the replay meets them at the same seqs. */
export const together = app.task<Record<string, never>, number[]>('together', { queue: 'flow' }, async (ctx) => {
  try {
    await ctx.step('bad', () => {
      throw new Error('bad');
    });
  } catch (err) {
    rethrowControlFlow(err);
  }
  const values = await Promise.all([ctx.step('first', () => 1), ctx.step('second', () => 2)]);
  await ctx.sleep(100);
  return values;
});

/** Two steps fail together on the first run (allSettled); the replay must see both failures again. */
export const settled = app.task<Record<string, never>, string[]>('settled', { queue: 'flow' }, async (ctx) => {
  const results = await Promise.allSettled(['a', 'b'].map((n) => ctx.step(n, async () => {
    await fx(ctx, n);
    if (ctx.epoch === 1) throw new Error(`${n} failed`);
    return 'ran again';
  })));
  const statuses = results.map((r) => r.status);
  await ctx.step('after', () => statuses);
  await ctx.sleep(100);
  return statuses;
});

/** More checkpoints than a page, so the replay prefetches several pages. */
export const manySteps = app.task<{ n: number }, { total: number; last: number }>('many_steps', { queue: 'flow' }, async (ctx, p) => {
  let total = 0;
  for (let i = 0; i < p.n; i += 1) total += await ctx.step(`s${i}`, async () => (await fx(ctx, 's')) * 0 + i);
  await ctx.sleep(200);
  const last = await ctx.step('last', () => fx(ctx, 'last'));
  return { total, last };
});

/** Sleeps until an absolute time, given as ISO 8601 text with an offset. */
export const until = app.task<{ at: string }, string>('until', { queue: 'flow' }, async (ctx, p) => {
  await ctx.step('before', () => fx(ctx, 'before'));
  await ctx.sleepUntil(p.at);
  await ctx.step('after', () => fx(ctx, 'after'));
  return 'woke';
});

/** Records start and end around a wait; after a release (epoch > 1) it waits `thenMs`. */
export const hold = app.task<{ ms: number; thenMs?: number; name?: string }, string>('hold', { queue: 'slots' }, async (ctx, p) => {
  const name = p.name ?? 'hold';
  await fx(ctx, name, 'start');
  await delay(ctx.epoch === 1 ? p.ms : (p.thenMs ?? p.ms), undefined, { signal: ctx.signal });
  await fx(ctx, name, 'end');
  return 'held';
});

/** Waits in a step until cancelled; records the abort. */
export const cancellable = app.task<Record<string, never>, string>('cancellable', { queue: 'basic' }, async (ctx) => {
  await ctx.step('s1', () => fx(ctx, 's1'));
  await ctx.step('wait', async ({ signal }) => {
    await fx(ctx, 'wait', 'start');
    try {
      await delay(60_000, undefined, { signal });
    } catch (err) {
      await fx(ctx, 'wait', 'cancelled', { fenced: false, detail: { reason: String((signal.reason as Error | undefined)?.name) } });
      throw err;
    }
    return 0;
  });
  return 'not cancelled';
});

export const add = app.task<{ a: number; b: number }, { sum: number }>('add', { queue: 'basic' }, async (ctx, p) => {
  const sum = await ctx.step('add', () => p.a + p.b);
  return { sum };
});

/** A step that always fails, and the failure propagates out of the handler. */
export const fails = app.task<{ nonRetryable?: boolean }, never>('fails', { queue: 'basic', maxAttempts: 2, retry: { kind: 'fixed', delayMs: 0 } }, async (ctx, p) => {
  return ctx.step('charge', async () => {
    await fx(ctx, 'fails');
    if (p.nonRetryable) throw new NonRetryableError('this payload can never work');
    throw new Error('boom');
  });
});

function throwLoudly(secret: string): never {
  throw new RangeError(`loud failure ${'x'.repeat(5_000)} end`, { cause: new Error(`cause ${secret}`) });
}

/** Returns at once: a start and nothing else, for the rate limits' utilization (tests/sdk-typescript/rates.e2e.ts). */
export const quick = app.task<Record<string, never>, string>('quick', { queue: 'rated' }, async () => 'ok');


/**
 * Fails for good with a 5,000-character message from a named function, or with a database error
 * whose DETAIL, HINT and statement quote the payload's secret; succeeds otherwise, returning it.
 */
export const loud = app.task<{ secret: string; db?: boolean; succeed?: boolean }, string>('loud', { queue: 'basic' }, async (_ctx, p) => {
  if (p.succeed === true) return `result ${p.secret}`;
  if (p.db === true) {
    await fxPool.query(`do $$ begin raise exception 'loud database failure' using detail = 'detail ${p.secret}', hint = 'hint ${p.secret}'; end $$`);
  }
  throwLoudly(p.secret);
});

class Unlisted extends NonRetryableError {
  override name = 'Unlisted';
}

/**
 * A step failing with a NonRetryableError a replay can't rebuild (an unregistered subclass, or one
 * with a Date property): the handler gets a StepError and lets it propagate.
 */
export const unlisted = app.task<{ date?: boolean }, never>('unlisted', { queue: 'basic' }, async (ctx, p) => {
  return ctx.step('pay', async () => {
    await fx(ctx, 'pay');
    if (p.date === true) throw Object.assign(new NonRetryableError('declined'), { at: new Date(0) });
    throw new Unlisted('declined');
  });
});

/** A payload codec whose decode writes `marker` (a file), then spins the CPU for `ms` without yielding. */
export const slowDecode = app.task<{ ms: number; marker: string }, string>('slow_decode', {
  queue: 'stuck',
  codec: {
    encode: (value) => value,
    decode: (json) => {
      const p = json as { ms: number; marker: string };
      writeFileSync(p.marker, 'decoding');
      work('busy', p.ms);
      return p;
    },
  },
}, async (ctx) => {
  await fx(ctx, 'handler', 'done', { fenced: false });
  return 'decoded';
});

/** An error report the engine would refuse as it is: NUL characters and far more than 64 KiB. */
export const badError = app.task<Record<string, never>, never>('bad_error', { queue: 'basic' }, async () => {
  throw new NonRetryableError(`nul\u0000here ${'😀'.repeat(40_000)}`);
});

/** Throws an error whose getter for `property` throws, or a Proxy whose every trap throws. */
export const hostile = app.task<{ property: string }, never>('hostile', { queue: 'basic' }, async (_ctx, p) => {
  const blowUp = (): never => {
    throw new Error('trap');
  };
  if (p.property === 'proxy') {
    throw new Proxy(new Error('proxied'), { get: blowUp, getPrototypeOf: blowUp, ownKeys: blowUp, getOwnPropertyDescriptor: blowUp, has: blowUp });
  }
  const err = new Error('hostile');
  Object.defineProperty(err, p.property, {
    get() {
      throw new Error('getter blew up');
    },
  });
  throw err;
});

/** A result over the value profile's 1 MiB: the task fails, without retry. */
export const hugeResult = app.task<Record<string, never>, string>('huge_result', { queue: 'basic' }, async () => 'x'.repeat(1_100_000));
