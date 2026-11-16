// Waiting without guessing: every wait has a deadline and says what it was waiting for.

/** Resolves after `ms`, or as soon as `signal` aborts. */
export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal?.aborted) return resolve();
    const done = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal?.addEventListener('abort', done, { once: true });
  });
}

export interface WaitOptions {
  /** Give up after this many milliseconds. Default 10 s. */
  readonly timeoutMs?: number;
  /** Pause between probes. Default 25 ms. */
  readonly intervalMs?: number;
}

/** How long `describe` may take to say what was awaited, once the wait has timed out. */
const DESCRIBE_TIMEOUT_MS = 2_000;
/** Even a probe that starts at the deadline (the last one) gets this long before it counts as stuck. */
const MIN_PROBE_MS = 100;

const TIMED_OUT = Symbol('timed out');

type Settled<T> = { readonly ok: true; readonly value: T } | { readonly ok: false; readonly error: unknown };

/** How `promise` settled, or TIMED_OUT when it hadn't after `ms`. Never rejects. */
async function settleWithin<T>(promise: PromiseLike<T>, ms: number): Promise<Settled<T> | typeof TIMED_OUT> {
  let timer: NodeJS.Timeout | undefined;
  const settled = Promise.resolve(promise).then(
    (value): Settled<T> => ({ ok: true, value }),
    (error: unknown): Settled<T> => ({ ok: false, error }),
  );
  const expired = new Promise<typeof TIMED_OUT>((resolve) => {
    timer = setTimeout(() => resolve(TIMED_OUT), Math.max(0, ms));
  });
  try {
    return await Promise.race([settled, expired]);
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Waits until `Date.now()` reaches `deadline`. Node runs timers on the event loop's clock, which can
 * trail `Date.now()`, so a timer set for the time left can fire before the deadline by the clock a
 * wait reports (S5's gate on PostgreSQL 18, 2026-11-16: a 100 ms wait gave up after 99).
 */
async function reach(deadline: number): Promise<void> {
  while (Date.now() < deadline) await sleep(deadline - Date.now());
}

/** True when `promise` settles (resolves or rejects) within `ms`. Never rejects. */
export async function settlesWithin(promise: PromiseLike<unknown>, ms: number): Promise<boolean> {
  return (await settleWithin(promise, ms)) !== TIMED_OUT;
}

async function describeWithin(describe: () => string | Promise<string>): Promise<string> {
  const outcome = await settleWithin(Promise.resolve().then(describe), DESCRIBE_TIMEOUT_MS);
  if (outcome === TIMED_OUT) return `(no description: describe() took over ${DESCRIBE_TIMEOUT_MS} ms)`;
  return outcome.ok ? outcome.value : `(no description: ${(outcome.error as Error)?.message ?? String(outcome.error)})`;
}

/**
 * Calls `probe` until it returns something other than `undefined`, and returns that. After the
 * deadline it throws an error built from `describe` (called once, at the end), the last probe
 * error, if the probe threw, and the time that really passed.
 *
 * Each probe races the time left (at least 100 ms). A probe still running then (a query blocked
 * on a lock, a connection into a blackhole) is abandoned, and the AbortSignal it was given is
 * aborted so it can cancel what it started: `db.query(sql, params, { signal })` cancels its
 * statement on the server.
 */
export async function waitUntil<T>(
  probe: (signal: AbortSignal) => T | undefined | Promise<T | undefined>,
  describe: string | (() => string | Promise<string>),
  options: WaitOptions = {},
): Promise<T> {
  const timeoutMs = options.timeoutMs ?? 10_000;
  const intervalMs = options.intervalMs ?? 25;
  const started = Date.now();
  const deadline = started + timeoutMs;
  let lastError: unknown;
  let abandonedAfterMs: number | undefined;
  for (;;) {
    const controller = new AbortController();
    const probeStarted = Date.now();
    const outcome = await settleWithin(
      Promise.resolve().then(() => probe(controller.signal)),
      Math.max(deadline - probeStarted, MIN_PROBE_MS),
    );
    if (outcome === TIMED_OUT) {
      await reach(deadline); // the stuck probe's timer may fire first: never give up before the deadline
      abandonedAfterMs = Date.now() - probeStarted;
      controller.abort(new Error(`the wait timed out after ${Date.now() - started} ms`));
      break;
    }
    if (outcome.ok) {
      if (outcome.value !== undefined) return outcome.value;
      lastError = undefined;
    } else {
      lastError = outcome.error;
    }
    if (Date.now() >= deadline) break;
    await sleep(Math.min(intervalMs, Math.max(0, deadline - Date.now())));
  }
  const what = typeof describe === 'string' ? describe : await describeWithin(describe);
  // After the description, which can take a while itself: the message gives the whole wait.
  const elapsed = Date.now() - started;
  const cause = lastError === undefined ? '' : `; last error: ${(lastError as Error)?.message ?? String(lastError)}`;
  const stuck = abandonedAfterMs === undefined ? '' : `; the last probe was still running after ${abandonedAfterMs} ms and was abandoned`;
  throw new Error(`timed out after ${elapsed} ms: ${what}${cause}${stuck}`);
}

/** Awaits a promise that must reject, and returns its error. Fails when it resolves. */
export async function rejection(promise: PromiseLike<unknown>, what = 'the call'): Promise<Error & { code?: string }> {
  let value: unknown;
  try {
    value = await promise;
  } catch (error) {
    if (error instanceof Error) return error;
    return new Error(String(error));
  }
  throw new Error(`expected ${what} to fail, but it returned ${JSON.stringify(value)?.slice(0, 200)}`);
}

/** Resolves with the promise's value, or rejects when it takes longer than `ms`. */
export async function within<T>(promise: PromiseLike<T>, ms: number, what: string): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${what} did not finish within ${ms} ms`)), ms);
  });
  try {
    return await Promise.race([promise, timeout]);
  } finally {
    clearTimeout(timer);
  }
}
