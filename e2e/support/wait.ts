// Waiting without guessing: every wait has a deadline and says what it was waiting for.

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export interface WaitOptions {
  /** Give up after this many milliseconds. Default 10 s. */
  readonly timeoutMs?: number;
  /** Pause between probes. Default 25 ms. */
  readonly intervalMs?: number;
}

/**
 * Calls `probe` until it returns something other than `undefined`, and returns that. After the
 * deadline it throws an error built from `describe` (called once, at the end) and the last probe
 * error, if the probe threw.
 */
export async function waitUntil<T>(
  probe: () => T | undefined | Promise<T | undefined>,
  describe: string | (() => string | Promise<string>),
  options: WaitOptions = {},
): Promise<T> {
  const timeoutMs = options.timeoutMs ?? 10_000;
  const intervalMs = options.intervalMs ?? 25;
  const deadline = Date.now() + timeoutMs;
  let lastError: unknown;
  for (;;) {
    try {
      const value = await probe();
      if (value !== undefined) return value;
      lastError = undefined;
    } catch (error) {
      lastError = error;
    }
    if (Date.now() >= deadline) break;
    await sleep(Math.min(intervalMs, Math.max(0, deadline - Date.now())));
  }
  const what = typeof describe === 'string' ? describe : await describe();
  const cause = lastError === undefined ? '' : `; last error: ${(lastError as Error).message ?? String(lastError)}`;
  throw new Error(`timed out after ${timeoutMs} ms: ${what}${cause}`);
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
