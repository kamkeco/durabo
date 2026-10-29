// Small async helpers for the worker.

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, Math.max(0, ms)));
}

/** Waits for `promise`, at most `ms`; the timer never outlives the wait. */
export async function within(promise: Promise<unknown>, ms: number): Promise<void> {
  let timer: NodeJS.Timeout | undefined;
  await Promise.race([promise, new Promise<void>((resolve) => (timer = setTimeout(resolve, Math.max(0, ms))))]);
  clearTimeout(timer);
}

/** A wake-up flag: `wake()` sets it and releases every waiter; `wait()` returns at once while it's set. */
export class Wakeup {
  #set = false;
  #waiters: Array<() => void> = [];

  wake(): void {
    this.#set = true;
    for (const waiter of this.#waiters.splice(0)) waiter();
  }

  reset(): void {
    this.#set = false;
  }

  /** Until woken, or `timeoutMs` (null: no timeout). Clears the flag. */
  async wait(timeoutMs: number | null): Promise<void> {
    if (!this.#set) {
      let timer: NodeJS.Timeout | undefined;
      await new Promise<void>((resolve) => {
        this.#waiters.push(resolve);
        if (timeoutMs !== null) timer = setTimeout(resolve, Math.max(0, timeoutMs));
      });
      clearTimeout(timer);
    }
    this.#set = false;
  }
}

/** How a handler ended, as far as the worker waits for it. */
export type Outcome =
  | { readonly ok: true; readonly value: unknown; readonly abandoned: false }
  | { readonly ok: false; readonly error: unknown; readonly abandoned: boolean };

/**
 * Waits for `work`. Once `signal` aborts, gives it `abandonMs` more to settle, then stops waiting:
 * JavaScript can't stop a promise, so a handler that ignores its signal runs on, fenced.
 */
export async function settle(work: Promise<unknown>, signal: AbortSignal, abandonMs: number): Promise<Outcome> {
  const result: Promise<Outcome> = work.then(
    (value) => ({ ok: true, value, abandoned: false }),
    (error: unknown) => ({ ok: false, error, abandoned: false }),
  );
  const aborted = new Promise<null>((resolve) => {
    if (signal.aborted) resolve(null);
    else signal.addEventListener('abort', () => resolve(null), { once: true });
  });
  const first = await Promise.race([result, aborted]);
  if (first !== null) return first;
  let timer: NodeJS.Timeout | undefined;
  const late = await Promise.race([result, new Promise<null>((resolve) => (timer = setTimeout(() => resolve(null), abandonMs)))]);
  clearTimeout(timer);
  return late ?? { ok: false, error: signal.reason as unknown, abandoned: true };
}
