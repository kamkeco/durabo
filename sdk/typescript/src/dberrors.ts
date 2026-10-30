// SQLSTATEs from the engine (core contract, section 1), handled the same everywhere the SDK calls
// it: the producer API, the worker, the lease thread and migrate.
//
// - Input the engine or PostgreSQL rejects becomes a ValueProfileError: 22023 (`<field>: <problem>`)
//   and the decoding errors 22P02, 22P05, 22021, 22003, 22007 and 22008, which arrive before a
//   function body runs. Client-side checks make them rare.
// - A serialization failure (40001) or a deadlock (40P01) aborts the transaction. When the SDK owns
//   the transaction (each engine call on its own connections is one statement in one transaction;
//   migrate is one transaction), it reruns the whole of it with a bounded backoff; a lease-owned call
//   rerun after it committed gets its recorded response (OI-15). On a caller's client the error is
//   mapped and raised at once: the caller's transaction is aborted and the caller owns the retry.
// - RP003 (a per-task bound of E06: unconsumed messages, children that aren't final) becomes a
//   TaskBoundError, with the engine's message (a task id and the bound, never a value) and the
//   bound its CONSTRAINT field names (max_task_messages, max_task_children).

import { TaskBoundError, ValueProfileError } from './errors.ts';
import { DECODING, prop, textProp } from './safe.ts';

const INVALID_INPUT = new Set(['22023', '22P02', '22P05', '22021', '22003', '22007', '22008']);
const TRANSIENT = new Set(['40001', '40P01']);

/** Reruns of an SDK-owned transaction after 40001 or 40P01, after 50, 100, 200, 400 and 800 ms. */
export const TRANSIENT_RETRIES = 5;

export function sqlstate(err: unknown): string | undefined {
  const code = prop(err, 'code');
  return typeof code === 'string' ? code : undefined;
}

/** 40001 or 40P01: the transaction was aborted and may be rerun whole. */
export function isTransient(err: unknown): boolean {
  return TRANSIENT.has(sqlstate(err) ?? '');
}

/** The delay before rerun `n` (1-based): 50 ms doubling, up to a quarter less at random. */
export function transientDelay(n: number): number {
  const full = 50 * 2 ** (n - 1);
  return Math.round(full - full * 0.25 * Math.random());
}

/**
 * A ValueProfileError for input the engine or PostgreSQL rejected; any other error unchanged. A
 * decoding error's message quotes the value, so it says the SQLSTATE's fixed description instead,
 * unless `debugValues` (DECODING).
 */
export function mapDbError(err: unknown, debugValues = false): unknown {
  const code = sqlstate(err);
  if (code === 'RP003') return new TaskBoundError(textProp(err, 'message') ?? 'a per-task bound of the engine (RP003)', textProp(err, 'constraint'));
  if (code === undefined || !INVALID_INPUT.has(code)) return err;
  const message = textProp(err, 'message') ?? '';
  const at = code === '22023' ? message.indexOf(': ') : -1; // the engine's `<field>: <problem>`
  if (at > 0) return new ValueProfileError(message.slice(0, at), message.slice(at + 2), code);
  const text = code === '22023' || debugValues ? message || 'rejected by PostgreSQL' : (DECODING.get(code) ?? 'rejected by PostgreSQL');
  return new ValueProfileError('input', `${text} (SQLSTATE ${code})`, code);
}

/** Runs an SDK-owned transaction: reruns it after 40001 or 40P01 (TRANSIENT_RETRIES), maps errors. */
export async function owned<T>(run: () => Promise<T>, onRerun?: (err: unknown, n: number, delayMs: number) => void): Promise<T> {
  for (let n = 1; ; n += 1) {
    try {
      return await run();
    } catch (err) {
      if (!isTransient(err) || n > TRANSIENT_RETRIES) throw mapDbError(err);
      const delay = transientDelay(n);
      onRerun?.(err, n, delay);
      await new Promise((resolve) => setTimeout(resolve, delay));
    }
  }
}

/** Runs a statement on a caller's client, in the caller's transaction: maps errors, never reruns. */
export async function borrowed<T>(run: () => Promise<T>): Promise<T> {
  try {
    return await run();
  } catch (err) {
    throw mapDbError(err);
  }
}
