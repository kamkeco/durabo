// Stopping a backend's work from outside, on a separate connection: what the harness does when a
// statement it started is stuck (on a lock, say) and must not hold up a wait or a teardown.
//
// A control connection never waits on the network without a deadline of its own. PostgreSQL's
// statement_timeout can't bound a statement whose packets never arrive, or whose answer never
// comes back (a blackholed connection), so connecting and signalling have a client-side deadline,
// closing has one too, and a connection that misses one has its socket destroyed.

import pg from 'pg';

import { settlesWithin, within } from './wait.ts';

export type BackendSignal = 'cancel' | 'terminate';

/** How long a control connection gets, by default, to connect and send its signal. */
export const CONTROL_TIMEOUT_MS = 5_000;
/** How long closing a connection may take before its socket is destroyed instead. */
const CLOSE_TIMEOUT_MS = 500;

export interface ControlOptions {
  /** Client-side deadline for connecting and signalling, together. Default CONTROL_TIMEOUT_MS. */
  readonly timeoutMs?: number;
}

/**
 * Cancels backend `pid`'s current statement (pg_cancel_backend), or ends the backend
 * (pg_terminate_backend), from a short-lived connection to `url`. Only a backend of the database
 * `url` names is signalled, so a pid that has meanwhile been reused by another database on the
 * shared server is left alone. Returns whether a signal was sent. Rejects when the control
 * connection fails or misses `timeoutMs`; either way it's closed, never taking much longer.
 */
export async function signalBackend(url: string, pid: number, signal: BackendSignal = 'cancel', options: ControlOptions = {}): Promise<boolean> {
  const timeoutMs = Math.max(1, options.timeoutMs ?? CONTROL_TIMEOUT_MS);
  const client = new pg.Client({
    connectionString: url,
    connectionTimeoutMillis: timeoutMs,
    statement_timeout: timeoutMs,
    application_name: `ripresa-e2e:${signal}`,
  });
  client.on('error', () => {});
  const fn = signal === 'cancel' ? 'pg_cancel_backend' : 'pg_terminate_backend';
  const signalled = (async () => {
    await client.connect();
    const { rows } = await client.query<{ ok: boolean }>(
      `select ${fn}(pid) as ok from pg_stat_activity where pid = $1 and datname = current_database()`,
      [pid],
    );
    return rows[0]?.ok === true;
  })();
  try {
    return await within(signalled, timeoutMs, `${fn}(${pid}) on a control connection`);
  } finally {
    await closeConnection(client);
  }
}

/**
 * Closes `client` without waiting on the network: ends it, and destroys its socket when that
 * hasn't finished within `timeoutMs` (a blackholed peer never answers the goodbye).
 */
export async function closeConnection(client: pg.Client, timeoutMs = CLOSE_TIMEOUT_MS): Promise<void> {
  const ended = client.end().catch(() => {});
  if (await settlesWithin(ended, timeoutMs)) return;
  destroySocket(client);
  await settlesWithin(ended, timeoutMs);
}

/** Destroys `client`'s socket at once: its statement in flight, if any, fails, and it emits 'end'. */
export function destroySocket(client: pg.ClientBase): void {
  (client as unknown as { connection?: { stream?: { destroy(): void } } }).connection?.stream?.destroy();
}

/**
 * Stops the statement `done` waits for, running on backend `pid` of the database at `url`: cancels
 * it, and when `done` hasn't settled `graceMs` later, terminates the backend and waits `graceMs`
 * again. Says how it ended; 'unresponsive' means `done` still hasn't settled, and the caller should
 * drop the connection on its side. Each signal's control connection has its own deadline
 * (`options.timeoutMs`), so one that fails or hangs never keeps the next step from running: the
 * whole call takes at most about 2 × (timeoutMs + graceMs).
 */
export async function stopBackend(
  url: string,
  pid: number,
  done: PromiseLike<unknown>,
  graceMs = 1_000,
  options: ControlOptions = {},
): Promise<'cancelled' | 'terminated' | 'unresponsive'> {
  const finished = Promise.resolve(done).then(
    () => {},
    () => {},
  );
  for (const [signal, outcome] of [
    ['cancel', 'cancelled'],
    ['terminate', 'terminated'],
  ] as const) {
    const sent = signalBackend(url, pid, signal, options).catch(() => false);
    // `done` may settle before the control connection is through.
    await Promise.race([sent, finished]);
    if (await settlesWithin(finished, graceMs)) return outcome;
  }
  return 'unresponsive';
}

/** The backend pid of a connected client (pg keeps it from BackendKeyData), or undefined. */
export function backendPidOf(client: pg.ClientBase): number | undefined {
  const pid = (client as unknown as { processID?: number | null }).processID;
  return typeof pid === 'number' && pid > 0 ? pid : undefined;
}
