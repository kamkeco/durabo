// Stopping a backend's work from outside, on a separate connection: what the harness does when a
// statement it started is stuck (on a lock, say) and must not hold up a wait or a teardown.

import pg from 'pg';

import { settlesWithin } from './wait.ts';

export type BackendSignal = 'cancel' | 'terminate';

/**
 * Cancels backend `pid`'s current statement (pg_cancel_backend), or ends the backend
 * (pg_terminate_backend), from a short-lived connection to `url`. Only a backend of the database
 * `url` names is signalled, so a pid that has meanwhile been reused by another database on the
 * shared server is left alone. Returns whether a signal was sent.
 */
export async function signalBackend(url: string, pid: number, signal: BackendSignal = 'cancel'): Promise<boolean> {
  const client = new pg.Client({
    connectionString: url,
    connectionTimeoutMillis: 5_000,
    statement_timeout: 5_000,
    application_name: `ripresa-e2e:${signal}`,
  });
  client.on('error', () => {});
  try {
    await client.connect();
    const fn = signal === 'cancel' ? 'pg_cancel_backend' : 'pg_terminate_backend';
    const { rows } = await client.query<{ ok: boolean }>(
      `select ${fn}(pid) as ok from pg_stat_activity where pid = $1 and datname = current_database()`,
      [pid],
    );
    return rows[0]?.ok === true;
  } finally {
    await client.end().catch(() => {});
  }
}

/**
 * Stops the statement `done` waits for, running on backend `pid` of the database at `url`: cancels
 * it, and when `done` hasn't settled `graceMs` later, terminates the backend and waits `graceMs`
 * again. Says how it ended; 'unresponsive' means `done` still hasn't settled, and the caller should
 * drop the connection on its side.
 */
export async function stopBackend(
  url: string,
  pid: number,
  done: PromiseLike<unknown>,
  graceMs = 1_000,
): Promise<'cancelled' | 'terminated' | 'unresponsive'> {
  await signalBackend(url, pid, 'cancel').catch(() => false);
  if (await settlesWithin(done, graceMs)) return 'cancelled';
  await signalBackend(url, pid, 'terminate').catch(() => false);
  if (await settlesWithin(done, graceMs)) return 'terminated';
  return 'unresponsive';
}

/** The backend pid of a connected client (pg keeps it from BackendKeyData), or undefined. */
export function backendPidOf(client: pg.ClientBase): number | undefined {
  const pid = (client as unknown as { processID?: number | null }).processID;
  return typeof pid === 'number' && pid > 0 ? pid : undefined;
}
