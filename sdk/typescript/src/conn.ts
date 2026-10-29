// Connection settings. Every connection Ripresa opens has a connect timeout, a client-side query
// timeout, a server-side statement timeout, an idle-in-transaction timeout and TCP keepalives, so a
// partitioned process notices quickly instead of waiting for the kernel's retransmission timeout.
//
// For workers they derive from the lease and are all shorter than lease / 3, the renewal period
// (core contract, section 6, step 5). node-postgres measures connect and query timeouts in the
// client, in milliseconds, so unlike libpq they have no 2 s floor. Node can only set the keepalive
// idle time: the probe interval and count, and TCP_USER_TIMEOUT, stay the operating system's, which
// is why the query timeout and the lease watchdog bound a silent partition, not keepalives.

import type pg from 'pg';

export const SDK_NAME = 'ripresa-typescript';
export const SDK_VERSION = '0.0.1';

export interface Limits {
  /** Connecting, startup included, client-side. */
  readonly connectMs: number;
  /** statement_timeout: the server cancels a statement running longer. */
  readonly statementMs: number;
  /** Client-side: a query without an answer this long fails and its connection is destroyed. */
  readonly queryMs: number;
  /** TCP keepalive idle time. */
  readonly keepAliveMs: number;
  /** idle_in_transaction_session_timeout. */
  readonly idleInTransactionMs: number;
}

/** Worker connections: everything below lease / 3. */
export function workerLimits(leaseMs: number): Limits {
  const third = leaseMs / 3;
  const statementMs = Math.max(200, Math.floor(third * 0.75));
  return {
    connectMs: Math.max(250, Math.floor(third * 0.8)),
    statementMs,
    queryMs: Math.max(statementMs + 50, Math.floor(third * 0.9)),
    keepAliveMs: Math.max(1000, Math.floor(third / 2)),
    idleInTransactionMs: Math.max(10_000, statementMs * 4),
  };
}

/** Producer connections: patient, but never forever. */
export function producerLimits(): Limits {
  return { connectMs: 10_000, statementMs: 30_000, queryMs: 35_000, keepAliveMs: 10_000, idleInTransactionMs: 120_000 };
}

/** node-postgres settings for `limits`. A URL's own parameters (application_name...) win. */
export function clientConfig(url: string, limits: Limits, applicationName: string): pg.ClientConfig {
  return {
    connectionString: url,
    application_name: applicationName,
    connectionTimeoutMillis: limits.connectMs,
    query_timeout: limits.queryMs,
    statement_timeout: limits.statementMs,
    idle_in_transaction_session_timeout: limits.idleInTransactionMs,
    keepAlive: true,
    keepAliveInitialDelayMillis: limits.keepAliveMs,
  };
}

/** The URL to use: the argument, `RIPRESA_DSN`, or `DATABASE_URL`. */
export function resolveUrl(url: string | undefined): string {
  const found = url ?? process.env.RIPRESA_DSN ?? process.env.DATABASE_URL;
  if (!found) throw new Error('no database URL: pass one, or set RIPRESA_DSN or DATABASE_URL');
  return found;
}

/** True for errors worth a reconnection and a retry: the network, timeouts, a restarting server. */
export function isConnectionError(err: unknown): boolean {
  if (!(err instanceof Error)) return false;
  const code = (err as { code?: unknown }).code;
  if (typeof code === 'string') {
    // Class 08: connection exceptions; 57P01-57P03: the server is shutting down or starting.
    if (code.startsWith('08') || code === '57P01' || code === '57P02' || code === '57P03') return true;
    if (['ECONNRESET', 'ECONNREFUSED', 'EPIPE', 'ETIMEDOUT', 'EHOSTUNREACH', 'ENETUNREACH', 'ENOTFOUND'].includes(code)) return true;
  }
  return /Connection terminated|timeout expired|Query read timeout|Client has encountered a connection error|Connection ended|not queryable|ECONNRESET|socket hang up/i.test(err.message);
}
