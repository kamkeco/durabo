// Socket, statement and keepalive timeouts on every connection the Python SDK opens (Python round 13,
// Part 3 item 4), against the values sdk/python/README.md documents ("Timeouts on every connection").
// e2e/workers/python/timeouts.py reads each kind of connection: its libpq parameters (connect timeout,
// keepalives, TCP user timeout, set on the client's socket) and, on the connection itself, the
// settings its startup options set (pg_settings, in milliseconds). Every kind had them already; the
// test holds them to the README's table.

import { expect, test } from '../../fixtures/index.ts';

const LEASE_MS = 10_000;
const T = LEASE_MS / 3; // ms

// The README's first row, for a worker's own connections, from the lease.
const statementMs = Math.max(200, Math.floor(0.8 * T));
const WORKER = {
  connect_timeout: String(Math.max(2, Math.ceil((0.8 * T) / 1000))),
  keepalives: '1',
  keepalives_idle: String(Math.max(1, Math.floor(T / 2000))),
  keepalives_interval: String(Math.max(1, Math.floor(T / 4000))),
  keepalives_count: '2',
  tcp_user_timeout: String(Math.max(500, Math.floor(0.8 * T))),
  statement_timeout: String(statementMs),
  idle_in_transaction_session_timeout: String(Math.max(10_000, 4 * statementMs)),
  default_transaction_isolation: 'read committed',
};
const PRODUCER = {
  connect_timeout: '10',
  keepalives: '1',
  keepalives_idle: '10',
  keepalives_interval: '5',
  keepalives_count: '3',
  tcp_user_timeout: '30000',
  statement_timeout: '30000',
  idle_in_transaction_session_timeout: '120000',
  default_transaction_isolation: 'read committed',
};
const LISTENER = {
  connect_timeout: '5',
  keepalives: '1',
  keepalives_idle: '10',
  keepalives_interval: '5',
  keepalives_count: '3',
  tcp_user_timeout: '30000',
  statement_timeout: '0',
  default_transaction_isolation: 'read committed',
};

test.describe('python sdk: timeouts on every connection', () => {
  test("every connection kind carries the README's connect timeout, keepalives, TCP user timeout and statement timeout", { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('timeouts.py', [], { timeoutMs: 100_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as Record<string, Record<string, string>>;
    expect(Object.keys(out).sort()).toEqual([
      'listener', 'migration session', 'producer pool', 'renewal', 'sync producer pool', 'sync transaction pool', 'transaction pool', 'worker pool',
    ]);
    expect(WORKER).toMatchObject({ connect_timeout: '3', keepalives_idle: '1', keepalives_interval: '1', tcp_user_timeout: '2666', idle_in_transaction_session_timeout: '10664' }); // the README's example
    for (const kind of ['worker pool', 'renewal', 'transaction pool', 'sync transaction pool']) expect(out[kind], kind).toEqual(WORKER);
    for (const kind of ['producer pool', 'sync producer pool', 'migration session']) expect(out[kind], kind).toEqual(PRODUCER);
    expect(out.listener).toMatchObject(LISTENER);
  });
});
