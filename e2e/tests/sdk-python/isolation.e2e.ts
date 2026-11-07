// The SDK's own engine connections run at READ COMMITTED (core contract, section 6, item 21; STATUS,
// "SDKs run their own engine connections at READ COMMITTED"): engine calls are single-statement
// transactions, and a stronger level only adds 40001 retries and, in flow control, share locks and
// their MultiXacts. Each connection sets default_transaction_isolation in its startup options,
// after the DSN's own. A connection the application lends keeps the application's level, and so
// does a transactional step's own isolation option. e2e/workers/python/isolation.py records every
// connection its process opens, with what `show transaction_isolation` says on it. Before the fix
// only the listener said read committed.

import { expect, test } from '../../fixtures/index.ts';

interface Seen {
  readonly where: string;
  readonly app: string;
  readonly level: string;
}

interface Report {
  readonly default: string;
  readonly migrate: string;
  readonly connections: Seen[];
  readonly lent: { async: string; sync: string };
  readonly results: unknown[];
  readonly states: string[];
}

const SDK_CONNECTIONS = [
  'pool:ripresa-client', // the async producer pool
  'pool:ripresa-client-sync', // the sync facade's
  'pool:ripresa-worker', // claims, ticks, checkpoints and transitions
  'pool:ripresa-transactions', // transactional steps and their probes, async handlers
  'pool:ripresa-transactions-sync', // and sync ones
  'ripresa._lease', // the renewal connection
  'ripresa._migrate', // the migration client's session
];

test.describe('python sdk: its own engine connections run at READ COMMITTED', () => {
  for (const where of ['database', 'dsn'] as const) {
    const given = where === 'database' ? "a database whose default is SERIALIZABLE (ALTER DATABASE)" : "a DSN whose options say SERIALIZABLE";
    test(`with ${given}: every SDK connection says read committed, a worker runs its tasks end to end, and a lent connection and a step's isolation option keep their level`, { timeout: 120_000 }, async ({ python }) => {
      const run = await python.run('isolation.py', [where], { timeoutMs: 100_000 });
      expect(run.code, run.stdout).toBe(0);
      const report = JSON.parse(run.stdout.split('\n').filter((line) => line.startsWith('{')).at(-1) ?? '{}') as Report;
      expect(report.default, 'a plain connection gets the stronger default').toBe('serializable');
      expect(report.migrate).toBe('ok');
      const wheres = new Set(report.connections.map((c) => c.where));
      for (const kind of SDK_CONNECTIONS) expect([...wheres], kind).toContain(kind);
      expect(report.connections.map((c) => c.app)).toContain('ripresa-listener');
      for (const seen of report.connections) expect(seen, `${seen.where} (${seen.app})`).toMatchObject({ level: 'read committed' });
      expect(report.states).toEqual(['succeeded', 'succeeded', 'succeeded', 'succeeded']);
      // A step states its level in its BEGIN; on the application's connection, the setting the SDK
      // changed for it is given back afterwards (it was psycopg's None, the session's default: kept
      // at READ COMMITTED before this round).
      const sync = { default: 'read committed', lent_step: 'read committed', lent_after: 'serializable' };
      expect(report.results).toEqual([{ ...sync, serializable: 'serializable' }, sync, sync, sync]);
      expect(report.lent).toEqual({ async: 'serializable', sync: 'serializable' });
    });
  }
});
