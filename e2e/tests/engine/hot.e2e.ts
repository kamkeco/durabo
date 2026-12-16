// Lease renewals are HOT updates (contract section 3): no index holds the lease expiry, and the
// lease table keeps room on every page for whole renewal batches.
// See docs/spec/research-faults.md, A14 and P4.
//
// How many renewals are HOT also depends on pruning, which waits for every snapshot in this
// database and for every transaction with an xid in any database: while one is open, the cluster's
// oldest running xid doesn't move, and PostgreSQL doesn't recompute this database's horizon.
// Measured on PostgreSQL 17 with 500 leases × 30 rounds: 100% alone, 100% beside a read-only
// snapshot in another database, 92.9% beside an open write transaction in another database or a
// snapshot in this one. While pruning waits, a page at fillfactor 10 absorbs about nine rounds,
// then the row moves to a fresh page, so renewals stay about 90% HOT however long the wait.
//
// The default suite runs on the shared test server, where other suites' transactions come and go,
// and no polling can tell a run that none of them held back: a snapshot younger than any threshold
// held over 25 of the 30 rounds gave 92.9%. So it asserts the structure that makes renewals HOT
// and an 85% floor, which holds beside such transactions and still catches renewals that stop
// being HOT, and claims nothing about being undisturbed. The 95% target (E03) is a measurement on
// the durable server, under the bench lock, with DURABO_E2E_HEAVY=1.

import { randomBytes } from 'node:crypto';

import pg from 'pg';

import { ADMIN_URL, installEngine } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine } from './helpers.ts';

const HEAVY = process.env.DURABO_E2E_HEAVY === '1';
// The durable server: the test server's address and credentials on port 55442, unless set.
const BENCH_ADMIN_URL =
  process.env.DURABO_BENCH_ADMIN_URL ??
  (() => {
    const url = new URL(ADMIN_URL);
    url.port = '55442';
    url.pathname = '/postgres';
    return url.toString();
  })();
const LEASES = 500;
const ROUNDS = 30;

type Reader = { query<R extends pg.QueryResultRow>(text: string, params?: unknown[]): Promise<R[]> };

/** What makes a renewal HOT: no index on the lease table holds expires_at, and pages keep room. */
async function expectHotShape(e: Engine): Promise<void> {
  const shape = await e.one<{ indexes: string[]; options: string[] }>(
    `select array(select pg_get_indexdef(i.indexrelid) from pg_index as i
                  where i.indrelid = 'durabo.leases'::regclass order by 1) as indexes,
            array(select o from pg_class as c, unnest(c.reloptions) as o
                  where c.oid = 'durabo.leases'::regclass and o like 'fillfactor=%') as options`,
  );
  // An index definition names its columns, expressions, INCLUDE columns and predicate.
  expect(shape.indexes.length).toBeGreaterThan(0);
  expect(shape.indexes.filter((definition) => definition.includes('expires_at'))).toEqual([]);
  expect(shape.options).toEqual(['fillfactor=10']);
}

/**
 * Renews 500 leases 30 times, as two workers each renewing 250 in one call, and returns the share
 * of those updates that were HOT. `reader` is another session, which sees the statistics `e` flushes;
 * `beforeRound` runs before each round.
 */
async function renewalHotRatio(e: Engine, reader: Reader, beforeRound?: (round: number) => Promise<void>): Promise<number> {
  // Payloads of different sizes, so task rows vary in width; lease rows don't.
  await e.query(
    `select durabo_v1.enqueue_many(jsonb_agg(jsonb_build_object(
       'queue', 'q', 'task', 'job', 'payload', repeat('x', (i % 7) * 300))))
     from generate_series(1, ${LEASES}) as i`,
  );
  const leases = await e.claim('q', { limit: LEASES, leaseMs: 3_600_000 });
  expect(leases).toHaveLength(LEASES);
  const counters = async () => {
    await e.query('select pg_stat_force_next_flush()');
    const [row] = await reader.query<{ upd: string; hot: string }>(
      "select n_tup_upd as upd, n_tup_hot_upd as hot from pg_stat_user_tables where relid = 'durabo.leases'::regclass",
    );
    return { upd: Number(row?.upd ?? 0), hot: Number(row?.hot ?? 0) };
  };
  const batches: Claimed[][] = [leases.slice(0, LEASES / 2), leases.slice(LEASES / 2)];
  const before = await counters();
  for (let i = 0; i < ROUNDS; i++) {
    await beforeRound?.(i);
    await e.advance(1000);
    for (const leasesOfOneWorker of batches) {
      const statuses = await e.renew(leasesOfOneWorker, 3_600_000);
      expect(statuses.every((s) => s.status === 'ok')).toBe(true);
    }
  }
  const renewals = ROUNDS * LEASES;
  await expect.poll(async () => (await counters()).upd - before.upd, { timeout: 30_000 }).toBe(renewals);
  return ((await counters()).hot - before.hot) / renewals;
}

test('lease renewals are HOT updates: no index holds the expiry, pages keep room, at least 85% HOT', { timeout: 180_000 }, async ({ db }) => {
  const e = await Engine.open(db);
  await expectHotShape(e);
  const hot = await renewalHotRatio(e, db);
  console.log(`HOT lease renewals on the shared test server: ${(hot * 100).toFixed(2)}% (a floor check, not a measurement)`);
  expect(hot).toBeGreaterThanOrEqual(0.85);
});

// The re-review's counterexample to judging a run undisturbed by polling (R5): a snapshot in this
// database, younger than any age threshold, held over the first 25 of 30 rounds. The old test called
// that run undisturbed and demanded 95%; it measured 92.9%. The floor still holds.
test('the 85% floor holds beside a snapshot in this database held over most rounds', { timeout: 180_000 }, async ({ db }) => {
  const e = await Engine.open(db);
  const snapshot = await db.session();
  const hot = await renewalHotRatio(e, db, async (round) => {
    if (round === 0) {
      await snapshot.query('begin isolation level repeatable read');
      await snapshot.query('select count(*) from durabo.leases');
    } else if (round === 25) {
      await snapshot.query('commit');
    }
  });
  console.log(`HOT lease renewals beside a snapshot held over rounds 0-24: ${(hot * 100).toFixed(2)}%`);
  expect(hot).toBeGreaterThanOrEqual(0.85);
});

test(
  'measurement on the durable server, under the bench lock: at least 95% of lease renewals are HOT',
  { skip: HEAVY ? false : 'heavy: set DURABO_E2E_HEAVY=1 (uses the durable server and its bench lock)', timeout: 900_000 },
  async () => {
    // One measurement at a time on the durable server: the bench lock, held in its own session.
    const lock = new pg.Client({ connectionString: BENCH_ADMIN_URL });
    await lock.connect();
    const name = `durabo_hot_${Date.now()}_${randomBytes(4).toString('hex')}`;
    const url = new URL(BENCH_ADMIN_URL);
    url.pathname = `/${name}`;
    try {
      await lock.query('select pg_advisory_lock(20261028, 1)');
      await lock.query(`create database "${name}"`);
      await installEngine(url.toString());
      const session = new pg.Client({ connectionString: url.toString() });
      const reader = new pg.Client({ connectionString: url.toString() });
      await session.connect();
      await reader.connect();
      try {
        const e = await Engine.fromClient(session);
        await expectHotShape(e);
        const hot = await renewalHotRatio(e, { query: async (text, params) => (await reader.query(text, params)).rows });
        const { version } = (await reader.query<{ version: string }>('select version()')).rows[0] as { version: string };
        console.log(
          `measurement: ${(hot * 100).toFixed(2)}% of ${ROUNDS * LEASES} lease renewals were HOT ` +
            `(durable server ${BENCH_ADMIN_URL.replace(/\/\/[^@]*@/, '//')}, bench lock held, ${version})`,
        );
        expect(hot).toBeGreaterThanOrEqual(0.95);
      } finally {
        await Promise.allSettled([session.end(), reader.end()]);
      }
    } finally {
      await lock.query(`drop database if exists "${name}" with (force)`).catch(() => {});
      await lock.query('select pg_advisory_unlock(20261028, 1)').catch(() => {});
      await lock.end();
    }
  },
);
