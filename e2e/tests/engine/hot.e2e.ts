// Lease renewals are HOT updates (contract section 3): no index holds the lease expiry, and the
// lease table keeps room on every page for whole renewal batches. Absurd and pgtask measured 0%.
//
// How many renewals are HOT also depends on pruning, which waits for every snapshot in this
// database and for every transaction with an xid in any database: while one is open, the cluster's
// oldest running xid doesn't move, and PostgreSQL doesn't recompute this database's horizon.
// Measured on PostgreSQL 17 with 500 leases × 30 rounds: 100% alone, 100% beside a read-only
// snapshot in another database, 92.9% beside an open write transaction in another database or a
// snapshot in this one. While pruning waits, a page at fillfactor 10 absorbs about nine rounds,
// then the row moves to a fresh page, so renewals stay about 90% HOT however long the wait.
//
// The dev cluster is shared with other suites, so the test doesn't wait for quiet: it asserts at
// least 85% always, which still catches renewals that stop being HOT, and at least 95% for a
// measurement no long transaction disturbed.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, type Claimed } from './helpers.ts';

test('lease renewals are HOT updates: at least 95% undisturbed, 85% beside long transactions', { timeout: 180_000 }, async ({ db }) => {
  const e = await Engine.open(db);
  // What makes a renewal HOT: no index on the lease table holds expires_at, and pages keep room.
  const shape = await e.one<{ indexed: string[]; options: string[] }>(
    `select array(select a.attname::text from pg_index as i
                  join pg_attribute as a on a.attrelid = i.indrelid and a.attnum = any (i.indkey)
                  where i.indrelid = 'ripresa.leases'::regclass order by 1) as indexed,
            array(select o from pg_class as c, unnest(c.reloptions) as o
                  where c.oid = 'ripresa.leases'::regclass and o like 'fillfactor=%') as options`,
  );
  expect(shape).toEqual({ indexed: ['task_id'], options: ['fillfactor=10'] });

  // Payloads of different sizes, so task rows vary in width; lease rows don't.
  await e.query(
    `select ripresa_v1.enqueue_many(jsonb_agg(jsonb_build_object(
       'queue', 'q', 'task', 'job', 'payload', repeat('x', (i % 7) * 300))))
     from generate_series(1, 500) as i`,
  );
  const leases = await e.claim('q', { limit: 500, leaseMs: 3_600_000 });
  expect(leases).toHaveLength(500);
  const ourPid = await e.pid();

  const counters = async () => {
    await e.query('select pg_stat_force_next_flush()');
    const [row] = await db.query<{ upd: string; hot: string }>(
      "select n_tup_upd as upd, n_tup_hot_upd as hot from pg_stat_user_tables where relid = 'ripresa.leases'::regclass",
    );
    return { upd: Number(row?.upd ?? 0), hot: Number(row?.hot ?? 0) };
  };
  // Another backend whose transaction has been open for half a second and holds back pruning here:
  // a snapshot in this database, or an xid in any database.
  const interference = async () => {
    const rows = await db.query<{ n: string }>(
      `select count(*) as n from pg_stat_activity
       where pid not in (pg_backend_pid(), $1)
         and xact_start < clock_timestamp() - interval '500 milliseconds'
         and ((datname = current_database() and backend_xmin is not null) or backend_xid is not null)`,
      [ourPid],
    );
    return Number(rows[0]?.n ?? 0) > 0;
  };
  const renewAll = async (batch: Claimed[][]) => {
    for (const leasesOfOneWorker of batch) {
      const statuses = await e.renew(leasesOfOneWorker, 3_600_000);
      expect(statuses.every((s) => s.status === 'ok')).toBe(true);
    }
  };
  // Two workers, each renewing its 250 leases in one call.
  const batches = [leases.slice(0, 250), leases.slice(250)];
  const rounds = 30;

  const results: { hot: number; disturbed: boolean }[] = [];
  for (let attempt = 0; attempt < 3; attempt++) {
    const before = await counters();
    let disturbed = await interference();
    for (let i = 0; i < rounds; i++) {
      await e.advance(1000);
      await renewAll(batches);
      disturbed ||= await interference();
    }
    const renewals = rounds * leases.length;
    await expect.poll(async () => (await counters()).upd - before.upd, { timeout: 30_000 }).toBe(renewals);
    const after = await counters();
    results.push({ hot: (after.hot - before.hot) / renewals, disturbed });
    if (!disturbed) break;
  }
  console.log(`HOT lease renewals: ${JSON.stringify(results)}`);
  expect({ results, floor: results.every((r) => r.hot >= 0.85) }).toMatchObject({ floor: true });
  expect({ results, undisturbed: results.every((r) => r.disturbed || r.hot >= 0.95) }).toMatchObject({ undisturbed: true });
});
