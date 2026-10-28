// Lease renewals are HOT updates (contract section 3): no index holds the lease expiry, and the
// lease table keeps room on every page for whole renewal batches. Absurd and pgtask measured 0%.
//
// HOT pruning waits for the oldest snapshot in the whole cluster, and the dev cluster is shared
// with other test runs. A measurement during which another backend held an old snapshot says
// nothing about the engine, so it is repeated; one without interference has to pass.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, type Claimed } from './helpers.ts';

test('at least 95% of lease renewals are HOT updates', { timeout: 180_000 }, async ({ db }) => {
  const e = await Engine.open(db);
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
  // Another backend, in any database, holding a snapshot taken before `since`.
  const interference = async (since: Date) => {
    const rows = await db.query<{ n: string }>(
      `select count(*) as n from pg_stat_activity
       where backend_xmin is not null and pid not in (pg_backend_pid(), $1) and xact_start < $2`,
      [ourPid, since],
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
  for (let attempt = 0; attempt < 6; attempt++) {
    const started = new Date();
    const before = await counters();
    let disturbed = false;
    for (let i = 0; i < rounds; i++) {
      await e.advance(1000);
      await renewAll(batches);
      disturbed ||= await interference(started);
    }
    const renewals = rounds * leases.length;
    await expect.poll(async () => (await counters()).upd - before.upd, { timeout: 10_000 }).toBe(renewals);
    const after = await counters();
    const hot = (after.hot - before.hot) / renewals;
    results.push({ hot, disturbed });
    if (hot >= 0.95 || !disturbed) break;
    // Wait for the other backend's transaction to end before measuring again.
    await expect.poll(() => interference(new Date(Date.now() - 1000)), { timeout: 30_000 }).toBe(false);
  }
  const last = results[results.length - 1];
  expect({ results, hot: (last?.hot ?? 0) >= 0.95 }).toMatchObject({ hot: true });
});
