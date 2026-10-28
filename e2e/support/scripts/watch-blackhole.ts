// An invariant watch stopped while its check is stuck on a lock, whose control connection falls
// into a blackhole just as it sends the cancel (the workbench re-review's finding 4): prints
// "ready <database>", then "stopped in <ms> ms" once watch.stop() returns. It swaps
// pg.Client.prototype.query to time the fault, which is why it runs in a process of its own.

import pg from 'pg';

import { createTestDb } from '../../fixtures/db.ts';
import { InvariantWatch } from '../invariants.ts';
import { FaultProxy } from '../proxy.ts';
import { waitUntil } from '../wait.ts';

const db = await createTestDb();
console.log(`ready ${db.name}`);
const proxy = await FaultProxy.start({ url: db.directUrl });
const holder = await db.session();
const query = pg.Client.prototype.query;
try {
  await db.query('create table public.locked (v int)');
  await holder.query('begin');
  await holder.query('lock table public.locked in access exclusive mode');
  const watch = new InvariantWatch(proxy.url, () => [{ id: 'LOCKED', title: 'reads a locked table', violations: 'select * from public.locked' }], {
    statementTimeoutMs: 2_000,
  });
  await waitUntil(
    async () => {
      const rows = await db.query("select 1 from pg_stat_activity where datname = current_database() and application_name = 'e2e:invariants' and wait_event_type = 'Lock'");
      return rows.length > 0 ? true : undefined;
    },
    'the watch should be blocked on the lock',
  );
  // The cancel's connection is up: the statement it sends, and everything after, goes nowhere.
  pg.Client.prototype.query = function (this: pg.Client, ...args: unknown[]) {
    const parameters = (this as unknown as { connectionParameters?: { application_name?: string } }).connectionParameters;
    if (parameters?.application_name === 'ripresa-e2e:cancel') proxy.blackhole();
    return (query as (...a: unknown[]) => unknown).apply(this, args);
  } as typeof query;
  const started = Date.now();
  await watch.stop({ throwOnFailure: false });
  console.log(`stopped in ${Date.now() - started} ms`);
} finally {
  pg.Client.prototype.query = query;
  proxy.pass();
  await holder.query('rollback').catch(() => {});
  await proxy.close();
  await db.drop();
}
