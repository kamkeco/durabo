// Drops a test database while the test still has two of its pool connections checked out, one
// idle and one idle in a transaction (the workbench re-review's finding 3): prints "ready
// <database>", then "dropped in <ms> ms" and exits 0, unless a connection's error crashes it.

import type pg from 'pg';

import { createTestDb } from '../../fixtures/db.ts';

const db = await createTestDb();
console.log(`ready ${db.name}`);
const leaked = await db.pool.connect();
await leaked.query('select 1');
const inTransaction = await db.pool.connect();
await inTransaction.query('begin');
await inTransaction.query('select 1');
const started = Date.now();
await db.drop();
console.log(`dropped in ${Date.now() - started} ms`);
// The connections' own end comes after the drop at the latest: an 'error' nobody listens for
// would crash the process by then.
const ended = (client: pg.PoolClient): Promise<unknown> =>
  (client as unknown as { _ended?: boolean })._ended === true ? Promise.resolve() : new Promise((resolve) => client.once('end', resolve));
await Promise.race([Promise.all([ended(leaked), ended(inTransaction)]), new Promise((resolve) => setTimeout(resolve, 5_000))]);
console.log('done');
