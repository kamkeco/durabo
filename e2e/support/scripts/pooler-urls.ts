// Creates a test database the way the db fixture does, uses its pool and a session, then connects
// once through db.url, and prints what it saw as JSON: the harness test runs it with
// RIPRESA_TEST_POOLER_URL pointing at a proxy that stands in for a pooler, and counts what went
// through the proxy.

import pg from 'pg';

import { createTestDb } from '../../fixtures/db.ts';

const db = await createTestDb();
try {
  await db.query('select 1');
  const session = await db.session();
  await session.query('select pg_advisory_lock(1)');
  const worker = new pg.Client({ connectionString: db.url });
  await worker.connect();
  const { rows } = await worker.query<{ name: string }>('select current_database() as name');
  await worker.end();
  console.log(JSON.stringify({ name: db.name, url: db.url, directUrl: db.directUrl, workerSaw: rows[0]?.name }));
} finally {
  await db.drop();
}
