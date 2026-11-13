// Creates and "drops" one test database the way the db fixture does, so the harness test can check
// what RIPRESA_E2E_KEEP_DB=1 does, and, given a name, what db.keep(name) does: with a table to know
// it by and a connection of its own still open, which the rename must end.

import pg from 'pg';

import { createTestDb } from '../../fixtures/db.ts';

const db = await createTestDb();
const as = process.argv[2];
if (as !== undefined) {
  db.keep(as);
  await db.query('create table public.kept_here (x int)');
  const straggler = new pg.Client({ connectionString: db.directUrl });
  straggler.on('error', () => {});
  await straggler.connect();
}
await db.drop();
process.exit(0);
