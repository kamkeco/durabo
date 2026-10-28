// A run that owns one test database and takes orders on stdin, so that a harness test can cut its
// lease connection while it's paused. Prints "ready <database>"; then "query" runs a statement on
// the database and prints "ok" or "error <message>", and "drop" tears the database down as the db
// fixture does, prints "dropped" or "error <message>", and exits.

import { createInterface } from 'node:readline';

import { createTestDb } from '../../fixtures/db.ts';

const db = await createTestDb();
console.log(`ready ${db.name}`);
const failed = (error: unknown): void => console.log(`error ${String((error as Error)?.message ?? error).split('\n')[0]}`);
for await (const line of createInterface({ input: process.stdin })) {
  if (line === 'query') {
    await db.one('select 1 as ok').then(() => console.log('ok'), failed);
  } else if (line === 'drop') {
    await db.drop().then(() => console.log('dropped'), failed);
    break;
  }
}
process.exit(0);
