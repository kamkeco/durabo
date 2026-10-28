// Tears its test database down as the db fixture does, but holds the DROP statement back, once
// every check before it has passed, until a line "go" on stdin: so a harness test can cut its lease
// connection and replace the database right then (the workbench's third review, R3-2). Prints
// "ready <database>", then "holding the drop", then "dropped" or "error <message>", and exits 0.
// Nothing but the moment the DROP is submitted is changed: the statements are pg's own.

import { createInterface } from 'node:readline';

import pg from 'pg';

import { createTestDb } from '../../fixtures/db.ts';

const db = await createTestDb();
console.log(`ready ${db.name}`);
const drop = `drop database if exists "${db.name}" with (force)`;
const go = new Promise<void>((resolve) => {
  createInterface({ input: process.stdin }).on('line', (line) => {
    if (line === 'go') resolve();
  });
});
type Query = (this: pg.Client, ...args: unknown[]) => unknown;
const prototype = pg.Client.prototype as unknown as { query: Query };
const query = prototype.query;
prototype.query = function (this: pg.Client, ...args: unknown[]): unknown {
  if (args[0] !== drop) return query.apply(this, args);
  console.log('holding the drop');
  return go.then(() => query.apply(this, args));
};
await db.drop().then(
  () => console.log('dropped'),
  (error: unknown) => console.log(`error ${String((error as Error)?.message ?? error).split('\n')[0]}`),
);
process.exit(0);
