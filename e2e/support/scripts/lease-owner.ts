// A run that owns one test database and takes orders on stdin, so that a harness test can cut its
// lease connection while it's paused. Prints "ready <database>"; then "query" runs a statement on
// the database and prints "ok" or "error <message>", and "drop" tears the database down as the db
// fixture does, prints "dropped" or "error <message>", and exits. On the pool: "fill" checks out
// every pool connection and starts one more acquisition, which prints "ninth ok" or "ninth error
// <message>" once it settles, and prints "filled"; "pool" (pool.query) and "connect"
// (pool.connect) each create table public.foreign_write and print "ok" or "error <message>".
// "read" starts a read of public.locked with a signal and prints "reading"; "abort" aborts it,
// and prints "ok" or "error <message>" once it settles.

import { createInterface } from 'node:readline';

import type pg from 'pg';

import { createTestDb } from '../../fixtures/db.ts';

const db = await createTestDb();
console.log(`ready ${db.name}`);
const failed =
  (prefix = '') =>
  (error: unknown): void =>
    console.log(`${prefix}error ${String((error as Error)?.message ?? error).split('\n')[0]}`);
const held: pg.PoolClient[] = [];
let reading: { controller: AbortController; read: Promise<unknown> } | undefined;
const FOREIGN_WRITE = 'create table public.foreign_write (n int)';
for await (const line of createInterface({ input: process.stdin })) {
  if (line === 'query') {
    await db.one('select 1 as ok').then(() => console.log('ok'), failed());
  } else if (line === 'fill') {
    for (let i = 0; i < 8; i += 1) held.push(await db.pool.connect());
    db.pool.connect().then((client) => {
      client.release();
      console.log('ninth ok');
    }, failed('ninth '));
    console.log('filled');
  } else if (line === 'read') {
    const controller = new AbortController();
    reading = { controller, read: db.query('select count(*) from public.locked /* owner read */', [], { signal: controller.signal }) };
    reading.read.catch(() => {});
    console.log('reading');
  } else if (line === 'abort') {
    reading?.controller.abort(new Error('the owner gave up'));
    await reading?.read.then(() => console.log('ok'), failed());
  } else if (line === 'pool') {
    await db.pool.query(FOREIGN_WRITE).then(() => console.log('ok'), failed());
  } else if (line === 'connect') {
    await db.pool
      .connect()
      .then(async (client) => {
        try {
          await client.query(FOREIGN_WRITE);
        } finally {
          client.release();
        }
      })
      .then(() => console.log('ok'), failed());
  } else if (line === 'drop') {
    await db.drop().then(() => console.log('dropped'), failed());
    break;
  }
}
process.exit(0);
