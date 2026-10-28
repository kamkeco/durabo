// Runs SQL on its own connection to DATABASE_URL and prints the last statement's rows as JSON.
//
//   DATABASE_URL=... node pg-query.ts "<sql>"
//
// Exits 1, with the error on stderr, when the SQL fails.

import pg from 'pg';

const sql = process.argv[2];
if (sql === undefined || process.env.DATABASE_URL === undefined) {
  console.error('usage: DATABASE_URL=... node pg-query.ts "<sql>"');
  process.exit(64);
}
const client = new pg.Client({ connectionString: process.env.DATABASE_URL, connectionTimeoutMillis: 10_000 });
try {
  await client.connect();
  const result: pg.QueryResult | pg.QueryResult[] = await client.query(sql);
  const last = Array.isArray(result) ? result.at(-1) : result;
  console.log(JSON.stringify(last?.rows ?? []));
} catch (error) {
  console.error((error as Error).message);
  process.exitCode = 1;
} finally {
  await client.end().catch(() => {});
}
