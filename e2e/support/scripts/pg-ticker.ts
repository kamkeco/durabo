// A stand-in worker for the network-fault harness tests: a loop of queries over DATABASE_URL.
//
//   DATABASE_URL=... node pg-ticker.ts [--interval <ms>] [--sql <statement>]
//
// Prints "connected <backend pid>" on each (re)connection, "tick <n> fake_now=<value>" after
// each query, and "error: <message>" when the connection fails, then reconnects. With --sql it
// runs that statement instead, such as "select * from ripresa_v1.tick()", and prints
// "tick <n> <rows as JSON>".

import pg from 'pg';

const url = process.env.DATABASE_URL;
if (url === undefined) throw new Error('DATABASE_URL is not set');
const at = process.argv.indexOf('--interval');
const interval = at >= 0 ? Number(process.argv[at + 1]) : 50;
const sqlAt = process.argv.indexOf('--sql');
const sql = sqlAt >= 0 ? process.argv[sqlAt + 1] : undefined;
const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

let n = 0;
for (;;) {
  const client = new pg.Client({ connectionString: url, connectionTimeoutMillis: 2_000 });
  client.on('error', () => {});
  try {
    await client.connect();
    const { rows } = await client.query<{ pid: number }>('select pg_backend_pid() as pid');
    console.log(`connected ${rows[0]?.pid}`);
    for (;;) {
      n += 1;
      if (sql !== undefined) {
        const { rows: out } = await client.query(sql);
        console.log(`tick ${n} ${JSON.stringify(out)}`);
        await sleep(interval);
        continue;
      }
      const result = await client.query<{ n: number; fake_now: string | null }>(
        "select $1::int as n, nullif(current_setting('ripresa.fake_now', true), '') as fake_now",
        [n],
      );
      console.log(`tick ${result.rows[0]?.n} fake_now=${result.rows[0]?.fake_now}`);
      await sleep(interval);
    }
  } catch (error) {
    console.log(`error: ${(error as Error).message || (error as { code?: string }).code}`);
    await client.end().catch(() => {});
    await sleep(200);
  }
}
