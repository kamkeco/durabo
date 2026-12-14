// A worker process for rates-heavy.e2e.ts: claims up to <batch> tasks at a time from each of its
// queues in turn, with 10-minute leases, and completes what it claimed at once, in one statement.
// A round in which every queue's claim came back empty sleeps 2 to 10 ms. It runs until the test
// kills it; a failed call is printed and ends the process with status 1, so the test sees it.
//
//   node rates-worker.ts <url> <queues, comma-separated> <batch>

import pg from 'pg';

const [url, queuesArg, batchArg] = process.argv.slice(2);
if (url === undefined || queuesArg === undefined) {
  console.error('usage: node rates-worker.ts <url> <queues> <batch>');
  process.exit(64);
}
const queues = queuesArg.split(',');
const batch = Number(batchArg ?? 100);
const CAPS = JSON.stringify([{ task: 'job', version: 1 }]);
const WORKER = crypto.randomUUID();

const db = new pg.Client({ connectionString: url, application_name: 'rates-worker' });
await db.connect();
await db.query("set default_transaction_isolation = 'read committed'");
console.log('ready');

try {
  for (;;) {
    let got = 0;
    for (const q of queues) {
      const { rows } = await db.query<{ task_id: string; epoch: string; lease_token: string }>(
        'select task_id, epoch, lease_token from ripresa_v1.claim($1, $2, $3, $4, 600000) where task_id is not null',
        [WORKER, q, CAPS, batch]);
      if (rows.length === 0) continue;
      got += rows.length;
      await db.query(
        `select count(*) from unnest($1::uuid[], $2::bigint[], $3::uuid[]) as c (id, epoch, token),
           lateral ripresa_v1.complete(c.id, c.epoch, c.token, 'null'::jsonb) as s`,
        [rows.map((r) => r.task_id), rows.map((r) => r.epoch), rows.map((r) => r.lease_token)]);
    }
    if (got === 0) await new Promise((r) => setTimeout(r, 2 + Math.random() * 8));
  }
} catch (error) {
  console.error(`rates-worker: ${String(error)}`);
  process.exit(1);
}
