// A worker process for chaos.e2e.ts: claims one task at a time from queue q with 2 s leases, records
// the attempt in the side-effect ledger (e2e.fx, on a connection of its own), works 0 to 40 ms, and
// ends the attempt at random: complete (mostly), a retryable failure, a release or a short sleep. The
// test kills it with SIGKILL at any point and starts another.
//
//   node chaos-worker.ts <url> <seed>

import pg from 'pg';

const [url, seedArg] = process.argv.slice(2);
if (url === undefined) {
  console.error('usage: node chaos-worker.ts <url> <seed>');
  process.exit(64);
}
let seed = Number(seedArg ?? 1) >>> 0 || 1;
const rand = () => {
  seed ^= seed << 13;
  seed ^= seed >>> 17;
  seed ^= seed << 5;
  return (seed >>> 0) / 4294967296;
};
const CAPS = JSON.stringify([{ task: 'job', version: 1 }]);
const WORKER = crypto.randomUUID();

const db = new pg.Client({ connectionString: url, application_name: 'chaos-worker' });
const fx = new pg.Client({ connectionString: url, application_name: 'chaos-worker-fx' });
await db.connect();
await fx.connect();
await db.query("set default_transaction_isolation = 'read committed'");
console.log('ready');

for (;;) {
  const { rows } = await db.query<{ task_id: string | null; epoch: string; lease_token: string }>(
    'select task_id, epoch, lease_token from ripresa_v1.claim($1, $2, $3, 1, 2000)', [WORKER, 'q', CAPS]);
  const c = rows[0];
  if (c === undefined || c.task_id === null) {
    await new Promise((r) => setTimeout(r, 5 + rand() * 20));
    continue;
  }
  await fx.query("select e2e.fx_record($1, 'start', $2, $3, $4)", [`run:${c.task_id}`, c.task_id, c.epoch, process.pid]);
  await new Promise((r) => setTimeout(r, rand() * 40));
  const roll = rand();
  const l = [c.task_id, c.epoch, c.lease_token];
  if (roll < 0.8) {
    const { rows: done } = await db.query<{ s: string }>("select ripresa_v1.complete($1, $2, $3, 'null'::jsonb) as s", l);
    if (done[0]?.s === 'ok') await fx.query("select e2e.fx_record($1, 'done', $2, $3, $4)", [`run:${c.task_id}`, c.task_id, c.epoch, process.pid]);
  } else if (roll < 0.88) {
    await db.query("select * from ripresa_v1.fail($1, $2, $3, '{\"type\": \"Boom\", \"message\": \"boom\"}'::jsonb, true)", l);
  } else if (roll < 0.94) {
    await db.query('select * from ripresa_v1.release($1, $2, $3)', l);
  } else {
    await db.query("select * from ripresa_v1.sleep($1, $2, $3, 0, 'nap', null, 100)", l).catch(() => undefined);
  }
}
