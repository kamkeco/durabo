// E17: measure the two jobs alone. A full tick also folds metrics from the load.
import { expect, test } from '../../fixtures/index.ts';
import { HEAVY, p50, steadyBuffers } from '../claims/helpers.ts';
import { Engine } from '../engine/helpers.ts';

const sizes = HEAVY ? [1_000_000, 10_000_000] : [1_000, 10_000];
const args = "(ripresa.now(), clock_timestamp() + interval '100 milliseconds', 4)";
const cursor = `ripresa.tick_retention${args}`;
const buckets = `ripresa.tick_buckets${args}`;
const pass = `select ${cursor} as retention, ${buckets} as buckets`;

async function measure(e: Engine, finished: number) {
  await e.query('vacuum analyze ripresa.tasks, ripresa.finished, ripresa.retention_due');
  expect(await e.one(`select count(*)::int as n from ripresa.finished
                      where state = 'succeeded' and expire_at > ripresa.now()`)).toEqual({ n: finished });
  for (let i = 0; i < 6; i++) await e.query(pass);
  const report = await e.one(pass);
  expect(report.retention).toMatchObject({ deleted: 0, errors: 0, more: false, fence_published: false });
  expect(report.buckets).toMatchObject({ created: 0, closed: 0, retired: 0, dropped: 0, errors: 0, more: false });
  const buffers = {
    cursor: await steadyBuffers(e.client, `select ${cursor}`),
    buckets: await steadyBuffers(e.client, `select ${buckets}`),
    pass: await steadyBuffers(e.client, pass),
  };
  // Client latency is indicative on shared machines. Gate on the steady buffer cost.
  console.log(`empty retention: ${finished} finished, ${JSON.stringify(buffers)} buffers, pass p50 ${await p50(e.client, pass)} ms`);
  return buffers;
}

test(`empty retention reads the same buffers at 0, ${sizes.join(' and ')} finished tasks`, { timeout: HEAVY ? 1_800_000 : 120_000 }, async ({ db }) => {
  const e = await Engine.open(db);
  // Use the installed buckets even when the template is old. No bucket is ready to close.
  const { start } = await e.one<{ start: Date }>('select min(lo) as start from ripresa.history_buckets where id > 0');
  await e.setNow(start);
  await e.putQueue('q', { retention_ms: 604_800_000 });
  // Job 73 runs at READ COMMITTED only. Use tick's planner settings for both jobs.
  for (const setting of ["default_transaction_isolation = 'read committed'", 'jit = off', 'enable_seqscan = off', 'enable_bitmapscan = off', 'enable_sort = off']) {
    await e.query(`set ${setting}`);
  }
  const empty = await measure(e, 0);

  // As in metrics/scrape: enqueue, then let the final UPDATE route into the finished partition.
  await e.query(`select count(*) from generate_series(1, 1000) g,
                   lateral ripresa_v1.enqueue('q', 'job', jsonb_build_object('g', g), '{}') x`);
  await e.query(`update ripresa.tasks set state = 'succeeded', entered_by = 's', entered_at = ripresa.now(),
                   finished_at = ripresa.now(), expire_at = ripresa.now() + interval '7 days' where state = 'ready'`);
  // Scale the routed row in 100k batches without paying for ten million individual transitions.
  // This queue expires with its bucket, so the row has no cursor entry or other side rows.
  await e.query('create temp table seed as select * from ripresa.finished where not row_delete limit 1');
  let have = 1_000;
  for (const n of sizes) {
    while (have < n) {
      const end = Math.min(have + 100_000, n);
      await e.query(`insert into ripresa.finished
        select f.* from seed, generate_series($1::int, $2::int) g,
          lateral (select ('00000000-0000-7000-8000-' || lpad(to_hex(g), 12, '0'))::uuid as id) x,
          lateral jsonb_populate_record(seed, jsonb_build_object('id', x.id, 'root_id', x.id)) f`, [have + 1, end]);
      have = end;
    }
    expect(await measure(e, n)).toEqual(empty);
  }
  // Keep the invariant fixture's teardown within its deadline after the synthetic load.
  if (HEAVY) await e.query('truncate ripresa.finished');
});
