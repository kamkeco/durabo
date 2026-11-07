// E09's first "done when" (E15's kind of fault): randomised load with worker crashes, real processes
// killed with SIGKILL mid-work, against the FlowSlots model's invariant I7. Six worker processes
// (chaos-worker.ts) claim tasks of four keys and none under a queue limit and per-key limits, on the
// real clock with 2 s leases, and end attempts at random; the test kills one at random every 150 to
// 600 ms and starts another. A monitor samples I7's catalog queries the whole time (slots never
// over-allocated: tokens + holders - owed = max_running, no more running than the limit plus its
// debt, each holder its task's current attempt), and tick runs as the reaper. Then every worker is
// killed, and once their leases expired one reaper pass frees every slot they held: none stays
// leaked past it. Last, every task finishes, every slot is free, and the ledger (e2e.fx) shows each
// task that succeeded ran. 20 s by default; 10 minutes with RIPRESA_E2E_HEAVY=1 (RIPRESA_E2E_CHAOS_S
// sets it). RIPRESA_E2E_SEED replays the kill schedule.

import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { Engine, Rng, seedFromEnv } from '../engine/helpers.ts';
import { I7_QUERIES } from './helpers.ts';

const HEAVY = process.env.RIPRESA_E2E_HEAVY === '1';
const SECONDS = Number(process.env.RIPRESA_E2E_CHAOS_S ?? (HEAVY ? 600 : 20));
const WORKERS = 6;
// More than the workers finish in the run, so the load lasts to the end.
const TASKS = HEAVY ? 40_000 : 3_000;
const KEYS = ['k0', 'k1', 'k2', 'k3', null] as const;
const WORKER = join(import.meta.dirname, 'chaos-worker.ts');
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

test('worker processes killed at random under load never over-allocate a slot, nor leak one past a reaper pass', { timeout: (SECONDS + 240) * 1000 }, async ({ db, procs, fx }) => {
  const seed = seedFromEnv();
  const rng = new Rng(seed);
  const e = await Engine.openRealClock(db);
  await fx.entries('none');
  await e.putQueue('q', { max_running: 5, max_running_per_key: 2, default_max_attempts: 1000 });
  for (let i = 0; i < TASKS; i += 1000) {
    const items = Array.from({ length: Math.min(1000, TASKS - i) }, (_, j) => {
      const key = KEYS[(i + j) % KEYS.length];
      return { queue: 'q', task: 'job', payload: i + j, options: key === null ? {} : { concurrency_key: key } };
    });
    await e.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify(items)]);
  }
  let n = 0;
  const start = async () => {
    const p = await procs.node(`worker-${n}`, WORKER, [db.url, String(seed + n)]);
    n++;
    await p.waitForLine('ready', { timeoutMs: 30_000 });
    return p;
  };
  const workers = await Promise.all(Array.from({ length: WORKERS }, start));
  const monitor = await Engine.openRealClock(db);
  const violations: string[] = [];
  let samples = 0;
  let maxRunning = 0;
  let running = true;
  const sampler = (async () => {
    while (running) {
      for (const [name, sql] of Object.entries(I7_QUERIES)) {
        // 'running' and 'token_beside_debt' hold only between steps of a run without limit changes
        // and without a claim in flight; the rest hold at every commit.
        if (name === 'running' || name === 'token_beside_debt') continue;
        const rows = await monitor.query(sql);
        if (rows.length > 0) violations.push(`${name}: ${JSON.stringify(rows)}`);
      }
      const [r] = await monitor.query<{ n: number }>("select coalesce(max(n), 0)::int as n from (select count(*) as n from ripresa.tasks where queue = 'q' and state = 'running' and flow_key is not null group by flow_key) as x");
      maxRunning = Math.max(maxRunning, r?.n ?? 0);
      samples++;
      await monitor.tick();
      await sleep(20);
    }
  })();
  const until = Date.now() + SECONDS * 1000;
  let kills = 0;
  while (Date.now() < until && violations.length === 0) {
    await sleep(rng.int(150, 600));
    const i = rng.int(0, workers.length - 1);
    workers[i]?.signal('SIGKILL');
    kills++;
    workers[i] = await start();
  }
  running = false;
  await sampler;
  expect(violations, `seed ${seed}`).toEqual([]);
  // Every worker killed: once their 2 s leases expired, one reaper pass frees every slot of an
  // expired holder, and the slots left belong to suspended tasks that keep them (none here) or to
  // running tasks with live leases (none: no worker is left).
  for (const w of workers) w.signal('SIGKILL');
  await sleep(2_500);
  const [orphaned] = await e.query<{ n: number }>(`select count(*)::int as n from ripresa.flow_slots as s
    join ripresa.tasks as t on t.id = s.task_id where t.state = 'running'`);
  await e.tick();
  expect(await e.query(`select s.task_id from ripresa.flow_slots as s
    join ripresa.tasks as t on t.id = s.task_id where t.state = 'running'`), `seed ${seed}: slots leaked past one reaper pass`).toEqual([]);
  // The drain: the test claims and completes the rest.
  for (let round = 0; round < 2_000; round++) {
    const [open] = await e.query<{ n: number }>("select count(*)::int as n from ripresa.tasks where queue = 'q' and state not in ('succeeded', 'failed', 'cancelled')");
    if (open?.n === 0) break;
    await e.tick();
    for (const c of await e.claim('q', { limit: 10, leaseMs: 60_000 })) if (c.task_id !== null) await e.complete({ task_id: c.task_id, epoch: c.epoch, lease_token: c.lease_token });
    if (round % 20 === 19) await sleep(100);
  }
  expect(await e.query("select state, count(*)::int as n from ripresa.tasks where queue = 'q' and state not in ('succeeded', 'failed') group by state"), `seed ${seed}`).toEqual([]);
  expect(await e.query('select count(*)::int as n from ripresa.flow_slots'), `seed ${seed}`).toEqual([{ n: 0 }]);
  for (const [name, sql] of Object.entries(I7_QUERIES)) expect(await e.query(sql), `seed ${seed}: ${name}`).toEqual([]);
  // The ledger: the workers ran tasks (a 'start' per attempt they began), and every 'done' they
  // recorded is a task that succeeded.
  const [ledger] = await e.query<{ starts: number; done: number; wrong: number }>(`
    select (select count(*)::int from e2e.fx where phase = 'start') as starts,
           (select count(*)::int from e2e.fx where phase = 'done') as done,
           (select count(*)::int from e2e.fx as f join ripresa.tasks as t on t.id::text = f.task_id
            where f.phase = 'done' and t.state <> 'succeeded') as wrong`);
  console.log(JSON.stringify({ seed, seconds: SECONDS, kills, samples, maxRunning, tasks: TASKS, slotsOfKilledWorkers: orphaned?.n, ...ledger }));
  expect(ledger?.starts).toBeGreaterThan(0);
  expect(ledger?.wrong).toBe(0);
  expect(kills).toBeGreaterThan(SECONDS / 2);
  expect(maxRunning).toBeLessThanOrEqual(2);
});
