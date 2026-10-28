// What notifications cost (E07): enqueue throughput of 8 producer sessions, one enqueue per
// transaction, with wake-ups on and off in alternating phases, while a listener receives them.
// NOTIFY serialises committing notifiers on a cluster-wide lock held until the commit ends, so
// the cost grows with commit latency: on a server with fsync on, measure again (E16).

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { Listener, wakeChannels } from './helpers.ts';

const PRODUCERS = 8;
const PHASE_MS = 1_500;
const ROUNDS = 5;

async function phase(producers: pg.Client[], ms: number, tag: string): Promise<number> {
  const stopAt = Date.now() + ms;
  const counts = await Promise.all(
    producers.map(async (client, p) => {
      let n = 0;
      while (Date.now() < stopAt) {
        await client.query({
          name: 'enqueue',
          text: "select ripresa_v1.enqueue('bench', 'job', $1)",
          values: [`{"tag": "${tag}", "producer": ${p}, "n": ${n}}`],
        });
        n++;
      }
      return n;
    }),
  );
  return counts.reduce((a, b) => a + b, 0) / (ms / 1000);
}

const median = (xs: number[]) => [...xs].sort((a, b) => a - b)[Math.floor(xs.length / 2)] ?? 0;

test('notifications cost little enqueue throughput with 8 producer sessions', { timeout: 300_000 }, async ({ db }) => {
  const producers: pg.Client[] = [];
  for (let i = 0; i < PRODUCERS; i++) producers.push(await db.session());
  const channel = (await wakeChannels(db, ['bench'])).get('bench') ?? '';
  const listener = await Listener.open(db, [channel]);
  // Three modes: on; off through the switch (the trigger still runs and finds the switch off);
  // and none, the trigger itself disabled, as a baseline without any of the machinery.
  const mode = async (m: 'on' | 'off' | 'none') => {
    await db.query(`alter table ripresa.tasks ${m === 'none' ? 'disable' : 'enable'} trigger tasks_notify_ready_insert`);
    await db.query('select * from ripresa_v1.configure_notifications(null, $1)', [JSON.stringify({ wake: m === 'on' })]);
  };

  // Warm up every path: plans, caches, the queue's row.
  for (const m of ['none', 'off', 'on'] as const) {
    await mode(m);
    await phase(producers, 1_000, `warm-${m}`);
  }

  const rates = { none: [] as number[], off: [] as number[], on: [] as number[] };
  for (let round = 0; round < ROUNDS; round++) {
    for (const m of ['none', 'off', 'on'] as const) {
      await mode(m);
      rates[m].push(await phase(producers, PHASE_MS, `${m}-${round}`));
    }
  }
  await mode('on');
  const received = listener.seen.filter((n) => n.channel === channel).length;
  const cost = 1 - median(rates.on) / median(rates.off);
  const total = 1 - median(rates.on) / median(rates.none);
  const show = (xs: number[]) => xs.map((x) => x.toFixed(0)).join(' / ');
  console.log(
    `enqueue throughput, ${PRODUCERS} producers, one task per transaction (tasks/s): ` +
      `none ${show(rates.none)}; off ${show(rates.off)}; on ${show(rates.on)}. ` +
      `Median cost of notifying: ${(cost * 100).toFixed(1)}% against the switch off, ` +
      `${(total * 100).toFixed(1)}% against no trigger at all; ${received} wake-ups received`,
  );
  expect(received).toBeGreaterThan(0);
  // Loose on purpose. Alone on the server, the cost measured 1-8%. With the 2 vCPUs saturated by
  // other suites it measured 36-39%: committing notifiers queue on NOTIFY's cluster-wide lock, and
  // each hand-off waits for the scheduler. The report above has the numbers; this bound only
  // catches a pathology, such as per-row work in the trigger.
  expect(cost).toBeLessThanOrEqual(0.6);
});
