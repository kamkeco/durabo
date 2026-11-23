// An admitted task keeps its place in claim order (T21; contract: "Flow control (E09)", "Rate
// limits"; docs/design/rate-limits.md section 3, coordinator's decision 2026-11-23, G1b). A ready
// backlog enqueued before a limit holds tasks is parked by claims at most 100 a claim (no
// overtaking), from the head of claim order. What the limit admits meanwhile was parked from that
// head, so with its run_at unchanged it is ahead of the ready backlog still unparked, and the next
// claims start it. When an admission set run_at to its own time (before G1b), the admitted tasks sat
// behind that backlog until claims had parked all of it, and a rate bucket's tokens past its burst
// were lost: 183 a second of 200 over 30 s with a 9,000-task backlog and 8 workers (G1).
//
// Deterministic, on the virtual clock: 4,000 tasks enqueued ready, then 20 steps of 1 s, each a
// tick, then 8 claimers of 100 one after another, each completing at once what it claimed (for a
// slot limit, at the end of the step). Over the 20 steps the starts are within 1% of the limit
// (rate · 20 s, or max_running · 20 for a slot limit, plus the burst), and at every step the tasks
// the limit admitted before its claims are started by them.

import { expect, test } from '../../fixtures/index.ts';
import { CAPS, type Claimed, Engine } from '../engine/helpers.ts';

const BACKLOG = 4_000;
const STEPS = 20;
const CLAIMERS = 8;
const BATCH = 100;
const LIMIT = 100;

const ENQUEUE = `select count(*)::int as n from generate_series(1, $3::int) as g,
  lateral ripresa_v1.enqueue($1::text, 'job', to_jsonb(g), $2::jsonb) as x`;

const SHAPES = [
  { name: "a queue's own rate", settings: { rate_limit: LIMIT, rate_burst: LIMIT }, key: null, burst: LIMIT },
  { name: "a key's rate", settings: { rate_limit_per_key: LIMIT, rate_burst_per_key: LIMIT }, key: 'k', burst: LIMIT },
  { name: "a queue's own slot limit", settings: { max_running: LIMIT }, key: null, burst: 0 },
  { name: "a key's slot limit", settings: { max_running_per_key: LIMIT }, key: 'k', burst: 0 },
] as const;

async function complete(e: Engine, claimed: Claimed[]): Promise<void> {
  if (claimed.length === 0) return;
  await e.query(
    `select count(*) from unnest($1::uuid[], $2::bigint[], $3::uuid[]) as c (id, epoch, token),
       lateral ripresa_v1.complete(c.id, c.epoch, c.token, 'null'::jsonb) as s`,
    [claimed.map((r) => r.task_id), claimed.map((r) => r.epoch), claimed.map((r) => r.lease_token)]);
}

test.describe('an admitted task keeps its place in claim order', () => {
  for (const s of SHAPES) {
    test(`${s.name}, ${BACKLOG} tasks ready before it holds any, ${CLAIMERS} claimers: the starts within 1% of the limit, and what it admitted is started by the next claims`, async ({ db }) => {
      const e = await Engine.open(db);
      const slots = s.burst === 0;
      await e.putQueue('q', s.settings);
      await e.query(ENQUEUE, ['q', JSON.stringify(s.key === null ? {} : { concurrency_key: s.key }), BACKLOG]);
      const perStep: number[] = [];
      const missed: string[] = [];
      let running: Claimed[] = [];
      for (let step = 0; step < STEPS; step++) {
        if (step > 0) await e.advance(1_000);
        await e.tick(5_000);
        // What the limit admitted, before this step's claims: a bucket's rate_admitted tasks, a slot
        // limit's ready tasks it still holds a slot for (held_by kept).
        const admitted = (await e.query<{ id: string }>(
          `select id::text from ripresa.tasks where queue = 'q' and state = 'ready' and (rate_admitted or held_by is not null)`,
        )).map((r) => r.id);
        let started = 0;
        for (let c = 0; c < CLAIMERS; c++) {
          const worker = `00000000-0000-4000-8000-0000000001${String(c).padStart(2, '0')}`;
          const claimed = (await e.claim('q', { worker, caps: CAPS, limit: BATCH, leaseMs: 600_000 }))
            .filter((r) => r.task_id !== null);
          started += claimed.length;
          if (slots) running.push(...claimed);
          else await complete(e, claimed);
        }
        if (slots) {
          await complete(e, running);
          running = [];
        }
        perStep.push(started);
        if (admitted.length > 0) {
          const left = (await e.one<{ n: number }>(
            `select count(*)::int as n from ripresa.tasks where id = any ($1::uuid[]) and state in ('ready', 'held')`,
            [admitted])).n;
          if (left > 0) missed.push(`step ${step}: ${left} of ${admitted.length} admitted not started`);
        }
      }
      const starts = perStep.reduce((a, b) => a + b, 0);
      console.log(`admitted-order: ${JSON.stringify({ shape: s.name, starts, perStep, missed })}`);
      expect(missed, 'the tasks the limit admitted are started by the next claims').toEqual([]);
      expect(starts, 'starts over the steps').toBeGreaterThanOrEqual(Math.ceil(0.99 * STEPS * LIMIT));
      expect(starts, 'starts over the steps').toBeLessThanOrEqual(STEPS * LIMIT + s.burst);
      expect((await e.one<{ n: number }>(
        "select count(*)::int as n from ripresa.tasks where queue = 'q' and state in ('ready', 'held')")).n,
        'demand above the limit throughout').toBeGreaterThan(0);
    });
  }
});
