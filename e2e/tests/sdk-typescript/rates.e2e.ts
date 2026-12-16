// Rate limits (E09, docs/design/rate-limits.md section 10) with the real TypeScript SDK on the real
// clock: a worker whose capacity is well above the rate keeps a rate-limited queue at its rate, and
// never above it. The fake-clock tests (tests/flow/rates*.e2e.ts) prove the engine's bound; this
// measures the utilization a real worker's cadence of claims and ticks reaches (the rate build's
// review, R2-B3). Wall-clock assertions, so DURABO_E2E_HEAVY=1 only (rules: never assert on
// wall-clock timing in the default suite).
//
// Each case enqueues more than the window can start, starts one worker of concurrency 8, and counts
// the attempts' started_at (the database clock) in a window of WINDOW_S seconds that begins at the
// first start: with N starts a second and burst B, never more than N · WINDOW_S + B, and every 1 s
// sliding window at most N + B (every case). With the burst the design's Done-when uses (B = N),
// at least 0.9 · N · WINDOW_S. A burst smaller than the rate allows little catch-up (beyond B, a
// token not taken at its time is lost), so the worker's cadence (an idle tick at the bucket's due time, then a claim)
// costs utilization; those cases print their measurement (on 2026-11-11, PG17, one TypeScript
// worker polling every 100 ms: 20/s burst 1 started 156 of 200, 50/s burst 5 368 of 500, 20/s
// burst 20 218) and assert only the upper bounds. The unlimited control first shows the worker's
// capacity is far above N.

import { expect } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { HEAVY } from '../claims/helpers.ts';
import { test } from './support.ts';

const RUN = { timeout: 120_000, skip: HEAVY ? false : 'heavy: set DURABO_E2E_HEAVY=1 (wall-clock utilization)' };
const WINDOW_S = 10;
const WORKER = ['--queues', 'rated', '--lease', '30000', '--concurrency', '8', '--poll', '100'];

async function backlog(db: TestDb, n: number): Promise<void> {
  await db.query(
    `select durabo_v1.enqueue('rated', 'quick', '{}') from generate_series(1, $1)`,
    [n],
  );
}

/** Attempts started in [first, first + WINDOW_S s), and the most in any 1 s sliding window. */
async function starts(db: TestDb): Promise<{ total: number; peak: number }> {
  return db.one<{ total: number; peak: number }>(
    `with s as (select a.started_at as at from durabo_test.attempts as a),
          w as (select s.at from s where s.at < (select min(at) from s) + make_interval(secs => $1))
     select (select count(*)::int from w) as total,
            (select coalesce(max((select count(*) from w as y where y.at >= x.at and y.at < x.at + interval '1 second')), 0)::int from w as x) as peak`,
    [WINDOW_S],
  );
}

async function waitWindow(db: TestDb): Promise<void> {
  // Quick tasks move to history during the window. Include finished attempts in both queries
  // so the first start stays fixed even after the worker empties the queue.
  await expect
    .poll(
      async () => (await db.one<{ done: boolean }>(
        `select coalesce(durabo.now() >= min(started_at) + make_interval(secs => $1 + 1), false) as done from durabo_test.attempts`, [WINDOW_S])).done,
      { timeout: (WINDOW_S + 30) * 1000, interval: 500 },
    )
    .toBe(true);
}

test.describe('typescript sdk: rate limits on the real clock (heavy)', () => {
  test('unlimited control: one worker of concurrency 8 starts far more than the rates below', RUN, async ({ db, typescript }) => {
    await backlog(db, 3000);
    await typescript.worker(WORKER);
    await waitWindow(db);
    const s = await starts(db);
    console.log('measurement', JSON.stringify({ unlimited: true, window_s: WINDOW_S, ...s }));
    expect(s.total).toBeGreaterThan(4 * 20 * WINDOW_S);
  });

  for (const [n, burst] of [[20, 1], [20, 20], [50, 5]] as const) {
    const full = burst >= n;
    test(`rate ${n} a second, burst ${burst}: ${full ? 'starts at the rate within 10%, ' : ''}never above it in the window or any second`, RUN, async ({ db, typescript }) => {
      await db.query(`select * from durabo_v1.put_queue('rated', $1::jsonb)`, [JSON.stringify({ rate_limit: n, rate_burst: burst })]);
      await backlog(db, 2 * n * WINDOW_S);
      await typescript.worker(WORKER);
      await waitWindow(db);
      const s = await starts(db);
      const held = await db.one<{ n: number }>("select count(*)::int as n from durabo.tasks where state = 'held'");
      console.log('measurement', JSON.stringify({ n, burst, window_s: WINDOW_S, ...s, held_now: held.n }));
      expect({ n, burst, total: (!full || s.total >= Math.floor(0.9 * n * WINDOW_S)) && s.total <= n * WINDOW_S + burst, peak: s.peak <= n + burst }).toEqual({
        n, burst, total: true, peak: true,
      });
    });
  }
});
