// The FlowRates and FlowRatesJoint models against the SQL (E09, docs/design/rate-limits.md section 7;
// specs/FlowRates.tla, specs/FlowRatesJoint.tla): a seeded random walk drives the engine through the
// models' paths on a test clock (the park, the due time, admission by the job, by the claim and by
// the visit, no overtaking, exits, a held task stranded without a due time, and removal) under a
// queue's rate and a per-key rate, and checks the models' invariants on the rows after every step:
// TokensBounded (no shard's debt beyond its share of the burst), AdmittedWithinBurst, no task held
// by a missing bucket, after each tick no bucket holding tasks without a due time (NeverStranded);
// at the end StartsWithinRateQ and StartsWithinRateK on the starts' own times, multiplied out, and
// HeldEventuallyRuns (every task starts once the clock runs on).

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine } from '../engine/helpers.ts';
import { lease } from './helpers.ts';

const SETTINGS = { rate_limit: 20, rate_burst: 4, rate_limit_per_key: 5, rate_burst_per_key: 2 };
const KEYS = ['a', 'b', 'c', null] as const;

/** A seeded PRNG (mulberry32), so a failing walk can be replayed. */
function prng(seed: number): () => number {
  let s = seed >>> 0;
  return () => {
    s = (s + 0x6d2b79f5) >>> 0;
    let t = s;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/** The invariants that hold in every state, as rows that break them. */
async function violations(e: Engine): Promise<Record<string, unknown[]>> {
  const checks: Record<string, string> = {
    // A take is allowed only with debt <= (share - 1)·T·S, so after it debt <= share·T·S.
    tokens_bounded: `
      select r.key, r.shard, r.tat - ripresa.flow_rate_us(ripresa.fence_now()) as debt
      from ripresa.flow_rates as r join ripresa.queues as q on q.name = r.queue
      cross join lateral (select case when r.key = '' then q.rate_limit else q.rate_limit_per_key end as l,
                                 coalesce(case when r.key = '' then q.rate_interval_ms else q.rate_interval_ms_per_key end, 1000) as i,
                                 coalesce(case when r.key = '' then q.rate_burst else q.rate_burst_per_key end,
                                          case when r.key = '' then q.rate_limit else q.rate_limit_per_key end) as b) as s
      cross join lateral (select ripresa.flow_rate_shards(s.l, s.i, s.b) as n) as sh
      where s.l is not null and r.shard < sh.n
        and r.tat - ripresa.flow_rate_us(ripresa.fence_now()) > ripresa.flow_rate_share(s.b, sh.n, r.shard) * ripresa.flow_rate_t(s.l, s.i) * sh.n`,
    admitted_within_burst: `
      select coalesce(t.flow_key, '') as key, count(*) from ripresa.tasks as t
      where t.queue = 'q' and t.rate_admitted and t.state in ('ready', 'held')
      group by grouping sets ((), (t.flow_key))
      having count(*) > case when grouping(t.flow_key) = 1 then ${SETTINGS.rate_burst} else ${SETTINGS.rate_burst_per_key} end
         and (grouping(t.flow_key) = 1 or t.flow_key is not null)`,
    held_by_nothing: `
      select t.id from ripresa.tasks as t
      where t.state = 'held' and not exists (select 1 from ripresa.flow_rates as r where r.id = t.held_by)
        and not exists (select 1 from ripresa.flow_keys as k where k.id = t.held_by)`,
    admitted_rate_held: `
      select t.id from ripresa.tasks as t join ripresa.flow_rates as r on r.id = t.held_by and r.shard = 0
      where t.state = 'held' and t.rate_admitted`,
  };
  const out: Record<string, unknown[]> = {};
  for (const [name, sql] of Object.entries(checks)) {
    const rows = await e.query(sql);
    if (rows.length > 0) out[name] = rows;
  }
  return out;
}

/** Buckets holding tasks without a due time: none right after a tick (the visit gives each one). */
async function stranded(e: Engine): Promise<unknown[]> {
  return e.query(`select r.key from ripresa.flow_rates as r
    where r.shard = 0 and r.held_due is null and exists (select 1 from ripresa.tasks as t where t.state = 'held' and t.held_by = r.id)`);
}

/** Windows of starts (µs, exact) that break m·I <= L·w + B·I, for the starts of one bucket. */
function overRate(us: bigint[], limit: number, intervalMs: number, burst: number): string[] {
  const bad: string[] = [];
  const I = BigInt(intervalMs) * 1000n;
  for (let i = 0; i < us.length; i++) {
    for (let j = i; j < us.length; j++) {
      const w = (us[j] as bigint) - (us[i] as bigint);
      if (BigInt(j - i + 1) * I > BigInt(limit) * w + BigInt(burst) * I) bad.push(`${i}..${j}`);
    }
  }
  return bad;
}

test.describe('rate limits: the models against the SQL', () => {
  for (const seed of [1, 2, 3]) {
    test(`a random walk (seed ${seed}) through the models' paths keeps their invariants on the rows`, { timeout: 240_000 }, async ({ db }) => {
      const rnd = prng(seed);
      const pick = <T>(xs: readonly T[]): T => xs[Math.floor(rnd() * xs.length)] as T;
      const e = await Engine.open(db);
      await e.putQueue('q', SETTINGS);
      const running: Claimed[] = [];
      const seen = new Set<string>();
      for (let step = 0; step < 400; step++) {
        const r = rnd();
        let action: string;
        if (r < 0.25) {
          action = 'enqueue';
          for (let k = 0, n = 1 + Math.floor(rnd() * 3); k < n; k++) {
            const key = pick(KEYS);
            seen.add(await e.enqueue('q', 'job', step, key === null ? {} : { concurrency_key: key }));
          }
        } else if (r < 0.5) {
          action = 'claim';
          running.push(...(await e.claim('q', { limit: 1 + Math.floor(rnd() * 4), leaseMs: 600_000 })));
        } else if (r < 0.68) {
          action = 'end';
          const c = running.splice(Math.floor(rnd() * running.length), 1)[0];
          if (c !== undefined) {
            // A release puts the task back to ready: its next start spends again.
            if (rnd() < 0.25) await e.release(lease(c));
            else await e.complete(lease(c));
          }
        } else if (r < 0.84) {
          action = 'advance';
          await e.advance(Math.floor(rnd() * 150));
        } else if (r < 0.95) {
          action = 'tick';
          await e.tick();
          expect(await stranded(e), `step ${step}: after a tick`).toEqual([]);
        } else if (r < 0.98) {
          // Enqueue's hold racing the job's clear (design section 3): a bucket holding tasks left
          // without a due time, for the visit (path 3) to find.
          action = 'strand';
          await e.query(`update ripresa.flow_rates as r set held_due = null
            where r.id = (select r2.id from ripresa.flow_rates as r2 where r2.shard = 0 and r2.held_due is not null
                          order by r2.key limit 1) and r.shard = 0`);
        } else {
          action = 'cancel';
          const row = await e.query<{ id: string }>("select id from ripresa.tasks where queue = 'q' and state in ('ready', 'held') order by id limit 1");
          if (row[0] !== undefined) await e.cancel(row[0].id);
        }
        expect(await violations(e), `step ${step} (${action})`).toEqual({});
      }
      // The paths the walk took: parks, due times, admissions by the job and by claims.
      const entered = await e.one<{ park: number; admit: number }>(
        `select count(*) filter (where entered_by = ripresa.entered_code('park'))::int as park,
                count(*) filter (where entered_by = ripresa.entered_code('admit'))::int as admit
         from ripresa_test.tasks where queue = 'q'`);
      expect(entered.park + entered.admit).toBeGreaterThan(0);
      // HeldEventuallyRuns: with the clock running and workers claiming, every task starts.
      for (let round = 0; round < 400; round++) {
        const left = await e.one<{ n: number }>("select count(*)::int as n from ripresa.tasks where queue = 'q' and state in ('ready', 'held')");
        if (left.n === 0) break;
        await e.advance(250);
        await e.tick();
        for (const c of await e.claim('q', { limit: 10, leaseMs: 600_000 })) await e.complete(lease(c));
        for (const c of running.splice(0)) await e.complete(lease(c));
        expect(await violations(e), `drain ${round}`).toEqual({});
      }
      expect(await e.query("select id, state from ripresa.tasks where queue = 'q' and state in ('ready', 'held')")).toEqual([]);
      // StartsWithinRateQ and StartsWithinRateK, on every start's own time.
      const starts = await e.query<{ key: string | null; us: string }>(
        `select t.flow_key as key, ripresa.flow_rate_us(a.started_at)::bigint::text as us
         from ripresa_test.attempts as a join ripresa_test.tasks as t on t.id = a.task_id
         where t.queue = 'q' order by a.started_at`);
      expect(starts.length).toBeGreaterThan(seen.size * 0.5);
      expect(overRate(starts.map((s) => BigInt(s.us)), SETTINGS.rate_limit, 1000, SETTINGS.rate_burst)).toEqual([]);
      for (const key of ['a', 'b', 'c']) {
        expect(overRate(starts.filter((s) => s.key === key).map((s) => BigInt(s.us)), SETTINGS.rate_limit_per_key, 1000, SETTINGS.rate_burst_per_key), key).toEqual([]);
      }
      // Removal: with tasks held again under both rates, both removed; the job releases every one
      // before the buckets go, and nothing is held by a missing bucket.
      for (const key of KEYS) for (let k = 0; k < 6; k++) await e.enqueue('q', 'job', 'r', key === null ? {} : { concurrency_key: key });
      await e.claim('q', { limit: 30, leaseMs: 600_000 });
      expect((await e.one<{ n: number }>("select count(*)::int as n from ripresa.tasks where queue = 'q' and state = 'held'")).n).toBeGreaterThan(0);
      await e.putQueue('q', { rate_limit: null, rate_limit_per_key: null });
      for (let k = 0; k < 5; k++) {
        await e.tick();
        expect(await violations(e)).toEqual({});
      }
      expect(await e.query("select key from ripresa.flow_rates where queue = 'q'")).toEqual([]);
      expect(await e.query("select id from ripresa.tasks where queue = 'q' and state = 'held'")).toEqual([]);
      expect(await e.query('select queue from ripresa.flow_rates_retire')).toEqual([]);
    });
  }
});
