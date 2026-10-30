// Hot-path review, F5: SKIP LOCKED alone doesn't bound a claim. A claim gives up after 100 heads it
// couldn't take, so heads another transaction holds can't turn it into a walk of the backlog, and
// its rows carry more = true, telling the SDK to claim again at once.

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers, claimSql, growBacklog, HEAVY, lit, record, T0 } from './helpers.ts';

const CAPS = [{ task: 'job', version: 1 }];
// 100,000 locked heads with RIPRESA_E2E_HEAVY=1 (the review's shape); 10,000 by default.
const BIG = HEAVY ? 100_000 : 10_000;

test.describe('locked heads', () => {
  test(`a claim behind 1,000 and ${BIG.toLocaleString('en')} locked heads touches about the same buffers and returns at once`, { timeout: HEAVY ? 600_000 : 120_000 }, async ({
    db,
  }) => {
    const s = await db.session();
    await s.query(`set ripresa.fake_now = ${lit(T0)}`);
    await s.query("select ripresa_v1.put_queue('q', '{}')");
    const holder = await db.session();
    const measure = async (rows: number) => {
      await holder.query('begin');
      await holder.query("select 1 from ripresa.tasks where state = 'ready' for update");
      const buffers = await callBuffers(s, claimSql('q', CAPS, 1));
      await s.query('begin');
      const { rows: claimed } = await s.query(claimSql('q', CAPS, 1));
      await s.query('rollback');
      await holder.query('rollback');
      record({ test: 'claim behind locked heads', rows, buffers });
      return { buffers, claimed };
    };
    await growBacklog(s, { queue: 'q', series: 1, state: 'ready', version: 1, runAt: `${lit(T0)}::timestamptz - g * interval '1 ms'` }, 0, 1_000);
    const small = await measure(1_000);
    await growBacklog(s, { queue: 'q', series: 1, state: 'ready', version: 1, runAt: `${lit(T0)}::timestamptz - g * interval '1 ms'` }, 1_000, BIG);
    await s.query('vacuum analyze ripresa.tasks');
    const big = await measure(BIG);
    // Nothing claimed: the give-up row (contract section 5).
    for (const c of [small.claimed, big.claimed]) expect(c.map((r) => [r.task_id, r.more])).toEqual([[null, true]]);
    // 100 heads at about 17 buffers each (the lock attempt and the next head's probe): the walk
    // past all 1,000 would cost about 17,000.
    expect(small.buffers).toBeLessThanOrEqual(2_500);
    expect(big.buffers).toBeLessThanOrEqual(small.buffers * 1.2);
  });

  test('a claim that gives up on locked heads returns what it took, flagged to claim again at once', async ({ db }) => {
    const s = await db.session();
    await s.query(`set ripresa.fake_now = ${lit(T0)}`);
    await s.query("select ripresa_v1.put_queue('q', '{}')");
    await growBacklog(s, { queue: 'q', series: 2, state: 'ready', version: 1, runAt: `${lit(T0)}::timestamptz - (1000 - g) * interval '1 ms'` }, 0, 300);
    const holder = await db.session();
    await holder.query('begin');
    // Heads 4 to 153 in claim order are held; 1 to 3 and 154 on are free.
    await holder.query(`select 1 from ripresa.tasks where id = any (array(
      select id from ripresa.tasks where state = 'ready' order by claim_rank, run_at, id offset 3 limit 150)) for update`);
    const { rows: first } = await s.query<{ task_id: string; more: boolean }>(claimSql('q', CAPS, 10));
    expect(first.map((r) => r.more)).toEqual([true, true, true]);
    await holder.query('rollback');
    // Claimed again at once, it finds the rest.
    const { rows: second } = await s.query<{ more: boolean }>(claimSql('q', CAPS, 10));
    expect(second).toHaveLength(10);
    expect(second.every((r) => r.more === false)).toBe(true);
  });
});
