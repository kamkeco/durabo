// The idle tick without flow control (E09 round 4): on an installation that never had a flow setting,
// tick's flow job exits after reading its own row; on one whose settings were all removed, after five
// probes of empty index heads; and the waits,
// schedules and cascade jobs run on generic plans, as the hot-path jobs do, so an idle call plans
// nothing afresh (bench gate: tick_idle_buffers).

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers } from '../claims/helpers.ts';
import { Engine } from '../engine/helpers.ts';

// The flow job alone, under tick's planner settings (490_tick_api.sql).
const FLOW = "select ripresa.tick_flow(ripresa.now(), clock_timestamp() + interval '100 ms', 64)";

test.describe('the idle tick', () => {
  test('without flow control the flow job exits early, at a few buffers; with a limit it runs in full', async ({ db }) => {
    const e = await Engine.open(db);
    for (const s of ['jit = off', 'enable_seqscan = off', 'enable_bitmapscan = off', 'enable_sort = off']) await e.query(`set ${s}`);
    for (let i = 0; i < 12; i++) await e.tick();
    const idle = Math.min(await callBuffers(e.client, FLOW), await callBuffers(e.client, FLOW));
    expect(idle).toBeLessThanOrEqual(5);
    // A limit makes the job do its whole round again: more probes.
    await e.putQueue('q', { max_running: 2 });
    for (let i = 0; i < 12; i++) await e.tick();
    const limited = Math.min(await callBuffers(e.client, FLOW), await callBuffers(e.client, FLOW));
    expect(limited).toBeGreaterThan(idle);
    // Removed again, the limit's row is gone and its removal swept: five probes more than never.
    await e.putQueue('q', { max_running: null });
    for (let i = 0; i < 3; i++) await e.tick();
    expect(await e.query('select 1 from ripresa.flow_removed')).toEqual([]);
    const removed = Math.min(await callBuffers(e.client, FLOW), await callBuffers(e.client, FLOW));
    expect(removed).toBeLessThanOrEqual(idle + 12);
    expect(removed).toBeLessThan(limited);
  });

  test('with rate buckets and nothing due, the flow job costs what it did without them (rates, E09 round 2)', async ({ db }) => {
    const e = await Engine.open(db);
    for (const s of ['jit = off', 'enable_seqscan = off', 'enable_bitmapscan = off', 'enable_sort = off']) await e.query(`set ${s}`);
    for (let i = 0; i < 12; i++) await e.tick();
    const idle = Math.min(await callBuffers(e.client, FLOW), await callBuffers(e.client, FLOW));
    // A rate whose buckets hold nothing: the job's early exit, whatever their number.
    await e.putQueue('r', { rate_limit: 1000, rate_limit_per_key: 1000 });
    for (let i = 0; i < 20; i++) await e.enqueue('r', 'job', i, { concurrency_key: `k${i}` });
    await e.claim('r', { limit: 20 });
    await e.query(`insert into ripresa.flow_rates (id, shard, queue, key, tat, created_at)
      select -g, 0, 'r', 'other' || g, 0, now() from generate_series(1, 1000) as g`);
    for (let i = 0; i < 3; i++) await e.tick();
    const rates = Math.min(await callBuffers(e.client, FLOW), await callBuffers(e.client, FLOW));
    expect(rates).toBeLessThanOrEqual(idle + 12);
    // Beside a slot limit, the full round: path 1 adds one probe of flow_rates_due's head, and
    // tick's next due time one more.
    await e.putQueue('q', { max_running: 2 });
    for (let i = 0; i < 12; i++) await e.tick();
    const limited = Math.min(await callBuffers(e.client, FLOW), await callBuffers(e.client, FLOW));
    await e.query("delete from ripresa.flow_rates where queue = 'r'");
    await e.putQueue('r', { rate_limit: null, rate_limit_per_key: null });
    for (let i = 0; i < 3; i++) await e.tick();
    const noRates = Math.min(await callBuffers(e.client, FLOW), await callBuffers(e.client, FLOW));
    expect(limited).toBeLessThanOrEqual(noRates + 4);
  });

  test('the waits, schedules and cascade jobs force generic plans, as the hot-path jobs do', async ({ db }) => {
    const e = await Engine.open(db);
    const rows = await e.query<{ name: string; config: string[] | null }>(`
      select p.proname as name, p.proconfig as config from pg_proc as p
      where p.pronamespace = 'ripresa'::regnamespace
        and p.proname in ('tick_waits', 'tick_schedules', 'tick_cascade', 'tick_flow', 'tick_promote')
      order by p.proname`);
    expect(rows.map((r) => [r.name, (r.config ?? []).includes('plan_cache_mode=force_generic_plan')])).toEqual([
      ['tick_cascade', true], ['tick_flow', true], ['tick_promote', true], ['tick_schedules', true], ['tick_waits', true],
    ]);
  });
});
