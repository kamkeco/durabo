// What flow control costs claims (E09 "no cost to claims", "hot keys"): held tasks are out of the
// ready structure, so a full key with any number of tasks behind it changes nothing in a claim's
// plan or buffers; and claims on one hot key spread over its slot rows instead of queueing on one.

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers, claimSql, HEAVY, lit, p50, planProblems, record, statementPlans, T0 } from '../claims/helpers.ts';
import { Engine } from '../engine/helpers.ts';
import { i7Violations, keyUse, lease } from './helpers.ts';

const CAPS = [{ task: 'job', version: 1 }];
// 1M held tasks with RIPRESA_E2E_HEAVY=1; 10,000 by default.
const BIG = HEAVY ? 1_000_000 : 10_000;

/** Inserts held tasks from + 1 to to of key `key`'s limit, 25,000 rows a statement. */
async function growHeld(e: Engine, keyId: number, key: string, from: number, to: number): Promise<void> {
  for (let start = from; start < to; start += 25_000) {
    await e.query(`
      insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, enqueued_at, root_id, flow_key, held_by)
      select x.id, 'q', 'job', 'held', ${lit(T0)}::timestamptz - interval '1 hour' + g * interval '1 ms', '{}', 1,
        '{"kind": "none"}', ${lit(T0)}::timestamptz - interval '1 hour', x.id, ${lit(key)}, ${keyId}
      from generate_series(${start + 1}, ${Math.min(to, start + 25_000)}) as g
      cross join lateral (select ('00000000-0000-7000-00f1-' || lpad(to_hex(g), 12, '0'))::uuid as id) as x`);
  }
}

test.describe('flow-control costs', () => {
  test(`a claim behind 1,000 and ${BIG.toLocaleString('en')} tasks held by a full key plans index probes and touches about the same buffers`, { timeout: HEAVY ? 1_800_000 : 180_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 1 });
    // The hot key is full: its one slot runs a task. Ready work of another key waits behind it.
    await e.enqueue('q', 'job', 'hot', { concurrency_key: 'hot' });
    const [hot] = await e.claim('q', { limit: 1 });
    expect(hot).toBeDefined();
    await e.enqueue('q', 'job', 'warm', { concurrency_key: 'cold' });
    const [warm] = await e.claim('q', { limit: 1 });
    await e.complete(lease(warm as never));
    for (let i = 0; i < 20; i++) await e.enqueue('q', 'job', i, { concurrency_key: 'cold' });
    const keyId = Number((await e.query<{ id: string }>("select id from ripresa.flow_keys where key = 'hot'"))[0]?.id);
    const sql = claimSql('q', CAPS, 1);
    const measure = async (held: number) => {
      await e.query('vacuum analyze ripresa.tasks');
      const plans = await statementPlans(e.client, sql);
      const buffers = await callBuffers(e.client, sql);
      const ms = await p50(e.client, sql, HEAVY ? 200 : 30);
      record({ test: 'claim behind held tasks', held, buffers, p50_ms: ms });
      return { problems: planProblems(plans), buffers, ms, plans };
    };
    await growHeld(e, keyId, 'hot', 0, 1_000);
    const small = await measure(1_000);
    await growHeld(e, keyId, 'hot', 1_000, BIG);
    const big = await measure(BIG);
    expect(small.problems).toEqual([]);
    expect(big.problems).toEqual([]);
    // The claim reached the flow-control statements: it took the cold key's slot.
    expect(big.plans.some((p) => p.query.includes('ripresa.flow_free'))).toBe(true);
    expect(big.buffers).toBeLessThanOrEqual(small.buffers * 1.2 + 5);
    expect(await keyUse(e, 'hot')).toEqual({ inUse: 1, held: BIG, owed: 0, max: 1 });
    if (HEAVY) expect(big.ms).toBeLessThan(2);
  });

  test('a claim waits for no transaction holding the slot rows of its key, a token being taken or a holder being freed', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 2 });
    for (let i = 0; i < 3; i++) await e.enqueue('q', 'job', i, { concurrency_key: 'k' });
    const [first] = await e.claim('q', { limit: 1 });
    // Another transaction holds the free token (a claim taking it) and the holder row (an exit
    // freeing it): a claim neither waits nor runs the task past the limit; it parks it.
    const other = await Engine.open(db);
    await other.client.query('begin');
    await other.query('select 1 from ripresa.flow_free for update');
    await other.query('delete from ripresa.flow_slots where task_id = $1', [first?.task_id]);
    await e.query("set lock_timeout = '200ms'");
    expect(await e.claim('q', { limit: 2 })).toEqual([]);
    expect(await keyUse(e, 'k')).toMatchObject({ inUse: 1, held: 2 });
    await other.client.query('rollback');
    expect(await e.claim('q', { limit: 2 })).toEqual([]);
    // The token frees nothing by itself: tick's flow job admits one of the held tasks for it.
    await e.tick();
    expect(await e.claim('q', { limit: 2 })).toHaveLength(1);
    expect(await i7Violations(e.client)).toEqual({});
  });

  test('eight claimers on one hot key, measured beside eight keys, never pass its limit', { timeout: 300_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    const LIMIT = 8;
    const TASKS = HEAVY ? 20_000 : 800;
    await e.putQueue('q', { max_running_per_key: LIMIT });
    await e.putQueue('spread', { max_running_per_key: LIMIT });
    for (const [queue, keys] of [['q', 1], ['spread', 8]] as const) {
      const items = Array.from({ length: TASKS }, (_, i) => ({ queue, task: 'job', payload: i, options: { concurrency_key: `k${i % keys}` } }));
      for (let i = 0; i < items.length; i += 1000) {
        await e.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify(items.slice(i, i + 1000))]);
      }
    }
    const run = async (queue: string) => {
      const workers = await Promise.all(Array.from({ length: 8 }, () => Engine.open(db)));
      const pids = await Promise.all(workers.map((w) => w.pid()));
      let done = 0;
      let claims = 0;
      const claimMs: number[] = [];
      let empty = 0;
      let lockWaits = 0;
      const waitKinds = new Set<string>();
      let maxRunning = 0;
      let sampling = true;
      const sampler = (async () => {
        const m = await Engine.open(db);
        while (sampling) {
          const [s] = await m.query<{ waits: number; kinds: string | null; running: number }>(`
            select (select count(*)::int from pg_stat_activity where pid = any ($1) and wait_event_type = 'Lock'
                      and wait_event in ('tuple', 'transactionid', 'advisory') and query like '%claim(%') as waits,
                   (select string_agg(distinct a.wait_event || ': ' || left(a.query, 40) || ' behind '
                        || coalesce((select string_agg(left(b.query, 40), '; ') from pg_stat_activity as b
                                     where b.pid = any (pg_blocking_pids(a.pid))), '?'), ' | ')
                      from pg_stat_activity as a where a.pid = any ($1) and a.wait_event_type = 'Lock') as kinds,
                   (select coalesce(max(n), 0)::int from (select count(*) as n from ripresa.tasks
                     where queue = $2 and state = 'running' group by flow_key) as r) as running`, [pids, queue]);
          lockWaits += s?.waits ?? 0;
          if (s?.kinds) waitKinds.add(s.kinds);
          maxRunning = Math.max(maxRunning, s?.running ?? 0);
        }
      })();
      const start = performance.now();
      await Promise.all(workers.map(async (w) => {
        let idle = 0;
        while (done < TASKS && idle < 2_000) {
          claims++;
          const t0 = performance.now();
          const [c] = await w.claim(queue, { limit: 1 });
          claimMs.push(performance.now() - t0);
          // Nothing claimed, or the give-up row (a burst of parks): claim again later.
          if (c === undefined || c.task_id === null) {
            empty++;
            idle++;
            // Held tasks come back when a slot frees; a stranded one, at tick.
            if (idle % 50 === 0) await w.tick();
            continue;
          }
          idle = 0;
          await w.complete(lease(c));
          done++;
        }
      }));
      const ms = performance.now() - start;
      claimMs.sort((a, b) => a - b);
      const pct = (p: number) => Math.round((claimMs[Math.floor((claimMs.length - 1) * p)] ?? 0) * 1000) / 1000;
      sampling = false;
      await sampler;
      const m = {
        queue, tasks: TASKS, done, claims, empty, claim_row_lock_waits_sampled: lockWaits,
        other_lock_waits: [...waitKinds].join(' || '), max_running_per_key: maxRunning, ms: Math.round(ms),
        claim_p50_ms: pct(0.5), claim_p95_ms: pct(0.95), per_s: Math.round((done * 1000) / ms),
      };
      record({ test: 'eight claimers, one hot key vs eight keys', ...m });
      return m;
    };
    const hot = await run('q');
    const spread = await run('spread');
    for (const m of [hot, spread]) {
      expect(m.done, m.queue).toBe(TASKS);

      expect(m.max_running_per_key, m.queue).toBeLessThanOrEqual(LIMIT);
    }
    expect(await i7Violations(e.client)).toEqual({});
  });
});
