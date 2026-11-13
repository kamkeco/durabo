// Rule (g) for the stream's read (agents.md 2.3 and 2.9): stream_read reaches a stream through its
// primary key, the page by a forward range and first_position by one probe of the stream's start,
// never a scan or a sort of the table, under statistics taken before the table grew and after, with
// custom and generic plans; its buffers depend on the page it returns, not on the stream's length.

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers, lit, planProblems, statementPlans } from '../claims/helpers.ts';
import { Engine } from '../engine/helpers.ts';

/** Inserts chunks at positions from..to - 1 of about `bytes` bytes each into a task's stream. */
async function grow(s: pg.Client, taskId: string, from: number, to: number, bytes: number): Promise<void> {
  const parts = Math.ceil(bytes / 32);
  await s.query(
    `insert into ripresa.stream_chunks (task_id, position, epoch, run, seq, try, value, created_at)
     select $1, g, 1, 1, 0, 1,
            jsonb_build_object('type', 'text_delta', 'text', (select string_agg(md5(g::text || ':' || k::text), '') from generate_series(1, $4) as k)),
            now()
     from generate_series($2::bigint, $3::bigint - 1) as g`,
    [taskId, from, to, parts],
  );
  await s.query('insert into ripresa.stream_heads (task_id, next_position) values ($1, $2)', [taskId, to]);
}

const SUM = (call: string) => `select count(*) as n, min(first_position) as f, sum(octet_length(value::text)) as bytes from ${call}`;

test.describe("the stream's read under rule (g)", () => {
  test('stream_read is a primary-key range and probe, with buffers bounded by the page, under stale and fresh statistics', { timeout: 120_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    const s = await db.session();
    const big = await e.enqueue('q', 'job', {});
    const small = await e.enqueue('q', 'job', {});
    const trimmed = await e.enqueue('q', 'job', {});
    const others: string[] = [];
    for (let i = 0; i < 20; i++) others.push(await e.enqueue('q', 'job', {}));
    // Statistics taken while the table is empty, then frozen: the stale case.
    await s.query('alter table ripresa.stream_chunks set (autovacuum_enabled = off)');
    await s.query('analyze ripresa.stream_chunks');
    await grow(s, big, 0, 5000, 200);
    await grow(s, small, 0, 100, 200);
    // A ring that has wrapped: its first stored position is far from 0, and many dead rows lie
    // before it until vacuum.
    await grow(s, trimmed, 0, 5000, 200);
    await s.query('delete from ripresa.stream_chunks where task_id = $1 and position < 4900', [trimmed]);
    for (const id of others) await grow(s, id, 0, 1000, 64);

    const calls = {
      head: (id: string) => `ripresa_v1.stream_read(${lit(id)}, -1, 40)`,
      middle: (id: string) => `ripresa_v1.stream_read(${lit(id)}, 49, 40)`,
      wrapped: (_id: string) => `ripresa_v1.stream_read(${lit(trimmed)}, 4909, 40)`,
    };
    const check = async (label: string): Promise<Record<string, number>> => {
      const p = await db.session();
      const buffers: Record<string, number> = {};
      for (const [name, call] of Object.entries(calls)) {
        // The first calls plan per call; after five, plpgsql may keep a generic plan: both are checked.
        for (let round = 0; round < 7; round++) {
          const plans = await statementPlans(p, SUM(call(big)));
          expect(planProblems(plans), `${label} ${name} round ${round}`).toEqual([]);
          const scans = plans.flatMap((pl) => JSON.stringify(pl.plan).match(/"Index Name":"[a-z_]+"/g) ?? []);
          if (round === 0 || round === 6) expect(scans.filter((x) => x.includes('stream_chunks')).length, `${label} ${name}`).toBeGreaterThan(0);
        }
        buffers[`${name}:big`] = await callBuffers(p, SUM(call(big)));
        buffers[`${name}:small`] = await callBuffers(p, SUM(call(small)));
        if (name !== 'wrapped') {
          // Independent of the stream's length: fifty times longer costs at most a few index pages more.
          expect(buffers[`${name}:big`]! - buffers[`${name}:small`]!, `${label} ${name}: ${JSON.stringify(buffers)}`).toBeLessThanOrEqual(4);
        }
      }
      const rows = await p.query<{ n: string; f: string }>(SUM(calls.middle(big)));
      expect(rows.rows[0]).toMatchObject({ n: '40', f: '0' });
      const wrapped = await p.query<{ n: string; f: string }>(SUM(calls.wrapped(big)));
      expect(wrapped.rows[0]).toMatchObject({ n: '40', f: '4900' });
      return buffers;
    };
    const stale = await check('stale');
    await s.query('analyze ripresa.stream_chunks');
    const fresh = await check('fresh');

    for (const b of [stale, fresh]) {
      // A page of 40 chunks of about 200 bytes: a few heap and index pages.
      expect(b['head:big'], JSON.stringify(b)).toBeLessThanOrEqual(20);
      expect(b['middle:big'], JSON.stringify(b)).toBeLessThanOrEqual(20);
    }
  });
});
