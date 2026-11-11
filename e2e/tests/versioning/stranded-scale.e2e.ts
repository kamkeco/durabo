// E11's Done-when line 4 (epics/E11-changing-workflow-code.md): with a million tasks of an old version
// and no worker for it, claims for the new version stay within E04's targets, and the inventory shows
// the stranded work. E04's targets are latencies certified on E16's reference environment; here, as
// in the claims' backlog tests (claims/backlog-shapes.ts), a claim's plans keep to indexes, the
// buffers it touches stay within the same bounds, and grow by at most one B-tree level from the
// smaller backlog to the larger; p50s are recorded (e2e/.e2e/hot-path.jsonl), never asserted. Then
// version_inventory and `ripresa versions` show the old version stranded, its count capped, and the
// new one served. 1,000,000 old tasks with RIPRESA_E2E_HEAVY=1; 10,000 by default.

import { expect, test } from '../../fixtures/index.ts';
import { MAX_BUFFERS, MAX_GROWTH } from '../claims/backlog-shapes.ts';
import { callBuffers, claimSql, growBacklog, HEAVY, lit, p50, planProblems, record, rolledBack, statementPlans, T0, WORKER } from '../claims/helpers.ts';
import { cli } from '../cli/helpers.ts';
import type { Inventory } from './helpers.ts';

const SIZES = HEAVY ? [10_000, 1_000_000] : [1_000, 10_000];
const NEW = [{ task: 'job', version: 2 }];

test(`claims for version 2 behind ${(SIZES.at(-1) ?? 0).toLocaleString('en')} stranded tasks of version 1 cost what they cost behind ${(SIZES[0] ?? 0).toLocaleString('en')}, and the inventory shows the stranded work`, { timeout: HEAVY ? 900_000 : 120_000 }, async ({ db, procs }) => {
  const s = await db.session();
  await s.query(`set ripresa.fake_now = ${lit(T0)}`);
  await s.query("select ripresa_v1.put_queue('sv', '{}')");
  // The deploy: every live worker serves version 2 only.
  await s.query(`select ripresa_v1.register_worker($1, '{"queues": ["sv"], "capabilities": [{"task": "job", "version": 2}]}')`, [WORKER]);
  // Ten tasks of the new version, due now; claim order is id order.
  const { rows } = await s.query<{ task_id: string }>(`
    select task_id from ripresa_v1.enqueue_many((
      select jsonb_agg(jsonb_build_object('queue', 'sv', 'task', 'job', 'payload', i, 'options', jsonb_build_object('handler_version', 2)))
      from generate_series(1, 10) as i))`);
  const due = rows.map((r) => r.task_id).sort();
  // The old version's backlog: ready long before, older than any starvation window.
  const old = { queue: 'sv', series: 1, state: 'ready' as const, version: 1, runAt: "'2029-01-01T00:00:00Z'::timestamptz + g * interval '1 ms'" };
  const one = claimSql('sv', NEW, 1);
  const ten = claimSql('sv', NEW, 10);
  const measured: Array<{ size: number; buffers1: number; buffers10: number }> = [];
  let size = 0;
  for (const target of SIZES) {
    await growBacklog(s, old, size, target);
    size = target;
    await s.query('vacuum analyze ripresa.tasks');
    await rolledBack(s, one);
    await rolledBack(s, ten);
    expect({ size, ids: (await rolledBack<{ task_id: string }>(s, one)).map((r) => r.task_id) }).toEqual({ size, ids: due.slice(0, 1) });
    expect({ size, ids: (await rolledBack<{ task_id: string }>(s, ten)).map((r) => r.task_id) }).toEqual({ size, ids: due });
    const plans = [...(await statementPlans(s, one)), ...(await statementPlans(s, ten))];
    expect({ size, problems: planProblems(plans) }).toEqual({ size, problems: [] });
    const buffers1 = await callBuffers(s, one);
    const buffers10 = await callBuffers(s, ten);
    measured.push({ size, buffers1, buffers10 });
    record({ test: 'claim', shape: 'behind stranded tasks of an old version (E11)', size, claim1: { buffers: buffers1, p50_ms: await p50(s, one) }, claim10: { buffers: buffers10, p50_ms: await p50(s, ten) } });
  }
  for (const m of measured) {
    expect(m.buffers1, JSON.stringify(m)).toBeLessThanOrEqual(MAX_BUFFERS[1]);
    expect(m.buffers10, JSON.stringify(m)).toBeLessThanOrEqual(MAX_BUFFERS[10]);
  }
  const [small, big] = measured as [(typeof measured)[0], (typeof measured)[0]];
  expect(big.buffers1 - small.buffers1, JSON.stringify(measured)).toBeLessThanOrEqual(MAX_GROWTH[1]);
  expect(big.buffers10 - small.buffers10, JSON.stringify(measured)).toBeLessThanOrEqual(MAX_GROWTH[10]);

  // The inventory: version 1 stranded, its ready count capped at 1,000, its oldest the backlog's first
  // task; version 2 served.
  const inv = (await s.query<{ v: Inventory }>("select ripresa_v1.version_inventory('sv', 30000, null, 100) as v")).rows[0]?.v as Inventory;
  const row = (version: number) => inv.versions.find((v) => v.version === version);
  expect(inv.workers_exact).toBe(true);
  expect(row(1)).toMatchObject({ queue: 'sv', task: 'job', ready: 1000, capped: expect.arrayContaining(['ready']), workers: 0, stranded: true, drain: null });
  expect(row(1)?.oldest?.task_id).toBe(`00000000-0000-7000-0001-${'1'.padStart(12, '0')}`);
  expect(row(2)).toMatchObject({ ready: 10, capped: [], workers: 1, stranded: false });
  // `ripresa versions` says so.
  const run = await cli(procs, db, ['versions', '--queue', 'sv']);
  expect(run.code, run.stderr).toBe(0);
  expect(run.stdout).toMatch(/^stranded: sv job version 1 has 1,000\+ live task\(s\) and no live worker registers it/m);
  expect(run.stdout).not.toContain('stranded: sv job version 2');
});
