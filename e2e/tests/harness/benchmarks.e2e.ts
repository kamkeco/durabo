// Run the real CLIs. Only the heavy smoke cases use the durable server.
// Each script holds the bench lock and owns its scratch database.
import { execFileSync, spawnSync } from 'node:child_process';
import { cpSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { ADMIN_URL, REPO_ROOT, SQL_DIR } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';

const heavy = { timeout: 180_000, skip: process.env.DURABO_E2E_HEAVY === '1' ? false : 'needs durable bench server' };

// The rates CLI owns a scratch database. Fail just the participant's SQL there,
// leaving the setup claims, backlog and final tick intact. This needs no timing server.
for (const [participant, fn, condition] of [
  ['ticker', 'tick', 'p_max_ms = 250'],
  ['producer', 'enqueue_many', 'jsonb_array_length(p_items) = 5'],
  ['worker', 'claim', 'p_limit = 100'],
]) {
  test(`flow_rates fails without publishing measurements when its ${participant} fails`, { timeout: 60_000 }, () => {
    const dir = mkdtempSync(join(tmpdir(), 'durabo-rates-'));
    try {
      const sql = join(dir, 'sql');
      cpSync(SQL_DIR, sql, { recursive: true });
      writeFileSync(join(sql, '999_failure.sql'), `
        do $fault$
        begin
          execute replace(pg_get_functiondef('durabo_v1.${fn}'::regproc), E'\\nbegin\\n',
            $body$
begin
  if ${condition} then raise exception 'injected ${participant} failure'; end if;
$body$);
        end $fault$;`);
      const result = spawnSync('uv', ['run', '--frozen', '--project', 'sdk/python', 'python', 'bench/flow_rates.py',
        '--seconds', '2', '--rate', '20', '--burst', '20', '--workers', '1', '--backlog', 'held'], {
        cwd: REPO_ROOT, encoding: 'utf8', timeout: 30_000,
        env: { ...process.env, DURABO_BENCH_ADMIN_URL: ADMIN_URL, DURABO_BENCH_SQL_DIR: sql, DURABO_BENCH_OUT: dir },
      });
      expect(result.stderr).toContain(`injected ${participant} failure`);
      expect(result.status, result.stderr).toBe(1);
      expect(result.stderr).toContain('dropped database');
      expect(readdirSync(dir)).toEqual(['sql']);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
}

interface Measurement {
  name: string;
  labels: Record<string, string | boolean | number>;
  latency_ms: { n: number; p50: number; p99: number };
  missed: number;
  rounds?: Array<{ calls: number; starts: number; commits: number; seconds: number; call_mean_ms: number }>;
  paired_costs?: number[];
  paired_throughput_costs?: number[];
}

function smoke(script: string, ...args: string[]): Measurement[] {
  const dir = mkdtempSync(join(tmpdir(), 'durabo-bench-'));
  try {
    execFileSync('uv', ['run', '--frozen', '--project', 'sdk/python', 'python', 'bench/' + script, '--smoke', ...args], {
      cwd: REPO_ROOT, env: { ...process.env, DURABO_BENCH_OUT: dir }, stdio: 'inherit',
    });
    const files = readdirSync(dir);
    expect(files).toHaveLength(1);
    return JSON.parse(readFileSync(join(dir, files[0]!), 'utf8')).results;
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test('wake_sdk measures every enqueue and every suspended receive with push and polling', heavy, () => {
  const rows = smoke('wake_sdk.py', '--mode', 'all');
  expect(rows.map((r) => [r.name, r.labels.wake_ups])).toEqual([
    ['wake_latency_sdk', true], ['send_resume_sdk', true], ['send_resume_sdk', false],
  ]);
  for (const row of rows) {
    expect(row.missed).toBe(0);
    expect(row.latency_ms.n).toBe(4);
    expect(Number.isFinite(row.latency_ms.p50) && Number.isFinite(row.latency_ms.p99)).toBe(true);
  }
});

test('wake_cost measures all three warmed fleets, paired costs and a change of fan-out load', heavy, () => {
  const rows = smoke('wake_cost.py', '--mode', 'all');
  const fleets = rows.filter((r) => r.name === 'wake_fleet');
  expect(fleets.map((r) => r.labels.fleet)).toEqual(['A', 'B', 'C']);
  const pairs = rows.filter((r) => r.name === 'wake_pair');
  expect(pairs.map((r) => r.labels.pair)).toEqual(['A-C', 'A-B', 'B-C']);
  const window = (spec: string) => fleets.find((r) => r.labels.fleet === spec)!.rounds![0]!;
  for (const pair of pairs) {
    const [test, ref] = String(pair.labels.pair).split('-');
    const a = window(test!);
    const b = window(ref!);
    expect(pair.paired_costs).toEqual([1 - b.call_mean_ms / a.call_mean_ms]);
    expect(pair.paired_throughput_costs).toEqual([1 - (a.commits / a.seconds) / (b.commits / b.seconds)]);
  }
  const sweep = rows.filter((r) => r.name === 'wake_fanout');
  expect(sweep.map((r) => r.labels.total)).toEqual([2, 32]);
  for (const row of [...fleets, ...sweep]) {
    expect(row.latency_ms.n).toBeGreaterThan(0);
    expect(row.missed).toBe(0);
    expect(row.rounds).toHaveLength(1);
    expect(row.rounds![0]).toMatchObject({ calls: row.latency_ms.n, starts: row.latency_ms.n });
    expect(row).toMatchObject({ notifies_s: expect.any(Number), handovers_s: expect.any(Number), releases_s: expect.any(Number) });
  }
});

test('scale times idle work over history, a scrape and each adversarial claim backlog', heavy, () => {
  const rows = smoke('scale.py');
  expect(rows.filter((r) => r.name === 'claim').map((r) => r.labels.shape)).toEqual([
    'empty', 'tomorrow', 'stranded', 'priority',
  ]);
  for (const name of ['idle_tick', 'empty_retention', 'empty_buckets', 'scrape']) {
    expect(rows.find((r) => r.name === name)?.latency_ms.n).toBeGreaterThan(0);
  }
});

test('compare drains six combinations of checkpoints, workers and batch size on each installed engine with no missing completions', heavy, () => {
  const rows = smoke('compare/drain.py');
  const shapes = [[0, 1, 1], [0, 8, 1], [0, 32, 1], [0, 8, 10], [3, 8, 1], [3, 32, 1]];
  for (const engine of ['durabo', 'pgtask', 'absurd']) {
    const mine = rows.filter((r) => r.labels.engine === engine);
    if (engine === 'absurd' && mine[0]?.name === 'unavailable') {
      expect(mine).toHaveLength(1);
      continue;
    }
    expect(mine.map(({ labels }) => [labels.checkpoints, labels.workers, labels.batch])).toEqual(shapes);
    for (const row of mine) expect(row).toMatchObject({ name: 'drain', done: 40 });
  }
});
