// Run the real CLIs against the durable server, asserting coverage and counts only.
// Each script holds the bench lock and owns its scratch database.
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readdirSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { REPO_ROOT } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';

const heavy = { timeout: 180_000, skip: process.env.RIPRESA_E2E_HEAVY === '1' ? false : 'needs durable bench server' };

interface Measurement {
  name: string;
  labels: Record<string, string | boolean | number>;
  latency_ms: { n: number; p50: number; p99: number };
  missed: number;
}

function smoke(script: string, ...args: string[]): Measurement[] {
  const dir = mkdtempSync(join(tmpdir(), 'ripresa-bench-'));
  try {
    execFileSync('uv', ['run', '--frozen', '--project', 'sdk/python', 'python', 'bench/' + script, '--smoke', ...args], {
      cwd: REPO_ROOT, env: { ...process.env, RIPRESA_BENCH_OUT: dir }, stdio: 'inherit',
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
  expect(rows.filter((r) => r.name === 'wake_pair').map((r) => r.labels.pair)).toEqual(['A-C', 'A-B', 'B-C']);
  const sweep = rows.filter((r) => r.name === 'wake_fanout');
  expect(sweep.map((r) => r.labels.total)).toEqual([2, 32]);
  for (const row of [...fleets, ...sweep]) {
    expect(row.latency_ms.n).toBeGreaterThan(0);
    expect(row.missed).toBe(0);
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

test('compare drains the six research shapes on each installed engine with no missing completions', heavy, () => {
  const rows = smoke('compare/drain.py');
  const shapes = [[0, 1, 1], [0, 8, 1], [0, 32, 1], [0, 8, 10], [3, 8, 1], [3, 32, 1]];
  for (const engine of ['ripresa', 'pgtask', 'absurd']) {
    const mine = rows.filter((r) => r.labels.engine === engine);
    if (engine === 'absurd' && mine[0]?.name === 'unavailable') {
      expect(mine).toHaveLength(1);
      continue;
    }
    expect(mine.map(({ labels }) => [labels.checkpoints, labels.workers, labels.batch])).toEqual(shapes);
    for (const row of mine) expect(row).toMatchObject({ name: 'drain', done: 40 });
  }
});
