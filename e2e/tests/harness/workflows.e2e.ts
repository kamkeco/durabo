// The workflows' job graphs, read from the YAML: what CI requires before "CI passed", and what a
// release needs before it signs or publishes anything (E15, Done-when 1: the suites run before every
// release). A dry run of the graph, which GitHub would otherwise only show on a run; actionlint
// (scripts/lint.sh) checks the files' syntax and the call's inputs.
//
// The reader knows only the layout these files use: jobs at two spaces under `jobs:`, a job's own
// keys at four, `needs` as one name or a flow list on one line.

import { spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';

import { engineSql, REPO_ROOT } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';

interface Job {
  needs: string[];
  keys: Map<string, string>;
  lines: string[];
}

function jobsOf(file: string): Map<string, Job> {
  const lines = readFileSync(join(REPO_ROOT, '.github', 'workflows', file), 'utf8').split('\n');
  const jobs = new Map<string, Job>();
  let inJobs = false;
  let job: Job | undefined;
  for (const line of lines) {
    if (/^\S/.test(line)) {
      inJobs = line === 'jobs:';
      job = undefined;
      continue;
    }
    if (!inJobs) continue;
    const name = /^ {2}([A-Za-z0-9_-]+):\s*$/.exec(line);
    if (name !== null) {
      job = { needs: [], keys: new Map(), lines: [] };
      jobs.set(name[1]!, job);
      continue;
    }
    if (job === undefined) continue;
    job.lines.push(line);
    const key = /^ {4}([A-Za-z0-9_-]+):\s*(.*?)\s*$/.exec(line);
    if (key === null) continue;
    job.keys.set(key[1]!, key[2]!);
    if (key[1] === 'needs') {
      job.needs = key[2]!.replace(/^\[|\]$/g, '').split(',').map((n) => n.trim()).filter((n) => n !== '');
    }
  }
  return jobs;
}

/** Every job `name` needs, directly or through others. */
function ancestors(jobs: Map<string, Job>, name: string): Set<string> {
  const seen = new Set<string>();
  const todo = [...(jobs.get(name)?.needs ?? [])];
  while (todo.length > 0) {
    const next = todo.pop()!;
    if (seen.has(next)) continue;
    seen.add(next);
    todo.push(...(jobs.get(next)?.needs ?? []));
  }
  return seen;
}

test('a release signs and lists nothing before CI has passed on its commit: every job after the builds needs the suites job, which calls ci.yml as a release', () => {
  const release = jobsOf('release.yml');
  const suites = release.get('suites');
  expect(suites, 'release.yml has a "suites" job').toBeDefined();
  expect(suites!.keys.get('uses')).toBe('./.github/workflows/ci.yml');
  expect(suites!.lines.some((l) => /^ {6}release: true\s*$/.test(l)), 'it calls CI with release: true').toBe(true);

  // The builds: the jobs that need nothing. Every other job (checksums, sign, and each publishing
  // job a real release adds) comes after them, and must come after the suites too.
  const builds = [...release].filter(([name, job]) => name !== 'suites' && job.needs.length === 0).map(([name]) => name);
  expect(builds.sort()).toEqual(['cli-image', 'cli-wheels', 'image', 'packages']);
  const after = [...release.keys()].filter((name) => name !== 'suites' && !builds.includes(name));
  expect(after.sort()).toEqual(['checksums', 'sign']);
  for (const name of after) {
    expect(ancestors(release, name).has('suites'), `${name} needs suites`).toBe(true);
    // A job-level `if` that ignores the needs' results would run it anyway.
    expect(release.get(name)!.keys.get('if') ?? '', `${name}'s if`).not.toMatch(/always\(\)|failure\(\)|cancelled\(\)/);
  }
});

test('each release job writing SBOMs creates the output directory before its first SBOM', () => {
  const writers = [];
  for (const [name, job] of jobsOf('release.yml')) {
    const steps = job.lines.map((line) => line.trim());
    const first = steps.findIndex((line) => line.startsWith('output-file: dist/sbom/'));
    if (first < 0) continue;
    writers.push(name);
    expect(steps.slice(0, first), name).toContain('run: mkdir -p dist/sbom');
  }
  expect(writers).toEqual(expect.arrayContaining(['packages', 'cli-wheels']));
});

test('ci.yml requires the e2e suite on PostgreSQL 15 to 18, the TLA+ models, the upgrade and the bench gate on releases too', () => {
  const text = readFileSync(join(REPO_ROOT, '.github', 'workflows', 'ci.yml'), 'utf8');
  expect(text).toMatch(/^ {2}workflow_call:\n {4}inputs:\n {6}release:\n(?: {8}.*\n)* {8}type: boolean\n/m);
  const ci = jobsOf('ci.yml');
  const e2e = ci.get('e2e')!;
  expect(e2e.keys.get('timeout-minutes')).toBe('90');
  expect(e2e.lines.some((l) => /^ {8}postgres: \['15', '16', '17', '18'\]\s*$/.test(l))).toBe(true);
  // The main rows run the whole suite (no SUITE), tests/conformance with it, on two workers.
  const steps = e2e.lines.map((l) => l.trim());
  expect(steps).toContain('SUITE: ${{ matrix.suite }}');
  expect(steps).toContain("WORKERS: ${{ matrix.suite == '' && '2' || '1' }}");
  expect(steps).toContain('run: scripts/e2e.sh --workers "$WORKERS" ${SUITE:+"$SUITE"}');
  expect(ci.get('tla')!.lines.some((l) => l.includes('scripts/check-tla.sh --module'))).toBe(true);
  const bench = ci.get('bench-gate')!;
  expect(bench.keys.has('if'), 'the bench gate runs on releases too').toBe(false);
  expect(bench.keys.has('continue-on-error'), 'a bench regression fails CI').toBe(false);
  expect(bench.lines.some((l) => l.includes('run: scripts/bench-gate.sh'))).toBe(true);

  // A release calls the same required jobs as an ordinary CI run.
  const required = new Set(ci.get('ci-passed')!.needs);
  for (const name of ['lint', 'e2e', 'tla-models', 'tla', 'upgrade', 'bench-gate']) expect(required.has(name), `${name} is required`).toBe(true);
  for (const [name, job] of ci) {
    if (name === 'ci-passed') continue;
    expect(job.keys.get('if'), `${name} runs on releases too`).not.toBe('${{ !inputs.release }}');
    expect(required.has(name) || job.keys.get('continue-on-error') === 'true', `${name} is required or allowed to fail`).toBe(true);
  }
});

test('the CLI job provides Python 3.13 and uv for the migration audit and takeover tests', () => {
  const steps = jobsOf('ci.yml').get('cli')!.lines.join('\n');
  const tests = steps.indexOf('run: scripts/e2e.sh --workers 2 tests/cli');
  expect(tests).toBeGreaterThan(0);
  expect(steps.slice(0, tests)).toMatch(/uses: astral-sh\/setup-uv@[0-9a-f]{40}.*\n +with:\n +python-version: '3\.13'/);
});

test('the pgbouncer job blocks merges: required by CI passed, never allowed to fail, and it runs the conformance suite through PgBouncer as a role that carries the session settings (E07 Done-when 5, E01 Done-when 2)', () => {
  const ci = jobsOf('ci.yml');
  const job = ci.get('pgbouncer')!;
  expect(job, 'ci.yml has a pgbouncer job').toBeDefined();
  expect(ci.get('ci-passed')!.needs).toContain('pgbouncer');
  expect(job.keys.has('continue-on-error'), 'pgbouncer has no continue-on-error').toBe(false);
  const text = job.lines.join('\n');
  // PgBouncer drops the SDK's startup options, so the pooled role carries the settings (core
  // contract, section 6, item 2), set for the scenarios' shortest lease, and processes connect as it.
  expect(text).toMatch(/\.github\/scripts\/pgbouncer-role\.sh "\$DURABO_TEST_ADMIN_URL" durabo_pooled \S+ 3000/);
  expect(text).toMatch(/\.github\/scripts\/start-pgbouncer\.sh 5432 durabo_pooled /);
  expect(text).toMatch(/DURABO_TEST_ADMIN_URL: postgresql:\/\/durabo:[^@]+@127\.0\.0\.1:5432\/postgres/);
  expect(text).toMatch(/DURABO_TEST_POOLER_URL: postgresql:\/\/durabo_pooled:[^@]+@127\.0\.0\.1:6432\/postgres/);
  expect(text).toMatch(/run: scripts\/e2e\.sh tests\/conformance\b/);
});

test('reference.yml measures S9 only on the reference host and uploads the engine-keyed result', () => {
  const text = readFileSync(join(REPO_ROOT, '.github', 'workflows', 'reference.yml'), 'utf8');
  expect(text).toMatch(/^  workflow_dispatch:/m);
  expect(text).toMatch(/^  push:\n    tags: \['v\*'\]/m);
  expect(text).not.toMatch(/pull_request/);
  const job = jobsOf('reference.yml').get('reference')!;
  expect(job.keys.get('runs-on')).toBe('[self-hosted, reference]');
  expect(job.keys.has('continue-on-error')).toBe(false);
  const steps = job.lines.join('\n');
  expect(steps).toContain('DURABO_BENCH_ENV: reference');
  expect(steps).toContain('repository: earendil-works/absurd');
  expect(steps).toContain('ref: 3cfc64f10b0bef7ff159ec4e01a4ae76424c8d05');
  expect(steps).toContain('path: bench/compare/src/absurd');
  expect(steps).toContain('run: sdk/python/.venv/bin/python bench/reference.py --run');
  expect(steps).toMatch(/actions\/upload-artifact@[0-9a-f]{40}/);
  expect(steps).toContain('docs/performance/results/${{ steps.measure.outputs.engine }}.json');
  expect(steps).toContain('if-no-files-found: error');
});

test('release checks the committed reference measurement before signing or attesting', () => {
  const sign = jobsOf('release.yml').get('sign')!;
  const steps = sign.lines.join('\n');
  const check = steps.indexOf('run: python3 bench/reference.py --check');
  expect(check).toBeGreaterThan(steps.indexOf('actions/checkout@'));
  expect(steps.slice(0, check)).toContain('sql/durabo');
  expect(steps.slice(0, check)).toContain('docs/performance/results');
  expect(steps.slice(0, check)).not.toMatch(/continue-on-error: true|^ {8}if:/m);
  for (const action of ['sigstore/gh-action-sigstore-python@', 'actions/attest-build-provenance@']) {
    expect(steps.indexOf(action)).toBeGreaterThan(check);
  }
});

test('the release checker binds its benchmark plan to the engine and rejects missing or mismatched evidence', () => {
  const invoke = (option: string, input?: object) => spawnSync('python3', ['bench/reference.py', option], {
    cwd: REPO_ROOT, encoding: 'utf8', input: JSON.stringify(input),
  });
  const plan = invoke('--plan');
  expect(plan.status, plan.stderr).toBe(0);
  const { engine_sql_hash, commands } = JSON.parse(plan.stdout);
  expect(engine_sql_hash).toBe(engineSql().hash);
  const envelope = readFileSync(join(REPO_ROOT, 'docs/performance/envelope-draft.md'), 'utf8');
  for (const command of Object.values(commands) as string[]) expect(envelope).toContain(command);
  expect(commands.claims).toContain('--sizes 10000,100000,1000000,10000000');
  expect(commands.recovery).toContain('--leases 1000,3000 --trials 8');
  expect(commands.wake_sdk).toContain('--mode all --workers 1,8 --samples 200');
  expect(commands.compare).toContain('--require-all');
  const result = { schema: 1, environment: 'reference', engine_sql_hash, passed: true, commands, runs: {} };
  for (const [input, error] of [
    [{ ...result, passed: false }, 'did not pass'],
    [{ ...result, engine_sql_hash: 'different' }, 'engine hash'],
    [{ ...result, environment: 'dev' }, 'reference environment'],
    [result, 'missing'],
  ] as const) {
    const check = invoke('--check-stdin', input);
    expect(check.status).toBe(1);
    expect(check.stderr).toContain(error);
  }
});

test('the offline signing check recomputes thresholds and rejects incomplete or contradictory publication rows', () => {
  // Exercise the same offline CLI as a maintainer reviewing a download. All fixtures stay in memory.
  const cli = (option: string, data?: object) => spawnSync('python3', ['bench/reference.py', option], {
    cwd: REPO_ROOT, encoding: 'utf8', input: JSON.stringify(data),
  });
  const { commands, engine_sql_hash } = JSON.parse(cli('--plan').stdout);
  const runs = Object.fromEntries(Object.entries(commands as Record<string, string>).map(([key, command]) => [key, {
    schema: 1, duration_s: 1000, environment: 'reference', git: { dirty: false, engine_sql_hash },
    benchmark: key === 'compare' ? key : command.split(' ')[0]!.split('/')[1]!.replace('.py', ''),
    postgres: { version_num: key === 'reads18' ? 180006 : 170011,
      settings: { fsync: 'on', synchronous_commit: 'on', full_page_writes: 'on' } },
    params: {} as Record<string, unknown>, results: [] as Record<string, unknown>[],
  }]));
  function add(key: string, name: string, labels: object, measurements: object) {
    runs[key]!.results.push({ name, labels, ...measurements });
  }
  const timing = (n: number, ms = 0.5) => ({
    latency_ms: { n, min: ms, mean: ms, p50: ms, p90: ms, p95: ms, p99: ms, max: ms, unit: 'ms' },
  });
  const speed = { value: 1000, unit: 'tasks/s' };
  const size = { tasks_heap_mib: 2, tasks_total_mib: 5, tasks_ready_index_mib: 1 };
  const sizes = [10000, 100000, 1000000, 10000000];
  const lock_depths = [1, 10, 50, 100];
  runs.claims!.params = { sizes, lock_depths, reps: 300, lease_ms: 30000 };
  for (const [i, pending] of sizes.entries()) {
    const dead = Math.min(pending / 10, 20000);
    add('claims', 'backlog_build', { pending, added: pending - (sizes[i - 1] ?? 0), connections: 4, batch: 1000 }, speed);
    add('claims', 'table_size', { pending }, size);
    for (const limit of [1, 10]) {
      for (const shape of ['fresh', 'drained-unvacuumed', 'drained-vacuumed']) {
        add('claims', 'claim', { shape, pending, limit, ...(shape === 'fresh' ? {} : { dead }) },
          { ...timing(300), rows: limit, buffers: 10 });
      }
    }
    for (const locked of lock_depths) {
      add('claims', 'claim', { shape: `locked-${locked}`, pending, locked, limit: 1 }, { ...timing(300), rows: 1, buffers: 10 });
    }
    add('claims', 'drain_for_shape', { pending, drained: dead }, speed);
    add('claims', 'claim_first_after_drain', { shape: 'drained-unvacuumed', pending, dead, limit: 1 }, { ...timing(1), rows: 1 });
    add('claims', 'vacuum_after_drain', { pending, dead }, { value: 100, unit: 'ms' });
  }
  runs.scale!.params = { pending: 1000000, finished: 10000000, reps: 300, smoke: false };
  for (const shape of ['empty', 'priority', 'stranded', 'tomorrow']) {
    add('scale', 'claim', { shape, limit: 1, backlog: shape === 'empty' ? 0 : 1000000 }, { ...timing(300), buffers: 10 });
  }
  for (const name of ['idle_tick', 'empty_retention', 'empty_buckets', 'empty_history_pass', 'scrape']) {
    add('scale', name, { pending: 1000000, finished: name === 'idle_tick' ? 1000000 : 10000000 }, { ...timing(300), buffers: 10 });
  }
  for (const bytes of [64, 4096, 65536]) add('scale', 'enqueue_payload', { bytes }, timing(300));
  for (const queues of [1, 1000]) add('scale', 'scrape_queues', { queues }, timing(300));
  for (const pinned of [true, false]) {
    add('scale', 'snapshot_drain', { pinned, tasks: 20000 }, { ...speed, before: size, after_vacuum: size, after_release: size });
  }
  runs.recovery!.params = { leases: [1000, 3000], trials: 8, poll_ms: 100, tick_cap_ms: 1000 };
  for (const lease_ms of [1000, 3000]) {
    const labels = { lease_ms, poll_ms: 100, tick_cap_ms: 1000 };
    add('recovery', 'recovery', labels, { ...timing(8, lease_ms + 1), within_lease_plus_1s: '8/8', kill_delay_ms_max: 0.2 });
    add('recovery', 'recovery_overshoot', labels, {
      ...timing(8, 1), trials: Array(8).fill({ recovery_ms: lease_ms + 1, overshoot_ms: 1, kill_delay_ms: 0.2 }),
    });
  }
  runs.wake_sdk!.params = { mode: 'all', samples: 200, workers: [1, 8], max_gap_s: 0.5 };
  for (const workers of [1, 8]) {
    for (const [name, wake_ups] of [['wake_latency_sdk', true], ['send_resume_sdk', true], ['send_resume_sdk', false]] as const) {
      add('wake_sdk', name, { sdk: 'python', workers, wake_ups, poll_s: wake_ups ? 30 : 1, channel: 'q' },
        { ...timing(200, wake_ups ? 1 : 500), missed: 0, target_p99_ms: wake_ups ? 20 : null });
    }
  }
  runs.held!.params = { held: 1000000, reps: 500 };
  for (const held of [0, 1000000]) add('held', 'claim_behind_held', { held, limit: 1 }, { ...timing(500), buffers: 10 });

  const points = commands.fanout.split('--points ')[1].split(' ')[0] as string;
  const fleetParams = { mode: 'fleets', producers: 8, ks: '16,4', pace: 50, points, warm: 3, phase: 4, rounds: 16, smoke: false };
  runs.fleets!.params = fleetParams;
  runs.peak!.params = { ...fleetParams, ks: '16', pace: 8 };
  runs.fanout!.params = { ...fleetParams, mode: 'fanout', rounds: 3 };
  function fleetRow(key: string, workers: number, fleet: string, total: number) {
    const count = key === 'fanout' ? 3 : 16;
    const calls = total * 4;
    const call_mean_ms = key === 'peak' && fleet === 'A' ? 2 : 1;
    add(key, key === 'fanout' ? 'wake_fanout' : 'wake_fleet', { workers, fleet, total }, {
      ...timing(count * calls), missed: 0, call_mean_ms, enq_s: total,
      rounds: Array.from({ length: count }, (_, round) => ({ round, calls, starts: calls, commits: calls, seconds: 4, call_mean_ms })),
      arms_s: 2, releases_s: 1, empty_claims_s: 2, took_s: 2, claims_s: 4, completes_s: 2, renews_s: 0,
      notifies_s: total, handovers_s: 1, notify_share: 1, overhead_s: 4, work_s: 4, overhead_per_work: 1,
      server_cpu: 1, machine_cpu: 2, outside_cpu: 0,
    });
  }
  for (const [key, workers, total] of [['fleets', 16, 400], ['fleets', 4, 400], ['peak', 16, 64]] as const) {
    for (const fleet of ['A', 'B', 'C']) fleetRow(key, workers, fleet, total);
    for (const pair of ['A-C', 'A-B', 'B-C']) {
      // Peak is diagnostic. Its measured 50% cost must still be accepted.
      const cost = key === 'peak' && pair.startsWith('A') ? 0.5 : 0;
      add(key, 'wake_pair', { workers, pair }, {
        call_cost: [cost, cost, cost], throughput_cost: [0, 0, 0],
        paired_costs: Array(16).fill(cost), paired_throughput_costs: Array(16).fill(0),
      });
    }
  }
  for (const point of points.split(',')) {
    const [workers, total] = point.split(':').map(Number);
    fleetRow('fanout', workers!, 'A', total!);
  }
  for (const [key, rate, workers] of [['rates', 200, 8], ['rates32', 200, 32], ['rates1000', 1000, 8]] as const) {
    const params = { rate, burst: rate, workers, seconds: 600, backlog: 'held' };
    runs[key]!.params = { ...params, smoke: false };
    for (const queue of ['own', 'key']) {
      const holds = key === 'rates'; // the two higher loads are diagnostic
      const value = holds ? rate : rate / 2;
      add(key, 'flow_rates', { queue, ...params }, { value, unit: 'starts/s', starts: value * 600,
        lower: 594 * rate, upper: 601 * rate, worst_1s: value, window_bound: 2 * rate, held_without_due: 0, left: 10, holds });
    }
  }
  runs.hot!.params = { clients: [8, 32], tasks: 20000 };
  for (const clients of [8, 32]) for (const [shape, keys] of [['none', 0], ['hot', 1], ['spread', 8]] as const) {
    add('hot', 'flow_hot_key', { clients, shape, keys, limit_per_key: keys ? 8 : null },
      { ...timing(20000), tasks: 20000, tasks_per_s: 1000, empty_share: 0, peak_running_per_key: 2 });
  }
  runs.wake!.params = { scale: 1, parts: ['contention', 'throughput'], latency_cases: ['arm/claimfirst/parallel', 'listen'] };
  for (const batch of [1, 1000]) for (const mode of ['arming', 'always']) {
    add('wake', 'throughput', { batch, mode, producers: 8 },
      { ...speed, rates: Array(6).fill(1000), off_rates: Array(6).fill(1000), cost_vs_off: 0, paired_costs: Array(6).fill(0) });
  }
  for (const keys of ['one queue', 'eight shards']) {
    add('wake', 'contention', { keys, producers: 8 }, { ...speed, waits: { lock_manager: 0, advisory: 0, notify: 0 } });
  }
  for (const key of ['reads', 'reads18']) {
    runs[key]!.params = { finished: 200000, active: 20000, clients: [16, 32], seconds: 20, max_locks_per_transaction: '64' };
    const locks = { relation_locks: 20, outside_fast_path: 4 };
    add(key, 'read_locks', { layout: 'L2' }, { value: 20, unit: 'locks', cold: locks, warm: locks,
      place: { layout: 'L2', moved: 200000, live_finished: 0, ticks: 5, partitions: 10 } });
    for (const clients of [16, 32]) add(key, 'reads_by_id', { layout: 'L2', clients }, {
      value: 1000, unit: 'reads/s', transactions: 20000, tps: 1000, failed: 0, latency_avg_ms: clients, samples: 100,
      lockmanager_pct: 15, lock_wait_pct: 0, lock_manager_and_lock_pct: 15, cpu_pct: 85, other_waits: {},
    });
  }
  const shapes = [
    ['enqueue', 1, 1, 2000], ['enqueue', 1, 8, 1000], ['enqueue+key', 1, 1, 2000],
    ['enqueue_many', 10, 1, 1000], ['enqueue_many', 100, 1, 300], ['enqueue_many', 1000, 1, 50],
    ['enqueue_many', 100, 8, 100], ['enqueue_many', 1000, 8, 20],
  ] as const;
  runs.enqueue!.params = { scale: 1, shapes };
  for (const [call, batch, connections, calls] of shapes) {
    add('enqueue', 'enqueue', { call, batch, connections },
      { ...timing(connections * calls), ...speed, tasks: batch * connections * calls, per_task_us_p50: 500 / batch });
  }
  const drains = (commands.drain.split('--shapes ')[1] as string).split(',').map((s) => s.split(':').map(Number));
  const comparisons = drains.filter(([steps, workers, batch]) => batch === 1 || (steps === 0 && workers === 8 && batch === 10));
  runs.drain!.params = { tasks: 5000, shapes: drains, lease_ms: 60000 };
  runs.compare!.params = { tasks: 5000, shapes: comparisons,
    absurd: '3cfc64f10b0bef7ff159ec4e01a4ae76424c8d05', pgtask: '4de9289baf620b995650d2713374edc6c7265079' };
  const versions = { ins: 1, upd: 2, hot: 1, del: 1 };
  for (const shape of drains) {
    const [checkpoints, workers, batch] = shape;
    const labels = { checkpoints, workers, batch, tasks: 5000 };
    const done = { ...speed, done: 5000, elapsed_s: 5 };
    add('drain', 'drain', labels, { ...done, errors: 0, wal_bytes_per_task: 1200,
      row_versions_per_task: { tasks: versions, leases: versions, attempts: versions, checkpoints: versions } });
    add('drain', 'drain_claim_latency', labels, timing(5000 / batch!));
    add('drain', 'drain_complete_latency', labels, timing(5000));
    if (checkpoints) add('drain', 'drain_put_latency', labels, timing(5000 * checkpoints));
    if (comparisons.includes(shape)) {
      for (const engine of ['durabo', 'absurd', 'pgtask']) add('compare', 'drain', { engine, checkpoints, workers, batch }, done);
    }
  }

  const input = { schema: 1, environment: 'reference', engine_sql_hash, commands, runs, passed: true, failures: [] };
  const verify = (data = input) => cli('--check-stdin', data);
  const ok = verify();
  expect(ok.status, ok.stderr).toBe(0);
  const accepted: string[] = [];
  function reject(label: string, key: string, mutate: (run: typeof runs[string]) => void, error?: string) {
    const copy = structuredClone(input);
    mutate(copy.runs[key]!);
    const check = verify(copy);
    if (check.status === 0) accepted.push(label);
    else {
      expect(check.status, label).toBe(1);
      expect(check.stderr).toContain(error ?? 'Reference check failed');
    }
  }
  const change = (key: string, index: number, patch: object, label: string, error?: string) =>
    reject(label, key, (run) => Object.assign(run.results[index]!, patch), error);
  change('claims', 2, timing(300, 2), 'slow claim', 'p50 2 ms');
  change('recovery', 0, timing(8, 2001), 'late recovery', 'max 2001 ms');
  change('wake_sdk', 4, { missed: 1 }, 'missed send', 'missed wake');
  change('wake_sdk', 4, timing(200, 20), 'slow send', 'p99 20 ms');
  change('rates', 0, { starts: 0, value: 0, worst_1s: 401, held_without_due: 1, left: 0 }, 'contradictory holds');
  change('rates', 0, { starts: 60000, value: 100 }, 'too few starts');
  change('rates', 0, { starts: 120600, value: 201 }, 'too many starts');
  change('rates', 0, { starts: 60000, value: 100, holds: false }, 'honest failure', '200/s outside bounds');
  change('rates', 1, { worst_1s: 401 }, 'burst');
  change('rates', 1, { held_without_due: 1 }, 'stranded');
  change('rates', 1, { left: 0 }, 'no demand');
  change('rates', 0, { holds: false }, 'false summary');
  change('fleets', 3, { paired_costs: Array(16).fill(0.95) }, 'call median');
  change('fleets', 3, { paired_throughput_costs: Array(16).fill(0.95) }, 'throughput median');
  change('fleets', 3, { throughput_cost: [-0.5, -0.5, -0.5] }, 'wrong summary');
  change('fleets', 0, timing(1), 'one fleet start');
  change('fleets', 0, { rounds: [] }, 'missing counts');
  change('fleets', 3, { paired_costs: Array(16).fill(null) }, 'non-numeric observations');
  // Change both A comparisons and the observations together. A consistent
  // measurement over budget must still fail for each of the two costs.
  for (const metric of ['call', 'throughput']) {
    reject(`high ${metric} cost`, 'fleets', ({ results }) => {
      const a = results[0]!;
      const byCall = metric === 'call';
      const calls = byCall ? 1600 : 800;
      Object.assign(a, timing(16 * calls), { call_mean_ms: byCall ? 2 : 1, enq_s: calls / 4 });
      for (const w of a.rounds as object[]) Object.assign(w, { calls, starts: calls, commits: calls, call_mean_ms: a.call_mean_ms });
      for (const pair of results.slice(3, 5)) {
        pair[byCall ? 'paired_costs' : 'paired_throughput_costs'] = Array(16).fill(0.5);
        pair[metric + '_cost'] = [0.5, 0.5, 0.5];
      }
    }, `${metric}_cost at least 10%`);
  }
  reject('null enqueue entries', 'enqueue', (run) => { run.results = Array(8).fill(null); });
  reject('duplicate enqueue', 'enqueue', (run) => { run.results[0] = run.results[1]!; });
  change('enqueue', 1, timing(1000), 'one producer only');
  reject('missing peak measurements', 'peak', (run) => {
    const { name, labels } = run.results[3]!;
    run.results[3] = { name, labels };
  });
  reject('short reads', 'reads', (run) => { run.params.seconds = 1; });
  reject('short wall time', 'reads', (run) => { run.duration_s = 1; });
  reject('tiny reads', 'reads18', (run) => { run.params.finished = 3; });
  change('reads', 1, { transactions: 3 }, 'short pgbench sample');
  change('hot', 1, { tasks_per_s: null }, 'missing hot-key throughput');
  change('fanout', 1, { server_cpu: null }, 'missing fanout CPU');
  change('wake', 0, { off_rates: [] }, 'missing wake control');
  reject('missing claim control', 'claims', (run) => { run.results.pop(); });
  expect(accepted).toEqual([]);
});
