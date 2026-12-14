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

test("ci.yml, called as a release, runs the suites a release needs: the e2e suite (conformance in it) on PostgreSQL 15 to 18 and the TLA+ models; it skips only the bench gate, which isn't required", () => {
  const text = readFileSync(join(REPO_ROOT, '.github', 'workflows', 'ci.yml'), 'utf8');
  expect(text).toMatch(/^ {2}workflow_call:\n {4}inputs:\n {6}release:\n(?: {8}.*\n)* {8}type: boolean\n/m);
  const ci = jobsOf('ci.yml');
  const e2e = ci.get('e2e')!;
  expect(e2e.lines.some((l) => /^ {8}postgres: \['15', '16', '17', '18'\]\s*$/.test(l))).toBe(true);
  // The main rows run the whole suite (no SUITE), tests/conformance with it.
  expect(e2e.lines.some((l) => l.includes('scripts/e2e.sh ${SUITE:+"$SUITE"}'))).toBe(true);
  expect(ci.get('tla')!.lines.some((l) => l.includes('scripts/check-tla.sh --module'))).toBe(true);

  // A called run fails its caller when any of its jobs fails, so only required jobs may run in it:
  // every job is in ci-passed's needs, is skipped for a release, or is allowed to fail.
  const required = new Set(ci.get('ci-passed')!.needs);
  // upgrade: a release crosses migrate with a mixed-version fleet (release gate 6, E17 Done-when 1).
  for (const name of ['lint', 'e2e', 'tla-models', 'tla', 'upgrade']) expect(required.has(name), `${name} is required`).toBe(true);
  const skipped = [...ci].filter(([, job]) => job.keys.get('if') === '${{ !inputs.release }}').map(([name]) => name);
  expect(skipped).toEqual(['bench-gate']);
  for (const name of ci.keys()) {
    if (name === 'ci-passed') continue;
    const mayFail = ci.get(name)!.keys.get('continue-on-error') === 'true';
    expect(required.has(name) || skipped.includes(name) || mayFail, `${name} is required, skipped for a release, or allowed to fail`).toBe(true);
  }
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
  expect(text).toMatch(/\.github\/scripts\/pgbouncer-role\.sh "\$RIPRESA_TEST_ADMIN_URL" ripresa_pooled \S+ 3000/);
  expect(text).toMatch(/\.github\/scripts\/start-pgbouncer\.sh 5432 ripresa_pooled /);
  expect(text).toMatch(/RIPRESA_TEST_POOLER_URL: postgres:\/\/ripresa_pooled:[^@]+@127\.0\.0\.1:6432\/postgres/);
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
  expect(steps).toContain('RIPRESA_BENCH_ENV: reference');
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
  expect(steps.slice(0, check)).toContain('sql/ripresa');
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

test('an asserted pass cannot hide a missed wake, a slow claim or one late recovery', () => {
  // Exercise the same offline CLI as a maintainer reviewing a download. All fixtures stay in memory.
  const cli = (option: string, data?: object) => spawnSync('python3', ['bench/reference.py', option], {
    cwd: REPO_ROOT, encoding: 'utf8', input: JSON.stringify(data),
  });
  const { commands, engine_sql_hash } = JSON.parse(cli('--plan').stdout);
  const runs = Object.fromEntries(Object.entries(commands as Record<string, string>).map(([key, command]) => [key, {
    environment: 'reference', git: { dirty: false, engine_sql_hash },
    benchmark: key === 'compare' ? key : command.split(' ')[0]!.split('/')[1]!.replace('.py', ''),
    postgres: { version_num: key === 'reads18' ? 180006 : 170011,
      settings: { fsync: 'on', synchronous_commit: 'on', full_page_writes: 'on' } },
    results: [] as object[],
  }]));
  function add(key: string, name: string, labels: object, n = 300) {
    const row = { name, labels, latency_ms: { n, p50: 0.1, p99: 0.5, max: 1 }, missed: 0,
      rows: 1, done: 5000, errors: 0, value: 1000, within_lease_plus_1s: '8/8', holds: true,
      paired_costs: Array(16).fill(0), call_cost: [0], throughput_cost: [0] };
    runs[key]!.results.push(row);
    return row;
  }
  for (const pending of [10000, 100000, 10000000]) add('claims', 'claim', { shape: 'fresh', pending, limit: 1 });
  const claim = add('claims', 'claim', { shape: 'fresh', pending: 1000000, limit: 1 });
  for (const shape of ['empty', 'priority', 'stranded', 'tomorrow']) {
    add('scale', 'claim', { shape, limit: 1, backlog: shape === 'empty' ? 0 : 1000000 });
  }
  for (const name of ['idle_tick', 'empty_history_pass', 'scrape']) {
    add('scale', name, { pending: 1000000, finished: name === 'idle_tick' ? 1000000 : 10000000 });
  }
  for (const bytes of [64, 4096, 65536]) add('scale', 'enqueue_payload', { bytes });
  for (const queues of [1, 1000]) add('scale', 'scrape_queues', { queues });
  for (const pinned of [true, false]) add('scale', 'snapshot_drain', { pinned, tasks: 20000 });
  const recovery = [1000, 3000].map((lease_ms) =>
    add('recovery', 'recovery', { lease_ms, poll_ms: 100, tick_cap_ms: 1000 }, 8));
  const send = [1, 8].map((workers) => {
    const labels = { sdk: 'python', workers, wake_ups: true };
    add('wake_sdk', 'wake_latency_sdk', labels, 200);
    add('wake_sdk', 'send_resume_sdk', { ...labels, wake_ups: false }, 200);
    return add('wake_sdk', 'send_resume_sdk', labels, 200);
  });
  add('held', 'claim_behind_held', { held: 1000000, limit: 1 }, 500);
  for (const workers of [16, 4]) {
    for (const fleet of ['A', 'B', 'C']) add('fleets', 'wake_fleet', { workers, fleet, total: 400 });
    add('fleets', 'wake_pair', { workers, pair: 'A-C' });
    for (const total of workers === 16 ? [8, 16, 32, 64, 128, 256] : [8, 64]) add('fanout', 'wake_fanout', { workers, total });
  }
  add('peak', 'wake_pair', { workers: 16, pair: 'A-C' });
  for (const [key, rate, workers] of [['rates', 200, 8], ['rates32', 200, 32], ['rates1000', 1000, 8]] as const) {
    for (const queue of ['own', 'key']) add(key, 'flow_rates', { rate, burst: rate, workers, seconds: 600, queue, backlog: 'held' });
  }
  for (const clients of [8, 32]) for (const shape of ['none', 'hot', 'spread']) add('hot', 'flow_hot_key', { clients, shape });
  for (const batch of [1, 1000]) for (const mode of ['arming', 'always']) add('wake', 'throughput', { batch, mode, producers: 8 });
  for (const keys of ['one queue', 'eight shards']) add('wake', 'contention', { keys, producers: 8 });
  for (const key of ['reads', 'reads18']) for (const clients of [16, 32]) add(key, 'reads_by_id', { clients });
  for (let i = 0; i < 8; i++) add('enqueue', 'enqueue', {});
  for (const shape of commands.drain.split('--shapes ')[1].split(',')) {
    const [checkpoints, workers, batch] = shape.split(':').map(Number);
    add('drain', 'drain', { checkpoints, workers, batch });
    for (const engine of ['ripresa', 'absurd', 'pgtask']) add('compare', 'drain', { engine, checkpoints, workers, batch });
  }
  const input = { schema: 1, environment: 'reference', engine_sql_hash, commands, runs, passed: true, failures: [] };
  const verify = () => cli('--check-stdin', input);
  const ok = verify();
  expect(ok.status, ok.stderr).toBe(0);
  claim.latency_ms = { n: 300, p50: 2, p99: 3, max: 4 };
  expect(verify().stderr).toContain('p50 2 ms');
  claim.latency_ms.p50 = 1;
  recovery[0]!.latency_ms.max = 2001;
  expect(verify().stderr).toContain('max 2001 ms');
  recovery[0]!.latency_ms.max = 2000;
  send[1]!.missed = 1;
  expect(verify().stderr).toContain('missed wake');
  send[1]!.missed = 0;
  send[1]!.latency_ms.p99 = send[1]!.latency_ms.max = 20;
  expect(verify().stderr).toContain('p99 20 ms');
});
