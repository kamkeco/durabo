// The workflows' job graphs, read from the YAML: what CI requires before "CI passed", and what a
// release needs before it signs or publishes anything (E15, Done-when 1: the suites run before every
// release). A dry run of the graph, which GitHub would otherwise only show on a run; actionlint
// (scripts/lint.sh) checks the files' syntax and the call's inputs.
//
// The reader knows only the layout these files use: jobs at two spaces under `jobs:`, a job's own
// keys at four, `needs` as one name or a flow list on one line.

import { readFileSync } from 'node:fs';
import { join } from 'node:path';

import { REPO_ROOT } from '../../fixtures/db.ts';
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
