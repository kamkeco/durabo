// The upgrade CI job (E17 Done-when 1, release gate 6; design E, "The fleet run"): upgrade.ts runs it,
// these tests run it from ci/upgrade-from's version and show that it fails when it should. The
// default suite runs the short job (one worker of each SDK at the old version, a few seconds either
// side of the migration); RIPRESA_E2E_HEAVY=1 (CI's `upgrade` job) runs the long one: two of each,
// 30 s before and 60 s after, 200,000 tasks the migration's steps meet, and an upgrade from a real
// commit's archive (its engine and both its SDKs).

import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { REPO_ROOT } from '../../fixtures/db.ts';
import { DEMO } from './helpers.ts';
import { engineChanged, ENGINE_PATHS, runUpgradeJob, upgradeFrom, upgradeRefusal } from './upgrade.ts';

const HEAVY = process.env.RIPRESA_E2E_HEAVY === '1';
const LONG = HEAVY ? { workers: 2, warmMs: 30_000, mixedMs: 60_000, seed: 200_000 } : {};

const git = (...args: string[]): string => execFileSync('git', args, { cwd: REPO_ROOT, encoding: 'utf8' }).trim();

test.describe('E17: the upgrade CI job', () => {
  test(`from ci/upgrade-from's version to this tree across DEMO, with a mixed fleet running: every task final as planned, no effect twice, no wait past the lock budget, the schema a fresh install's`, { timeout: HEAVY ? 1_800_000 : 300_000 }, async ({ procs }) => {
    const from = upgradeFrom();
    expect(from, 'ci/upgrade-from holds HEAD until the first release candidate, then a commit or tag; UNSET is no version').not.toBe('UNSET');
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-upgrade-'));
    try {
      const dryRunFile = join(dir, 'dry-run.json');
      const { failures, stats } = await runUpgradeJob({ procs, from, dryRunFile, ...LONG });
      console.log(`upgrade job: ${JSON.stringify(stats)}`);
      expect(failures).toEqual([]);
      // The dry run the upgrade guide is made from: every step DEMO adds, none of the base.
      const dry = JSON.parse(readFileSync(dryRunFile, 'utf8')) as { result: { plan: { kind: string }[] } };
      expect(dry.result.plan.map((s) => s.kind)).toEqual(DEMO.filter((s) => s.kind !== 'check').map((s) => s.kind));
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('a from-commit whose engine SQL this tree changed without a bundle step fails the job with what changed, before anything runs; HEAD and a commit with the same engine SQL pass the check', async ({ procs }) => {
    // The commit before the last change to sql/ripresa: its engine differs from this tree's, and
    // (before the first release candidate) no bundle step covers the difference.
    const last = git('log', '-1', '--format=%H', '--', 'sql/ripresa');
    const before = `${last}^`;
    const versions = (spec: string): number[] => (JSON.parse(spec) as { migrations: { version: number }[] }).migrations.map((m) => m.version);
    test.skip(
      JSON.stringify(versions(git('show', `${before}:sql/migrations/bundle.json`))) !== JSON.stringify(versions(readFileSync(join(REPO_ROOT, 'sql/migrations/bundle.json'), 'utf8'))),
      'a bundle step was added since that commit: the check then lets the upgrade run',
    );
    const refused = await runUpgradeJob({ procs, from: before });
    // The coordinator's message (epics/STATUS.md, Decisions), then the objects that differ between the
    // two engines' installs, then the files: not a catalog diff after a whole run.
    expect(refused.failures).toHaveLength(3);
    expect(refused.failures[0]).toBe(engineChanged(before));
    expect(refused.failures[0]).toBe(`the base was edited since ${before}; before the first release candidate the base bundle is edited in place, set ci/upgrade-from to HEAD`);
    expect(refused.failures[1]).toMatch(/^objects that differ between an install of the two engines \(\d+\): (relation|column|index|constraint|trigger|policy|sequence|type|function|view|event trigger|role function|schema) ripresa/);
    expect(refused.failures[2]).toMatch(/^changed: .*sql\/ripresa\//);
    expect(procs.list()).toEqual([]);
    expect(upgradeRefusal('HEAD')).toBeUndefined();
    // The last commit that changed the engine has this tree's engine SQL (unless the tree is edited).
    if (git('status', '--porcelain', '--', ...ENGINE_PATHS) === '') expect(upgradeRefusal(git('log', '-1', '--format=%H', '--', ...ENGINE_PATHS))).toBeUndefined();
  });

  test('a step that holds its lock past its budget fails the job: the hold, and the waits behind it', { timeout: 300_000 }, async ({ procs }) => {
    const { failures } = await runUpgradeJob({
      procs,
      from: 'HEAD',
      extra: [{ kind: 'tx', statement: 'alter table ripresa.tasks add column e17_slow int; select pg_sleep(1.5)', verify: { column: ['ripresa.tasks', 'e17_slow'] }, locks: 'AccessExclusiveLock', lock_budget_ms: 300, timeout_ms: 10_000 }],
      warmMs: 2_000,
      mixedMs: 1_000,
    });
    expect(failures.join('\n')).toMatch(/step 2\.\d+ held its AccessExclusiveLock for \d{4,} ms, past its lock budget of 300 ms/);
  });

  test('a step that drops a column the old workers use fails the job: their claims fail, so the workload never drains', { timeout: 300_000 }, async ({ procs }) => {
    const { failures } = await runUpgradeJob({
      procs,
      from: 'HEAD',
      extra: [{ kind: 'tx', statement: 'alter table ripresa.leases drop column lease_ms', locks: 'AccessExclusiveLock', lock_budget_ms: 300, timeout_ms: 5_000 }],
      warmMs: 2_000,
      mixedMs: 1_000,
      drainMs: 20_000,
    });
    expect(failures.join('\n')).toMatch(/task\(s\) of the workload not final 20000 ms after the producer stopped/);
  });

  test('a step whose result depends on the data an install holds fails the job: the upgraded schema differs from a fresh install plus the same migration', { timeout: 300_000 }, async ({ procs }) => {
    const { failures } = await runUpgradeJob({
      procs,
      from: 'HEAD',
      extra: [{ kind: 'tx', statement: 'do $$ begin if exists (select 1 from ripresa.tasks) then create table ripresa.e17_only_with_tasks (id int); end if; end $$', locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000 }],
      warmMs: 1_000,
      mixedMs: 1_000,
    });
    expect(failures).toHaveLength(1);
    expect(failures[0]).toMatch(/^the upgraded schema differs from a fresh install of HEAD plus the same migration: 2 line\(s\) only after the upgrade, 0 only in the fresh install: \+ column ripresa\.e17_only_with_tasks #1 id integer/);
  });

  test('heavy: from the last commit that changed the engine, its own engine and both its SDKs from git archive', { timeout: 1_800_000 }, async ({ procs }) => {
    test.skip(!HEAVY, 'RIPRESA_E2E_HEAVY=1 (the CI job): an archive, its virtualenv and the long run');
    const from = git('log', '-1', '--format=%H', '--', ...ENGINE_PATHS);
    const { failures, stats } = await runUpgradeJob({ procs, from, ...LONG });
    console.log(`upgrade job from ${from}: ${JSON.stringify(stats)}`);
    expect(failures).toEqual([]);
  });
});
