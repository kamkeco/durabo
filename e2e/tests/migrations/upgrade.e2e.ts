// The upgrade CI job (E17 Done-when 1, release gate 6; design E, "The fleet run"): upgrade.ts runs it,
// these tests run it from ci/upgrade-from's version and show that it fails when it should. The
// default suite runs the short job (one worker of each SDK at the old version, a few seconds either
// side of the migration); DURABO_E2E_HEAVY=1 (CI's `upgrade` job) runs the long one: two of each,
// 30 s before and 60 s after, 200,000 tasks the migration's steps meet, and an upgrade from a real
// commit's archive (its engine and both its SDKs).

import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { REPO_ROOT } from '../../fixtures/db.ts';
import { sleep, waitUntil } from '../../support/wait.ts';
import { finished, startCli } from '../cli/helpers.ts';
import { DEMO, FINISH, bundleFile, bundleWith } from './helpers.ts';
import { engineChanged, ENGINE_PATHS, runUpgradeJob, upgradeFrom, upgradeRefusal } from './upgrade.ts';

const HEAVY = process.env.DURABO_E2E_HEAVY === '1';
const LONG = HEAVY ? { workers: 2, warmMs: 30_000, mixedMs: 60_000, seed: 200_000 } : {};

const git = (...args: string[]): string => execFileSync('git', args, { cwd: REPO_ROOT, encoding: 'utf8' }).trim();

test.describe('E17: the upgrade CI job', () => {
  test(`from ci/upgrade-from's version to this tree across DEMO, with a mixed fleet running: every task final as planned, no effect twice, no wait past the lock budget, the schema a fresh install's`, { timeout: HEAVY ? 1_800_000 : 300_000 }, async ({ procs }) => {
    const from = upgradeFrom();
    expect(from, 'ci/upgrade-from must name a version').not.toBe('UNSET');
    if (!process.env.DURABO_UPGRADE_FROM?.trim()) expect(from, 'CI upgrades from a pinned release').not.toBe('HEAD');
    const dir = mkdtempSync(join(tmpdir(), 'durabo-upgrade-'));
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
    // The commit before the last change to sql/durabo: its engine differs from this tree's, and
    // (before the first release candidate) no bundle step covers the difference.
    const last = git('log', '-1', '--format=%H', '--', 'sql/durabo');
    const before = `${last}^`;
    test.skip(
      !last || git('ls-tree', '--name-only', before, '--', 'sql/durabo') === '',
      'the engine has no earlier revision under sql/durabo to compare after the rename',
    );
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
    expect(refused.failures[0]).toBe(`the engine SQL changed since ${before} without a new migration version in sql/migrations/bundle.json`);
    expect(refused.failures[1]).toMatch(/^objects that differ between an install of the two engines \(\d+\): (relation|column|index|constraint|trigger|policy|sequence|type|function|view|event trigger|role function|schema) durabo/);
    expect(refused.failures[2]).toMatch(/^changed: .*sql\/durabo\//);
    expect(procs.list()).toEqual([]);
    expect(upgradeRefusal('HEAD')).toBeUndefined();
    // The last commit that changed the engine has this tree's engine SQL (unless the tree is edited).
    if (git('status', '--porcelain', '--', ...ENGINE_PATHS) === '') expect(upgradeRefusal(git('log', '-1', '--format=%H', '--', ...ENGINE_PATHS))).toBeUndefined();
  });

  test('a step that holds its lock past its budget fails the job: the hold, and the waits behind it', { timeout: 300_000 }, async ({ procs }) => {
    const { failures } = await runUpgradeJob({
      procs,
      from: 'HEAD',
      extra: [{ kind: 'tx', statement: 'alter table durabo.tasks add column e17_slow int; select pg_sleep(1.5)', verify: { column: ['durabo.tasks', 'e17_slow'] }, locks: 'AccessExclusiveLock', lock_budget_ms: 300, timeout_ms: 10_000 }],
      warmMs: 2_000,
      mixedMs: 1_000,
    });
    expect(failures.join('\n')).toMatch(/step 2\.\d+ held its AccessExclusiveLock for \d{4,} ms, past its lock budget of 300 ms/);
  });

  test('a step that drops a column the old workers use fails the job: their claims fail, so the workload never drains', { timeout: 300_000 }, async ({ procs }) => {
    const { failures } = await runUpgradeJob({
      procs,
      from: 'HEAD',
      extra: [{ kind: 'tx', statement: 'alter table durabo.leases drop column lease_ms', locks: 'AccessExclusiveLock', lock_budget_ms: 300, timeout_ms: 5_000 }],
      warmMs: 2_000,
      mixedMs: 1_000,
      drainMs: 20_000,
    });
    expect(failures.join('\n')).toMatch(/task\(s\) of the workload not final 20000 ms after the producer stopped/);
  });

  test('a step that waits most of its budget for a lock, holding none that blocks writes, and then holds its own briefly passes the job: the hold excludes the wait before it', { timeout: 300_000 }, async ({ procs }) => {
    // The analytics reader makes DEMO's ALTER wait up to its lock_timeout (= the budget) now and then,
    // and a hold timed as the whole message then counted that wait: 333 ms past 300 on 18.6
    // (2026-11-16) for an ALTER that held its lock about 33 ms. Here the wait is made on purpose: the
    // step queues on an advisory lock this test holds until the step has waited 175 ms, then holds an
    // AccessExclusiveLock on a table of its own for 150 ms; its message takes over 300 ms.
    const key = 20261116;
    const { failures, stats } = await runUpgradeJob({
      procs,
      from: 'HEAD',
      extra: [
        { kind: 'tx', statement: 'create table durabo.e17_side (id int)', locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000 },
        { kind: 'tx', statement: `select pg_advisory_xact_lock(${key}); alter table durabo.e17_side add column late int; select pg_sleep(0.15)`, locks: 'AccessExclusiveLock', lock_budget_ms: 300, timeout_ms: 10_000 },
      ],
      warmMs: 1_000,
      mixedMs: 1_000,
      alongside: async (url, migrator) => {
        const c = new pg.Client({ connectionString: url, application_name: 'e17-blocker' });
        c.on('error', () => {});
        await c.connect();
        await c.query('select pg_advisory_lock($1)', [key]);
        const released = (async () => {
          try {
            for (const deadline = Date.now() + 120_000; Date.now() < deadline; await sleep(5)) {
              const ms = (await c.query<{ ms: number }>(
                `select coalesce(max(1000 * extract(epoch from clock_timestamp() - l.waitstart)), 0)::float8 as ms
                   from pg_catalog.pg_locks as l join pg_catalog.pg_stat_activity as a on a.pid = l.pid
                  where a.application_name = $1 and l.locktype = 'advisory' and not l.granted and l.waitstart is not null`,
                [migrator],
              )).rows[0]!.ms;
              if (ms >= 175) break;
            }
          } finally {
            await c.query('select pg_advisory_unlock_all()').catch(() => {});
            await c.end().catch(() => {});
          }
        })();
        return () => released;
      },
    });
    console.log(`upgrade job with a wait before the hold: ${JSON.stringify(stats)}`);
    expect(failures).toEqual([]);
    const holds = stats.holds as { step: string; messageMs: number; waitMs: number; holdMs: number }[];
    const step = holds.at(-1)!;
    expect(step.messageMs, 'the step waited before its hold, so its message took longer than its budget').toBeGreaterThan(300);
    // The sampler's last sight of the wait, every 10 ms or so: below the 175 ms the blocker saw.
    expect(step.waitMs).toBeGreaterThanOrEqual(100);
    expect(step.holdMs).toBeGreaterThanOrEqual(150);
    expect(step.holdMs).toBeLessThanOrEqual(300);
  });

  test('a step that holds its lock past its budget fails the job while another database\'s migrator waits at the same step: the sampler counts only this run\'s session', { timeout: 300_000 }, async ({ db, procs }) => {
    // Final review D2-2: the sampler took every session named durabo-migrate in the cluster, so
    // another database's migrator, waiting 2.4 s at its own step 2.6, made this run's 2.6 (an
    // AccessExclusiveLock held 1.2 s, budget 300 ms) a hold of 0, and the job passed.
    const key = 774401;
    const holder = await db.session();
    await holder.query('select pg_advisory_lock($1)', [key]);
    const noOp = { kind: 'tx', statement: 'select 1', locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 10_000 };
    const file = bundleFile(await bundleWith(db, [{ name: 'D2 separate database migrator', steps: [
      ...Array.from({ length: 5 }, () => noOp),
      { kind: 'tx', statement: `select pg_advisory_xact_lock(${key})`, locks: 'AccessExclusiveLock', lock_budget_ms: 60_000, timeout_ms: 60_000 },
      FINISH,
    ] }]));
    let competitor: Awaited<ReturnType<typeof startCli>> | undefined;
    try {
      const result = await runUpgradeJob({
        procs, from: 'HEAD', warmMs: 1_000, mixedMs: 1_000,
        extra: [
          { kind: 'tx', statement: 'create table durabo.rv_side (id int)', locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000 },
          { kind: 'tx', statement: 'alter table durabo.rv_side add column late int; select pg_sleep(1.2)', locks: 'AccessExclusiveLock', lock_budget_ms: 300, timeout_ms: 10_000 },
        ],
        alongside: async () => {
          competitor = await startCli(procs, db, ['migrate', '--json'], { env: { DURABO_BUNDLE: file.path } });
          await waitUntil(async () => ((await db.query(`select 1 from pg_stat_activity where datname = current_database()
            and application_name = 'durabo-migrate' and wait_event_type = 'Lock' and query like '%migrate_done(2, 6)%'`)).length > 0 ? true : undefined),
          'the other database\'s migrator never reached step 2.6', { timeoutMs: 30_000 });
          return async () => {
            await holder.query('select pg_advisory_unlock($1)', [key]);
            const done = await finished(competitor!);
            expect({ code: done.code, stderr: done.stderr }).toEqual({ code: 0, stderr: '' });
          };
        },
      });
      console.log(`upgrade job beside another database's migrator: ${JSON.stringify(result.stats)}`);
      const own = (result.stats.holds as { step: string; status: string; messageMs: number; waitMs: number; holdMs: number }[]).find((h) => h.step === '2.6' && h.status === 'done')!;
      expect(own.messageMs).toBeGreaterThanOrEqual(1_200);
      expect(own.waitMs).toBeLessThan(100);
      expect(own.holdMs).toBeGreaterThanOrEqual(1_200);
      expect(result.failures.join('\n')).toMatch(/step 2\.6 held its AccessExclusiveLock for \d{4,} ms, past its lock budget of 300 ms/);
    } finally {
      await holder.query('select pg_advisory_unlock_all()').catch(() => {});
      if (competitor) await finished(competitor).catch(() => {});
      file.cleanup();
    }
  });

  test('a step that waits, fails with a serialization failure and then holds its lock past its budget fails the job: only the committed attempt\'s own waits are subtracted', { timeout: 300_000 }, async ({ procs }) => {
    // The re-review's D2-2: the job counted only 55P03 and 40P01 as failed attempts that waited, so
    // a first attempt that waited 175 ms and failed with 40001, then a retry holding its
    // AccessExclusiveLock 400 ms without waiting, was a hold of about 243 ms under a 300 ms budget.
    const key = 818900;
    const result = await runUpgradeJob({
      procs, from: 'HEAD', warmMs: 1_000, mixedMs: 1_000,
      extra: [
        { kind: 'tx', statement: 'create table durabo.e17_side (id int); create sequence durabo.e17_retry', locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000 },
        {
          kind: 'tx',
          statement: `do $$ begin if nextval('durabo.e17_retry') = 1 then perform pg_advisory_xact_lock(${key}); raise exception 'e17 forced retry' using errcode = '40001'; end if; end $$; ` +
            'alter table durabo.e17_side add column late int; select pg_sleep(0.4)',
          locks: 'AccessExclusiveLock',
          lock_budget_ms: 300,
          timeout_ms: 10_000,
        },
      ],
      alongside: async (url, migrator) => {
        const c = new pg.Client({ connectionString: url, application_name: 'e17-blocker' });
        c.on('error', () => {});
        await c.connect();
        await c.query('select pg_advisory_lock($1)', [key]);
        const released = (async () => {
          try {
            await waitUntil(async () => {
              const ms = (await c.query<{ ms: number }>(
                `select coalesce(max(1000 * extract(epoch from clock_timestamp() - l.waitstart)), 0)::float8 as ms
                   from pg_catalog.pg_locks as l join pg_catalog.pg_stat_activity as a on a.pid = l.pid
                  where a.datname = current_database() and a.application_name = $1 and l.locktype = 'advisory' and not l.granted`,
                [migrator],
              )).rows[0]!.ms;
              return ms >= 175 ? true : undefined;
            }, 'the first attempt waits 175 ms', { timeoutMs: 30_000, intervalMs: 5 });
          } finally {
            await c.query('select pg_advisory_unlock_all()').catch(() => {});
            await c.end().catch(() => {});
          }
        })();
        return () => released;
      },
    });
    console.log(`upgrade job with a failed attempt's wait before a long hold: ${JSON.stringify(result.stats)}`);
    const holds = result.stats.holds as { step: string; attempt: number; status: string; messageMs: number; waitMs: number; holdMs: number }[];
    const step = holds.find((h) => h.step === '2.6' && h.status === 'done')!;
    expect(step.messageMs).toBeGreaterThanOrEqual(400);
    expect(step.waitMs).toBeLessThan(100);
    expect(step.holdMs).toBeGreaterThanOrEqual(400);
    // The failed attempt's own wait came off its own message, not the retry's (FD2d: by attempt).
    const failed = holds.find((h) => h.step === '2.6' && h.status === '40001')!;
    expect({ attempt: failed.attempt, waited: failed.waitMs >= 100, within: failed.holdMs <= 300 }).toEqual({ attempt: 1, waited: true, within: true });
    expect(result.failures.join('\n')).toMatch(/step 2\.6 held its AccessExclusiveLock for \d+ ms, past its lock budget of 300 ms, in attempt 2, which committed \(done\)/);
  });

  // Re-review D2b-2 (FD2d): every attempt's hold counts, a failed one's too. The step holds its
  // AccessExclusiveLock 600 ms in its first attempt, which then fails with a retryable SQLSTATE, and
  // its retry commits at once: the job measured only the committed attempt and passed.
  for (const code of ['40001', '40P01', '55P03']) {
    test(`D2b-2: an attempt that holds its lock past its budget and then fails with ${code} fails the job, naming that attempt and its SQLSTATE`, { timeout: 300_000 }, async ({ procs }) => {
      const result = await runUpgradeJob({
        procs, from: 'HEAD', warmMs: 1_000, mixedMs: 1_000,
        extra: [
          { kind: 'tx', statement: 'create table durabo.fd2d_failed_hold (id int); create sequence durabo.fd2d_failed_try', locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000 },
          {
            kind: 'tx',
            statement: 'alter table durabo.fd2d_failed_hold add column late int; ' +
              `do $$ begin if nextval('durabo.fd2d_failed_try') = 1 then perform pg_sleep(0.6); raise exception 'fd2d failed long hold' using errcode = '${code}'; end if; end $$`,
            locks: 'AccessExclusiveLock',
            lock_budget_ms: 300,
            timeout_ms: 10_000,
          },
        ],
      });
      console.log(`upgrade job with a failed attempt's long hold (${code}): ${JSON.stringify(result.stats)}`);
      expect(result.failures.join('\n')).toMatch(new RegExp(`step 2\\.\\d+ held its AccessExclusiveLock for \\d{3,} ms, past its lock budget of 300 ms, in attempt 1, which failed with ${code} \\(its message took \\d+ ms, \\d+ of them waiting for a lock while holding none that blocks writes; the sampler looked every \\d+ ms at most, the measurement's resolution\\)`));
    });
  }

  // Re-review D2b-3 (FD2d): three attempts that fail at once, too fast for the sampler to see, then
  // one that waits 175 ms holding nothing that blocks writes and holds its lock 150 ms. The job read
  // the attempts by counting the transactions it saw, so it counted the whole 330 ms message as the
  // hold; each wait is now attributed to its attempt by the message's leading comment.
  test('D2b-3: fast failed attempts the sampler never sees don\'t turn a legal wait plus hold into a failure', { timeout: 300_000 }, async ({ procs }) => {
    const key = 818931;
    const result = await runUpgradeJob({
      procs, from: 'HEAD', warmMs: 1_000, mixedMs: 1_000,
      extra: [
        { kind: 'tx', statement: 'create table durabo.fd2d_short_hold (id int); create sequence durabo.fd2d_short_try', locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000 },
        {
          kind: 'tx',
          statement: `do $$ declare n bigint := nextval('durabo.fd2d_short_try'); begin if n <= 3 then raise exception 'fd2d short retry' using errcode = (array['40001', '40P01', '55P03'])[n]; end if; end $$; ` +
            `select pg_advisory_xact_lock(${key}); alter table durabo.fd2d_short_hold add column late int; select pg_sleep(0.15)`,
          locks: 'AccessExclusiveLock',
          lock_budget_ms: 300,
          timeout_ms: 10_000,
        },
      ],
      alongside: async (url, migrator) => {
        const c = new pg.Client({ connectionString: url, application_name: 'fd2d-short-blocker' });
        c.on('error', () => {});
        await c.connect();
        await c.query('select pg_advisory_lock($1)', [key]);
        const released = (async () => {
          try {
            await waitUntil(async () => {
              const ms = (await c.query<{ ms: number }>(
                `select coalesce(max(1000 * extract(epoch from clock_timestamp() - l.waitstart)), 0)::float8 as ms
                   from pg_catalog.pg_locks as l join pg_catalog.pg_stat_activity as a on a.pid = l.pid
                  where a.datname = current_database() and a.application_name = $1 and l.locktype = 'advisory' and not l.granted and l.waitstart is not null`,
                [migrator],
              )).rows[0]!.ms;
              return ms >= 175 ? true : undefined;
            }, 'the committed attempt waits 175 ms', { timeoutMs: 30_000, intervalMs: 5 });
          } finally {
            await c.query('select pg_advisory_unlock_all()').catch(() => {});
            await c.end().catch(() => {});
          }
        })();
        return () => released;
      },
    });
    console.log(`upgrade job with fast failed attempts before a wait and a hold: ${JSON.stringify(result.stats)}`);
    expect(result.failures).toEqual([]);
    const holds = result.stats.holds as { step: string; attempt: number; status: string; waitMs: number; holdMs: number }[];
    const attempts = holds.filter((h) => h.step === holds.at(-1)!.step);
    expect(attempts.map((h) => `${h.attempt} ${h.status}`)).toEqual(['1 40001', '2 40P01', '3 55P03', '4 done']);
    expect(attempts.at(-1)!.waitMs).toBeGreaterThanOrEqual(100);
    expect(attempts.at(-1)!.holdMs).toBeGreaterThanOrEqual(150);
  });

  test('FD2e: a competing CLI with the same database, application, bundle, step and attempt cannot hide a long hold', { timeout: 300_000 }, async ({ db, procs }) => {
    // Both CLIs execute 2.6#1. The first waits, then fails. Only the measured one holds the table.
    const key = 818945;
    const extra = [
      { kind: 'tx', statement: 'create table durabo.run_side (id int)', locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000 },
      {
        kind: 'tx',
        statement: `do $$ begin if current_setting('durabo.first_run', true) = 'on' then
                      perform pg_advisory_xact_lock(${key}); raise exception 'interrupted first run'; end if; end $$;
                    alter table durabo.run_side add column late int; select pg_sleep(1.5)`,
        locks: 'AccessExclusiveLock', lock_budget_ms: 1_200, timeout_ms: 10_000,
      },
    ];
    const file = bundleFile(await bundleWith(db, [{
      name: 'e17 demo: the upgrade job', steps: [...DEMO.filter((s) => s.kind !== 'check' && s !== FINISH), ...extra, FINISH],
    }]));
    try {
      const result = await runUpgradeJob({
        procs, from: 'HEAD', warmMs: 1_000, mixedMs: 1_000, extra,
        alongside: async (url, migrator) => {
          const c = new pg.Client({ connectionString: url });
          await c.connect();
          try {
            await c.query('select pg_advisory_lock($1)', [key]);
            const other = await startCli(procs, null, ['migrate', '--json'], {
              url, env: { PGAPPNAME: migrator, DURABO_BUNDLE: file.path, PGOPTIONS: '-c durabo.first_run=on' },
            });
            await waitUntil(async () => (await c.query(`
              select 1 from pg_locks l join pg_stat_activity a on a.pid = l.pid
               where a.datname = current_database() and a.application_name = $1 and l.locktype = 'advisory'
                 and not l.granted and l.objid = $2 and a.query like '%migrate_done(2, 6)%'`, [migrator, key])).rowCount || undefined,
            'the other CLI never reached step 2.6', { timeoutMs: 30_000 });
            // Keep its wait visible while the measured process starts and waits for the migration lock.
            const release = sleep(650).then(() => c.end());
            return async () => {
              await release;
              const first = await finished(other);
              expect(first.code).toBe(7);
              expect(first.stderr).toContain('interrupted first run');
            };
          } catch (error) {
            await c.end();
            throw error;
          }
        },
      });
      const holds = result.stats.holds as { step: string; attempt: number; waitMs: number; holdMs: number }[];
      const own = holds.find((h) => h.step === '2.6' && h.attempt === 1)!;
      expect(own.waitMs).toBe(0);
      expect(own.holdMs).toBeGreaterThanOrEqual(1_500);
      expect(result.failures.join('\n')).toContain('past its lock budget of 1200 ms, in attempt 1, which committed');
    } finally {
      file.cleanup();
    }
  });

  test('FD2e: the job retains earlier steps and the last failed message when the CLI stops', { timeout: 300_000 }, async ({ procs }) => {
    const { failures, stats } = await runUpgradeJob({
      procs, from: 'HEAD', warmMs: 1_000, mixedMs: 1_000,
      extra: [{
        kind: 'tx', statement: "create table durabo.terminal (id int); select pg_sleep(0.4); do $$ begin raise exception 'terminal'; end $$",
        locks: 'AccessExclusiveLock', lock_budget_ms: 200, timeout_ms: 10_000,
      }],
    });
    expect(failures.join('\n')).toContain('migrate exited 7');
    expect(failures.join('\n')).toContain('past its lock budget of 200 ms, in attempt 1, which failed with P0001');
    expect((stats.holds as { step: string }[]).map((h) => h.step)).toContain('2.1');
  });

  test('a step whose result depends on the data an install holds fails the job: the upgraded schema differs from a fresh install plus the same migration', { timeout: 300_000 }, async ({ procs }) => {
    const { failures } = await runUpgradeJob({
      procs,
      from: 'HEAD',
      extra: [{ kind: 'tx', statement: 'do $$ begin if exists (select 1 from durabo.tasks) then create table durabo.e17_only_with_tasks (id int); end if; end $$', locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000 }],
      warmMs: 1_000,
      mixedMs: 1_000,
    });
    expect(failures).toHaveLength(1);
    expect(failures[0]).toMatch(/^the upgraded schema differs from a fresh install of HEAD plus the same migration: 2 line\(s\) only after the upgrade, 0 only in the fresh install: \+ column durabo\.e17_only_with_tasks #1 id integer/);
  });

  test('heavy: from the last commit that changed the engine, its own engine and both its SDKs from git archive', { timeout: 1_800_000 }, async ({ procs }) => {
    test.skip(!HEAVY, 'DURABO_E2E_HEAVY=1 (the CI job): an archive, its virtualenv and the long run');
    const from = git('log', '-1', '--format=%H', '--', ...ENGINE_PATHS);
    const { failures, stats } = await runUpgradeJob({ procs, from, ...LONG });
    console.log(`upgrade job from ${from}: ${JSON.stringify(stats)}`);
    expect(failures).toEqual([]);
  });
});
