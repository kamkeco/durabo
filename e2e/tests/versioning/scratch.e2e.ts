// The scratch servers' lifecycle (e2e/support/scratch-postgres.ts, E11 engine round 1f): nothing
// a scratch primary or its standby made is left behind, when its start fails partway (B2), or when
// the process that owns them is killed (B1): its guardian, or else the sweep at the start of an e2e
// run, stops both servers and removes the directory; the sweep never touches a live owner's.

import { execFileSync } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import type { ManagedProcess, Processes } from '../../fixtures/index.ts';
import { E2E_DIR } from '../../support/paths.ts';
import * as scratch from '../../support/scratch-postgres.ts';
import { waitUntil } from '../../support/wait.ts';

const { pgBin, skipWithoutPg, withScratch } = scratch;

/** The binaries for scratch servers of the tests' own. */
const BIN = pgBin();
/** The process that owns the scratch servers in these tests. */
const OWNER = join(E2E_DIR, 'tests', 'versioning', 'scratch-owner.ts');

test("E11 engine round 1f, B2: a port startScratchPrimary can't have (listen fails with EMFILE) rejects the start and leaves no directory behind", { timeout: 60_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const run = await procs.node('scratch-owner', OWNER, ['freeport-fails'], { env: { RIPRESA_E2E_PG_BIN: BIN } });
  expect(await run.waitForExit({ timeoutMs: 30_000 })).toEqual({ code: 0, signal: null });
  const out = run.output('out');
  const made = [...out.matchAll(/^made (\S+)$/gm)].map((m) => m[1] as string);
  try {
    expect(out).toMatch(/^rejected injected listen EMFILE$/m);
    expect(made).toHaveLength(1);
    expect(made.filter((dir) => existsSync(dir))).toEqual([]);
  } finally {
    for (const dir of made) rmSync(dir, { recursive: true, force: true });
  }
});

const alive = (pid: number): boolean => {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === 'EPERM';
  }
};

/** The postmaster's pid, from the first line of postmaster.pid in `data`. */
const postmaster = (data: string): number => Number(readFileSync(join(data, 'postmaster.pid'), 'utf8').split('\n')[0]);

interface Pair {
  readonly owner: ManagedProcess;
  readonly dir: string;
  /** The primary's and the standby's postmasters. */
  readonly pids: readonly number[];
}

/** A scratch primary and standby held by a scratch-owner.ts process. */
async function holdPair(procs: Processes): Promise<Pair> {
  const owner = await procs.node('scratch-owner', OWNER, ['hold'], { env: { RIPRESA_E2E_PG_BIN: BIN }, ready: /^ready /, readyTimeoutMs: 120_000 });
  const line = await owner.waitForLine(/^ready (.*)$/);
  const { dir } = JSON.parse(line.match[1] as string) as { dir: string };
  return { owner, dir, pids: ['data', 'standby'].map((d) => postmaster(join(dir, d))) };
}

/** What a failed test leaves: both servers stopped, the directory removed. */
function dropPair(pair: Pair): void {
  for (const d of ['standby', 'data']) {
    try {
      execFileSync(join(BIN as string, 'pg_ctl'), ['-D', join(pair.dir, d), '-m', 'immediate', '-w', 'stop'], { stdio: 'pipe' });
    } catch {
      // Not running.
    }
  }
  rmSync(pair.dir, { recursive: true, force: true });
}

const gone = (pair: Pair): boolean => !existsSync(pair.dir) && pair.pids.every((pid) => !alive(pid));

for (const signal of ['SIGTERM', 'SIGKILL'] as const) {
  test(`E11 engine round 1f, B1: when the process that owns a scratch primary and standby is killed by ${signal}, its guardian stops both servers and removes their directory`, { timeout: 180_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
    const pair = await holdPair(procs);
    try {
      expect(pair.pids.map(alive)).toEqual([true, true]);
      pair.owner.signal(signal);
      expect((await pair.owner.waitForExit({ timeoutMs: 10_000 })).signal).toBe(signal);
      // The guardian polls every second: about 2 s, more on a loaded machine.
      await waitUntil(() => (gone(pair) ? true : undefined), `both scratch servers in ${pair.dir} stopped and the directory removed`, { timeoutMs: 15_000, intervalMs: 100 });
    } finally {
      dropPair(pair);
    }
  });
}

test('E11 engine round 1f, B1: a scratch pair whose owner and guardian were both killed is removed by the sweep at the start of an e2e run', { timeout: 180_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const pair = await holdPair(procs);
  try {
    const guardian = Number(readFileSync(join(pair.dir, 'guardian.pid'), 'utf8'));
    process.kill(guardian, 'SIGKILL');
    await pair.owner.kill();
    await waitUntil(() => (alive(guardian) ? undefined : true), `the guardian (pid ${guardian}) to be gone`, { timeoutMs: 10_000 });
    // Nothing else stops them now.
    expect(pair.pids.map(alive)).toEqual([true, true]);
    expect(existsSync(pair.dir)).toBe(true);
    expect(scratch.sweepScratch({ only: (dir) => dir === pair.dir })).toEqual([pair.dir]);
    expect(gone(pair)).toBe(true);
  } finally {
    dropPair(pair);
  }
});

test("E11 engine round 1f, B1: the sweep leaves a live owner's scratch pair alone, and a directory without an owner record; an owner record whose pid now has another start time is a gone owner's", { timeout: 180_000, skip: skipWithoutPg(BIN) }, async () => {
  const bare = mkdtempSync('/tmp/ripresa-scratch-');
  const reused = mkdtempSync('/tmp/ripresa-scratch-');
  try {
    // This process's pid, but not its start time: the pid of a process that is gone, reused.
    writeFileSync(join(reused, 'owner.json'), JSON.stringify({ pid: process.pid, start: 'Thu Jan 1 00:00:00 1970', bin: BIN }));
    await withScratch(BIN, { standby: true }, async (s) => {
      const pids = ['data', 'standby'].map((d) => postmaster(join(s.primary.dir, d)));
      const mine = [s.primary.dir, bare, reused];
      expect(scratch.sweepScratch({ only: (dir) => mine.includes(dir) })).toEqual([reused]);
      expect([existsSync(s.primary.dir), existsSync(bare), existsSync(reused)]).toEqual([true, true, false]);
      expect(pids.map(alive)).toEqual([true, true]);
      await s.db.query('create table swept (n int)');
      await s.db.query('insert into swept values (1)');
      await s.replayed();
      const standby = await s.standby();
      expect((await standby.query('select n from swept')).rows).toEqual([{ n: 1 }]);
    });
  } finally {
    rmSync(bare, { recursive: true, force: true });
    rmSync(reused, { recursive: true, force: true });
  }
});
