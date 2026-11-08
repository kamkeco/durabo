// The scratch servers' lifecycle (e2e/support/scratch-postgres.ts and scratch-guardian.ts, E11
// engine round 1g): nothing a scratch primary or its standby made is left behind, whether its start
// fails partway (round 1f's B2), its test passes or fails, or the process that owns it is killed
// (its guardian tears down on its stdin's EOF); a directory whose guardian was killed too goes at
// the next sweep, and its orphaned servers stop by themselves (the postmaster's lock-file recheck).
// And the cleanup destroys nothing it doesn't own (round 1f's review, B1 to B3): the sweep's notion
// of liveness is a socket, not `ps`, so neither another TZ nor an empty PATH makes a live guardian
// look gone; it never signals anything, so neither a data directory symlinked to another server
// nor a stale postmaster.pid naming another process gets that process stopped; and a directory
// without a socket (being made) is never removed.
//
// The sweeps run in a process of their own (scratch-owner.ts sweep), with the environment a test
// gives it. The made-up orphans carry an owner.json, round 1f's record of a gone owner, as well as
// a socket nothing listens on, so that each test also runs as is against 3ff0e923's sweep.

import { execFileSync } from 'node:child_process';
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, symlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import type { ManagedProcess, Processes } from '../../fixtures/index.ts';
import { E2E_DIR } from '../../support/paths.ts';
import { pgBin, skipWithoutPg, withScratch } from '../../support/scratch-postgres.ts';
import { waitUntil } from '../../support/wait.ts';
import { lock, unlock } from './scratch-lock.ts';

/** The binaries for scratch servers of the tests' own. */
const BIN = pgBin();
/** The process that owns the scratch servers in these tests, and runs their sweeps. */
const OWNER = join(E2E_DIR, 'tests', 'versioning', 'scratch-owner.ts');
const HEAVY = process.env.RIPRESA_E2E_HEAVY === '1';
const SCRATCH = '/tmp/ripresa-scratch-';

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

// Round 1j (Astra's follow-up to round 1i): freePort is bounded. At 291bc84f it waits forever, and
// the owner exits on the unsettled await without a `rejected` line.
test("E11 engine round 1j: a port startScratchPrimary waits for in vain (listen never answers) rejects the start within freePort's 10 s and leaves no directory behind", { timeout: 60_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const run = await procs.node('scratch-owner', OWNER, ['freeport-hangs'], { env: { RIPRESA_E2E_PG_BIN: BIN } });
  expect(await run.waitForExit({ timeoutMs: 40_000 })).toEqual({ code: 0, signal: null });
  const out = run.output('out');
  const made = [...out.matchAll(/^made (\S+)$/gm)].map((m) => m[1] as string);
  try {
    expect(out).toMatch(/^rejected no free port: listening on 127\.0\.0\.1 and closing took over 10000 ms$/m);
    expect(made).toHaveLength(1);
    expect(made.filter((dir) => existsSync(dir))).toEqual([]);
  } finally {
    for (const dir of made) rmSync(dir, { recursive: true, force: true });
  }
});

/** Whether a process has `pid`: signal 0, which sends nothing. */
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
async function holdPair(procs: Processes, env: Record<string, string> = {}): Promise<Pair> {
  const owner = await procs.node('scratch-owner', OWNER, ['hold'], { env: { RIPRESA_E2E_PG_BIN: BIN, ...env }, ready: /^ready /, readyTimeoutMs: 120_000 });
  const line = await owner.waitForLine(/^ready (.*)$/);
  const { dir } = JSON.parse(line.match[1] as string) as { dir: string };
  return { owner, dir, pids: ['data', 'standby'].map((d) => postmaster(join(dir, d))) };
}

/**
 * What a test leaves: its owner killed (its guardian then tears down), and the directory removed
 * if it's still there (a server still running in it then stops by itself within about a minute).
 */
async function dropPair(pair: Pair): Promise<void> {
  await pair.owner.kill().catch(() => {});
  await waitUntil(() => (existsSync(pair.dir) ? undefined : true), `${pair.dir} removed`, { timeoutMs: 10_000 }).catch(() => {});
  rmSync(pair.dir, { recursive: true, force: true });
}

// Round 1h (round 1g's B4): the owner holds the guardian from the moment spawn returns, so a start
// that fails after it (guardian.pid's write, or the first server's start) stops it before rejecting.
for (const failure of ['pidfile', 'start'] as const) {
  const what = failure === 'pidfile' ? "guardian.pid's write fails (ENOSPC) after its guardian listens" : "the answer to the first server's start is lost (the connection reset once the server runs)";
  test(`E11 engine round 1h (round 1g's B4): when ${what}, startScratchPrimary rejects with its guardian and servers exited and its directory removed, while the owner lives on`, { timeout: 240_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
    const owner = await procs.node('scratch-owner', OWNER, [`${failure}-fails`], { env: { RIPRESA_E2E_PG_BIN: BIN }, ready: /^rejected /, readyTimeoutMs: 200_000 });
    const out = owner.output('out');
    const made = [...out.matchAll(/^made (\S+)$/gm)].map((m) => m[1] as string);
    const pids = (name: string): number[] => [...out.matchAll(new RegExp(`^${name} (\\d+)$`, 'gm'))].map((m) => Number(m[1]));
    const guardians = pids('guardian');
    try {
      expect(out).toMatch(failure === 'pidfile' ? /^rejected injected ENOSPC writing guardian\.pid$/m : /^rejected injected ECONNRESET answering the first start$/m);
      expect(made).toHaveLength(1);
      expect(guardians).toHaveLength(1);
      if (failure === 'start') expect(pids('postmaster')).toHaveLength(1);
      // Right after the rejection, its owner still running.
      expect({
        owner: owner.exitStatus,
        guardian: guardians.map(alive),
        postmaster: pids('postmaster').map(alive),
        directory: made.filter((dir) => existsSync(dir)),
      }).toEqual({ owner: undefined, guardian: [false], postmaster: pids('postmaster').map(() => false), directory: [] });
    } finally {
      // At 18f11414 the guardian lives on until its owner exits: its stdin's EOF tears it down.
      await owner.kill().catch(() => {});
      await waitUntil(() => (guardians.some(alive) ? undefined : true), 'the guardian gone', { timeoutMs: 30_000 }).catch(() => {});
      for (const dir of made) rmSync(dir, { recursive: true, force: true });
    }
  });
}

/** What a scratch-owner.ts checkout-throws or query-hangs owner holds: its `ready` line. */
interface Held {
  readonly dir: string;
  /** The primary's and the standby's postmasters. */
  readonly pids: readonly number[];
  readonly guardian: number;
}

const held = (owner: ManagedProcess): Held => JSON.parse((/^ready (.*)$/m.exec(owner.output('out')) as RegExpExecArray)[1] as string) as Held;

/** Which of a held pair's processes are alive, and whether its directory is there. */
const left = (h: Held): { guardian: boolean; postmasters: boolean[]; directory: boolean } => ({ guardian: alive(h.guardian), postmasters: h.pids.map(alive), directory: existsSync(h.dir) });
const NOTHING_LEFT = { guardian: false, postmasters: [false, false], directory: false };

/** After a test: its owner killed, its guardian given time to tear down, the directory removed. */
async function dropHeld(owner: ManagedProcess, h: Held | undefined): Promise<void> {
  await owner.kill().catch(() => {});
  if (h === undefined) return;
  await waitUntil(() => (alive(h.guardian) ? undefined : true), 'the guardian gone', { timeoutMs: 30_000 }).catch(() => {});
  rmSync(h.dir, { recursive: true, force: true });
}

// Round 1i (round 1h's B5): withScratch stops its servers before it ends a pool or a client, and
// ends each for a bounded time, so a client the callback never released can't hold the teardown.
test("E11 engine round 1i (round 1h's B5): when the callback of withScratch checks out a pool client and throws, withScratch rejects within 15 s with its guardian, servers and directory gone, while the owner lives on", { timeout: 240_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const owner = await procs.node('scratch-owner', OWNER, ['checkout-throws'], { env: { RIPRESA_E2E_PG_BIN: BIN }, ready: /^threw$/, readyTimeoutMs: 200_000 });
  const h = held(owner);
  try {
    expect(h.pids).toHaveLength(2);
    // At 7958637f it never settles: pool.end() waits for the checked-out client, before the servers stop.
    const settled = await owner.waitForLine(/^(rejected|resolved)\b.*$/, { timeoutMs: 15_000 });
    expect(settled.text).toBe('rejected callback failed after pool checkout');
    expect({ owner: owner.exitStatus, ...left(h) }).toEqual({ owner: undefined, ...NOTHING_LEFT });
  } finally {
    await dropHeld(owner, h);
  }
});

// Round 1j (round 1i's S1): the pool's clients get their no-op error listener only at teardown.
test("E11 engine round 1j (round 1i's S1): when a pool client the callback of withScratch holds idle in a transaction loses its connection, the error reaches the owner, and nothing is left", { timeout: 240_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const owner = await procs.node('scratch-owner', OWNER, ['idle-dies'], { env: { RIPRESA_E2E_PG_BIN: BIN }, ready: /^(rejected|resolved)\b/, readyTimeoutMs: 200_000 });
  const ready = /^ready (.*)$/m.exec(owner.output('out'));
  const h = ready === null ? undefined : (JSON.parse(ready[1] as string) as { dir: string; postmaster: number });
  try {
    expect(h).toBeDefined();
    const { dir, postmaster: pid } = h as { dir: string; postmaster: number };
    // At 291bc84f the error is swallowed: `resolved passed`, and no `uncaught` line.
    expect(owner.output('out')).toMatch(/^uncaught .*terminat/m);
    expect({ directory: existsSync(dir), postmaster: alive(pid) }).toEqual({ directory: false, postmaster: false });
  } finally {
    await owner.kill().catch(() => {});
    if (h !== undefined) rmSync(h.dir, { recursive: true, force: true });
  }
});

// Round 1j (Astra's follow-up to round 1i): each of sqlOn's statements is bounded, on the server
// (statement_timeout) and in the client (query_timeout, 5 s later). At 291bc84f each sleep runs its
// 60 s, and the owner isn't done within 100 s.
test("E11 engine round 1j: a statement of primary.sql that runs past its bound is cancelled by the server, and one the server doesn't answer is given up by the client 5 s later", { timeout: 180_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const owner = await procs.node('scratch-owner', OWNER, ['sql-hangs'], { env: { RIPRESA_E2E_PG_BIN: BIN, RIPRESA_E2E_SCRATCH_SQL_MS: '1500' }, ready: /^stopped$/, readyTimeoutMs: 100_000 });
  const out = owner.output('out');
  const ready = /^ready (.*)$/m.exec(out);
  const dir = ready === null ? undefined : (JSON.parse(ready[1] as string) as { dir: string }).dir;
  try {
    const server = /^server (\d+) (.*)$/m.exec(out);
    const client = /^client (\d+) (.*)$/m.exec(out);
    expect(server?.[2]).toMatch(/statement timeout/);
    expect(Number(server?.[1])).toBeLessThan(30_000);
    expect(client?.[2]).toMatch(/^the scratch server on port \d+ didn't answer within 6500 ms: set statement_timeout = 0; select pg_sleep\(60\)$/);
    expect(Number(client?.[1])).toBeLessThan(30_000);
    expect(dir !== undefined && existsSync(dir)).toBe(false);
  } finally {
    await owner.kill().catch(() => {});
    if (dir !== undefined) rmSync(dir, { recursive: true, force: true });
  }
});

test("E11 engine round 1i: when the callback of withScratch hangs on a query to the scratch server and the test's own timeout fires, its guardian, servers and directory are gone within the guardian's bound once the owner exits", { timeout: 240_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const owner = await procs.node('scratch-owner', OWNER, ['query-hangs'], { env: { RIPRESA_E2E_PG_BIN: BIN }, ready: /^ready /, readyTimeoutMs: 200_000 });
  const h = held(owner);
  try {
    await owner.waitForLine(/^timed out$/, { timeoutMs: 30_000 });
    expect(await owner.waitForExit({ timeoutMs: 30_000 })).toEqual({ code: 0, signal: null });
    // The abandoned callback never settled: nothing in the owner tore down.
    expect(owner.output('out')).not.toMatch(/^(rejected|resolved)\b/m);
    // The guardian's bound: 30 s for each server's immediate shutdown, then SIGKILL and 10 s more.
    await waitUntil(() => (JSON.stringify(left(h)) === JSON.stringify(NOTHING_LEFT) ? true : undefined), `the guardian, servers and directory of ${h.dir} gone`, { timeoutMs: 90_000, intervalMs: 100 });
  } finally {
    await dropHeld(owner, h);
  }
});


const gone = (pair: Pair): boolean => !existsSync(pair.dir) && pair.pids.every((pid) => !alive(pid));

interface Swept {
  readonly removed: string[];
  readonly unknown: string[];
}

/** A sweep narrowed to `dirs`, in a process of its own with `env` over the worker's environment. */
async function sweep(procs: Processes, dirs: readonly string[], env: Record<string, string> = {}): Promise<Swept> {
  const run = await procs.node('sweep', OWNER, ['sweep', ...dirs], { env: { RIPRESA_E2E_PG_BIN: BIN, ...env } });
  expect(await run.waitForExit({ timeoutMs: 120_000 })).toEqual({ code: 0, signal: null });
  const line = /^swept (.*)$/m.exec(run.output('out'));
  expect(line, run.output('out')).not.toBeNull();
  return JSON.parse((line as RegExpExecArray)[1] as string) as Swept;
}

/**
 * A made-up scratch directory whose guardian is gone: a socket nothing listens on (its process
 * exited without closing it), and round 1f's owner record of a gone owner (this process's pid with
 * another start time).
 */
function orphan(): string {
  const dir = mkdtempSync(SCRATCH);
  writeFileSync(join(dir, 'owner.json'), JSON.stringify({ pid: process.pid, start: 'Thu Jan 1 00:00:00 1970', bin: BIN }));
  const socket = join(dir, 'guardian.sock');
  execFileSync(process.execPath, ['-e', `require('node:net').createServer().listen(${JSON.stringify(socket)}, () => process.exit(0))`]);
  return dir;
}

test("E11 engine round 1g (round 1f's B1): the sweep, under another TZ and with an empty PATH, leaves a live guardian's scratch pair alone", { timeout: 180_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const pair = await holdPair(procs, { TZ: 'UTC' });
  try {
    expect(await sweep(procs, [pair.dir], { TZ: 'Pacific/Honolulu' })).toEqual({ removed: [], unknown: [] });
    expect(await sweep(procs, [pair.dir], { PATH: '/nonexistent' })).toEqual({ removed: [], unknown: [] });
    expect(existsSync(join(pair.dir, 'data', 'PG_VERSION'))).toBe(true);
    expect(pair.pids.map(alive)).toEqual([true, true]);
  } finally {
    await dropPair(pair);
  }
});

test("E11 engine round 1g (round 1f's B2): the sweep removes a gone guardian's directory whose data directory is a symlink to another live server's, and that server keeps running", { timeout: 180_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const fake = orphan();
  try {
    // The other server: this test's own scratch primary, with a live guardian of its own.
    await withScratch(BIN, {}, async (s) => {
      const data = join(s.primary.dir, 'data');
      const pid = postmaster(data);
      symlinkSync(data, join(fake, 'data'));
      expect(await sweep(procs, [fake])).toEqual({ removed: [fake], unknown: [] });
      expect(existsSync(fake)).toBe(false);
      expect(alive(pid)).toBe(true);
      expect(postmaster(data)).toBe(pid);
      expect(await s.db.query('select 1 as one')).toEqual([{ one: 1 }]);
    });
  } finally {
    rmSync(fake, { recursive: true, force: true });
  }
});

test("E11 engine round 1g (round 1f's B3): the sweep sends nothing to the process a gone guardian's stale postmaster.pid names", { timeout: 180_000 }, async ({ procs }) => {
  const harmless = await procs.node('harmless', OWNER, ['harmless'], { ready: /^ready / });
  const fake = orphan();
  try {
    const data = join(fake, 'data');
    mkdirSync(data, { mode: 0o700 });
    writeFileSync(join(data, 'PG_VERSION'), '17\n');
    writeFileSync(join(data, 'postmaster.pid'), `${harmless.pid}\n${data}\n1700000000\n5432\n/tmp\n127.0.0.1\n0 0\nready   \n`);
    expect(await sweep(procs, [fake])).toEqual({ removed: [fake], unknown: [] });
    // A signal the sweep had sent would be handled by now: the sweep has exited, and five ticks pass.
    const ticks = (): number => (harmless.output('out').match(/^tick$/gm) ?? []).length;
    const after = ticks() + 5;
    await waitUntil(() => (ticks() >= after ? true : undefined), 'five more ticks', { timeoutMs: 10_000, intervalMs: 50 });
    expect(harmless.output('out').split('\n').filter((l) => l.startsWith('received '))).toEqual([]);
    expect(alive(harmless.pid)).toBe(true);
  } finally {
    rmSync(fake, { recursive: true, force: true });
  }
});

for (const signal of ['SIGTERM', 'SIGKILL'] as const) {
  test(`E11 engine round 1g: when the process that owns a scratch primary and standby is killed by ${signal}, its guardian stops both servers and removes their directory within 5 s`, { timeout: 180_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
    const pair = await holdPair(procs);
    try {
      expect(pair.pids.map(alive)).toEqual([true, true]);
      pair.owner.signal(signal);
      expect((await pair.owner.waitForExit({ timeoutMs: 10_000 })).signal).toBe(signal);
      await waitUntil(() => (gone(pair) ? true : undefined), `both scratch servers in ${pair.dir} stopped and the directory removed`, { timeoutMs: 5_000, intervalMs: 50 });
    } finally {
      await dropPair(pair);
    }
  });
}

/** A pair whose owner and guardian are both killed: its servers still run, its directory is there. */
async function orphanPair(procs: Processes): Promise<Pair> {
  const pair = await holdPair(procs);
  const guardian = Number(readFileSync(join(pair.dir, 'guardian.pid'), 'utf8'));
  process.kill(guardian, 'SIGKILL');
  await waitUntil(() => (alive(guardian) ? undefined : true), `the guardian (pid ${guardian}) to be gone`, { timeoutMs: 10_000 });
  await pair.owner.kill();
  expect(pair.pids.map(alive)).toEqual([true, true]);
  expect(existsSync(pair.dir)).toBe(true);
  return pair;
}

test('E11 engine round 1g: a scratch pair whose owner and guardian were both killed is removed by the next sweep', { timeout: 180_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const pair = await orphanPair(procs);
  try {
    expect(await sweep(procs, [pair.dir])).toEqual({ removed: [pair.dir], unknown: [] });
    expect(existsSync(pair.dir)).toBe(false);
    // Its servers stop by themselves within about a minute: the heavy variant below waits for it.
  } finally {
    await dropPair(pair);
  }
});

test('E11 engine round 1g: the orphaned servers of a directory the sweep removed exit by themselves within 90 s (the postmaster rechecks its postmaster.pid once a minute)', { timeout: 300_000, skip: skipWithoutPg(BIN) || (HEAVY ? false : 'heavy: set RIPRESA_E2E_HEAVY=1 to run it') }, async ({ procs }) => {
  const pair = await orphanPair(procs);
  try {
    expect(await sweep(procs, [pair.dir])).toEqual({ removed: [pair.dir], unknown: [] });
    await waitUntil(() => (gone(pair) ? true : undefined), `the orphaned postmasters ${pair.pids.join(', ')} to exit`, { timeoutMs: 90_000, intervalMs: 500 });
  } finally {
    await dropPair(pair);
  }
});

test('E11 engine round 1g: the sweep leaves, and reports, a scratch directory without a guardian socket (one being made)', { timeout: 60_000 }, async ({ procs }) => {
  const bare = mkdtempSync(SCRATCH);
  try {
    writeFileSync(join(bare, 'owner.json'), JSON.stringify({ pid: process.pid, start: 'Thu Jan 1 00:00:00 1970', bin: BIN }));
    expect(await sweep(procs, [bare])).toEqual({ removed: [], unknown: [bare] });
    expect(existsSync(bare)).toBe(true);
  } finally {
    rmSync(bare, { recursive: true, force: true });
  }
});

test("E11 engine round 1g: two sweeps racing over the same gone guardian's directory both succeed, and it's gone", { timeout: 60_000 }, async ({ procs }) => {
  const fake = orphan();
  try {
    for (let i = 0; i < 20; i++) {
      mkdirSync(join(fake, `d${i}`));
      for (let j = 0; j < 20; j++) writeFileSync(join(fake, `d${i}`, `f${j}`), 'x');
    }
    const both = await Promise.all([sweep(procs, [fake]), sweep(procs, [fake])]);
    expect(both.flatMap((s) => s.removed).length).toBeGreaterThanOrEqual(1);
    expect(existsSync(fake)).toBe(false);
  } finally {
    rmSync(fake, { recursive: true, force: true });
  }
});

for (const outcome of ['passes', 'fails'] as const) {
  test(`E11 engine round 1g: when the callback of withScratch ${outcome}, both servers are stopped and the directory removed by the time it returns`, { timeout: 180_000, skip: skipWithoutPg(BIN) }, async () => {
    let dir = '';
    let pids: number[] = [];
    const result = withScratch(BIN, { standby: true }, async (s) => {
      dir = s.primary.dir;
      pids = ['data', 'standby'].map((d) => postmaster(join(s.primary.dir, d)));
      if (outcome === 'fails') throw new Error('the callback failed');
      return 'done';
    });
    try {
      const settled = await result.then(
        (value) => value,
        (error: unknown) => `rejected: ${(error as Error).message}`,
      );
      expect(settled).toBe(outcome === 'fails' ? 'rejected: the callback failed' : 'done');
      expect(dir).not.toBe('');
      expect(existsSync(dir)).toBe(false);
      expect(pids.map(alive)).toEqual([false, false]);
    } finally {
      if (dir !== '') rmSync(dir, { recursive: true, force: true });
    }
  });
}

// Round 1j (round 1i's B6): a directory the callback made without write permission doesn't stop
// the removal (its permissions are restored, a symlink in it is unlinked, not followed), and a
// directory that still can't be removed fails withScratch, named.
for (const outcome of ['passes', 'fails'] as const) {
  test(`E11 engine round 1j (round 1i's B6): when the callback of withScratch ${outcome} after making a nested directory in its scratch directory 0500, the directory is removed by the time it returns, and a symlink's target outside is left as it is`, { timeout: 180_000, skip: skipWithoutPg(BIN) }, async () => {
    let dir = '';
    const outside = mkdtempSync('/tmp/ripresa-outside-');
    writeFileSync(join(outside, 'kept'), 'kept\n');
    chmodSync(outside, 0o500);
    try {
      const settled = await withScratch(BIN, {}, async (s) => {
        dir = s.primary.dir;
        lock(dir, outside);
        if (outcome === 'fails') throw new Error('the callback failed');
        return 'done';
      }).then(
        (value) => value,
        (error: unknown) => `rejected: ${(error as Error).message}`,
      );
      // At 291bc84f it settles as the callback did, with the directory left.
      expect({ settled, directory: existsSync(dir) }).toEqual({ settled: outcome === 'fails' ? 'rejected: the callback failed' : 'done', directory: false });
      expect({ mode: statSync(outside).mode & 0o777, kept: readFileSync(join(outside, 'kept'), 'utf8') }).toEqual({ mode: 0o500, kept: 'kept\n' });
    } finally {
      if (dir !== '') unlock(dir);
      chmodSync(outside, 0o700);
      rmSync(outside, { recursive: true, force: true });
    }
  });
}

test("E11 engine round 1j (round 1i's B6): when the owner of a scratch pair whose callback made a nested directory 0500 is killed, its guardian removes the directory all the same", { timeout: 180_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const pair = await holdPair(procs, { SCRATCH_LOCKED: '1' });
  try {
    expect(existsSync(join(pair.dir, 'locked', 'inner', 'file'))).toBe(true);
    pair.owner.signal('SIGKILL');
    expect((await pair.owner.waitForExit({ timeoutMs: 10_000 })).signal).toBe('SIGKILL');
    // At 291bc84f the guardian's removal fails with EACCES and the directory stays.
    await waitUntil(() => (gone(pair) ? true : undefined), `both scratch servers in ${pair.dir} stopped and the directory removed`, { timeoutMs: 10_000, intervalMs: 50 });
  } finally {
    await pair.owner.kill().catch(() => {});
    if (existsSync(pair.dir)) unlock(pair.dir);
  }
});

test("E11 engine round 1j (round 1i's B6): when the scratch directory can't be removed (rmSync fails with EPERM, in the owner and in its guardian), withScratch rejects naming it, its server stopped", { timeout: 240_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const owner = await procs.node('scratch-owner', OWNER, ['rm-fails'], { env: { RIPRESA_E2E_PG_BIN: BIN }, ready: /^(rejected|resolved)\b/, readyTimeoutMs: 200_000 });
  const ready = /^ready (.*)$/m.exec(owner.output('out'));
  const h = ready === null ? undefined : (JSON.parse(ready[1] as string) as { dir: string; postmaster: number });
  try {
    expect(h).toBeDefined();
    const { dir, postmaster: pid } = h as { dir: string; postmaster: number };
    // At 291bc84f: `resolved passed`, the directory left all the same.
    expect(owner.output('out')).toMatch(new RegExp(`^rejected the scratch directory ${dir} is still there after its teardown \\(its guardian exited 1\\): remove it by hand$`, 'm'));
    expect({ directory: existsSync(dir), postmaster: alive(pid) }).toEqual({ directory: true, postmaster: false });
    expect(await owner.waitForExit({ timeoutMs: 30_000 })).toEqual({ code: 0, signal: null });
  } finally {
    await owner.kill().catch(() => {});
    if (h !== undefined) rmSync(h.dir, { recursive: true, force: true });
  }
});
