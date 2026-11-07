// scripts/dev-standby.sh leaves no replication slot behind (E11 engine round 1b review, B1): a start
// that fails or is interrupted after it reserved its slot stops the standby it started, drops the
// slot and removes the copy by itself, with no `stop`; a slot it didn't create it never drops. Each
// run names its slot for itself (round 1c review, B1), so one interrupted after the primary created
// the slot but before psql returned still drops it. Each case runs the script against a scratch
// primary of the test's own (scratch-postgres.ts), never the shared servers. The interrupted cases
// hold the script inside a step with a wrapper in a bin directory of their own: pg_basebackup at
// 32 kB/s, pg_ctl staying in `start` after the standby is up, or psql pausing once the slot exists.

import { type ChildProcess, execFileSync, spawn } from 'node:child_process';
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, symlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

import pg from 'pg';

import { REPO_ROOT } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { freePort, pgBin, type ScratchPrimary, startScratchPrimary } from '../../support/scratch-postgres.ts';

const SCRIPT = join(REPO_ROOT, 'scripts', 'dev-standby.sh');
const bin = pgBin();

interface Run {
  readonly child: ChildProcess;
  readonly done: Promise<{ code: number | null; signal: NodeJS.Signals | null; out: string }>;
}

/** The script with `command`, its own process group, pointed at the scratch primary; no other PG* variable. */
function script(primary: ScratchPrimary, command: string, opts: { bin: string; port: number; dir: string }): Run {
  const env = Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith('PG') && !k.startsWith('RIPRESA_DEV_')));
  const child = spawn('bash', [SCRIPT, command], {
    env: { ...env, PGPASSWORD: 'ripresa', RIPRESA_PG_BIN: opts.bin, RIPRESA_DEV_PG_PORT: String(primary.port), RIPRESA_DEV_STANDBY_PORT: String(opts.port), RIPRESA_DEV_STANDBY_DIR: opts.dir },
    detached: true,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let out = '';
  child.stdout?.on('data', (d: Buffer) => (out += d.toString()));
  child.stderr?.on('data', (d: Buffer) => (out += d.toString()));
  const done = new Promise<{ code: number | null; signal: NodeJS.Signals | null; out: string }>((resolve) => {
    child.on('close', (code, signal) => resolve({ code, signal, out }));
  });
  return { child, done };
}

/** A bin directory of links to the real binaries, with `name` replaced by a shell script. */
function wrapped(root: string, name: string, body: string): string {
  const dir = mkdtempSync(join(root, 'bin-'));
  for (const b of ['psql', 'pg_basebackup', 'pg_ctl']) {
    if (b !== name) symlinkSync(join(bin as string, b), join(dir, b));
  }
  writeFileSync(join(dir, name), `#!/bin/sh\n${body}\n`);
  chmodSync(join(dir, name), 0o755);
  return dir;
}

const slots = async (primary: ScratchPrimary): Promise<string[]> =>
  (await primary.sql<{ s: string }>('select slot_name || (case when active then \' active\' else \'\' end) as s from pg_replication_slots')).map((r) => r.s);

const slotActive = async (primary: ScratchPrimary): Promise<true | undefined> =>
  (await primary.sql<{ n: number }>('select count(*)::int as n from pg_replication_slots where active'))[0]?.n === 1 ? true : undefined;

async function refused(port: number): Promise<boolean> {
  const client = new pg.Client({ host: '127.0.0.1', port, user: 'ripresa', password: 'ripresa', database: 'postgres', connectionTimeoutMillis: 5_000 });
  try {
    await client.connect();
    await client.end();
    return false;
  } catch {
    return true;
  }
}

const OPTS = { timeout: 180_000 };
const NO_PG = 'no initdb, pg_ctl, pg_basebackup and psql found: set RIPRESA_PG_BIN or RIPRESA_E2E_PG_BIN';

/**
 * Runs `body` against a scratch primary of its own and a standby directory in it, then stops a
 * standby a failing case left and removes the primary, its slots with it.
 */
async function withPrimary(body: (primary: ScratchPrimary, standbyDir: string) => Promise<void>): Promise<void> {
  const primary = await startScratchPrimary(bin as string);
  const standbyDir = join(primary.dir, 'standby');
  try {
    await body(primary, standbyDir);
  } finally {
    if (existsSync(join(standbyDir, 'postmaster.pid'))) {
      try {
        execFileSync(join(bin as string, 'pg_ctl'), ['-D', standbyDir, '-m', 'immediate', '-w', 'stop'], { stdio: 'pipe' });
      } catch {
        // Already gone.
      }
    }
    primary.stop();
  }
}

test.describe('scripts/dev-standby.sh leaves no slot behind (E11 engine round 1b review, B1)', () => {
  test("a start whose standby can't bind its port (the primary's own) fails and leaves no slot and no copy", OPTS, async () => {
    test.skip(bin === undefined, NO_PG);
    await withPrimary(async (primary, standbyDir) => {
      const result = await script(primary, 'start', { bin: bin as string, port: primary.port, dir: standbyDir }).done;
      expect(result.code, result.out).not.toBe(0);
      expect(await slots(primary), result.out).toEqual([]);
      expect(existsSync(standbyDir), result.out).toBe(false);
    });
  });

  test("SIGINT to the script's process group during the backup: no slot and no copy", OPTS, async () => {
    test.skip(bin === undefined, NO_PG);
    await withPrimary(async (primary, standbyDir) => {
      const slow = wrapped(primary.dir, 'pg_basebackup', `exec "${join(bin as string, 'pg_basebackup')}" "$@" --max-rate=32k`);
      const run = script(primary, 'start', { bin: slow, port: await freePort(), dir: standbyDir });
      // The backup's WAL stream holds the slot: the script is inside pg_basebackup.
      await waitUntil(() => slotActive(primary), "the backup's WAL stream on the slot", { timeoutMs: 60_000 });
      expect(existsSync(standbyDir)).toBe(true);
      process.kill(-(run.child.pid as number), 'SIGINT');
      const result = await run.done;
      expect(result.code, result.out).toBe(130);
      expect(await slots(primary), result.out).toEqual([]);
      expect(existsSync(standbyDir), result.out).toBe(false);
    });
  });

  test('SIGTERM to the script during the start, the standby already streaming: it is stopped, no slot and no copy', OPTS, async () => {
    test.skip(bin === undefined, NO_PG);
    await withPrimary(async (primary, standbyDir) => {
      const marker = join(primary.dir, 'started');
      const real = join(bin as string, 'pg_ctl');
      // Stays in `start` once the standby is up, as pg_ctl -w does until it answers.
      const holding = wrapped(primary.dir, 'pg_ctl', `"${real}" "$@" || exit $?\ncase " $* " in *" start"*) touch "${marker}"; exec sleep 120 ;; esac`);
      const port = await freePort();
      const run = script(primary, 'start', { bin: holding, port, dir: standbyDir });
      await waitUntil(() => (existsSync(marker) ? true : undefined), 'pg_ctl start returned in the wrapper', { timeoutMs: 90_000 });
      await waitUntil(() => slotActive(primary), "the standby's walreceiver on the slot", { timeoutMs: 60_000 });
      process.kill(run.child.pid as number, 'SIGTERM');
      const result = await run.done;
      expect(result.code, result.out).toBe(143);
      expect(await slots(primary), result.out).toEqual([]);
      expect(existsSync(standbyDir), result.out).toBe(false);
      expect(await refused(port), 'the standby was stopped').toBe(true);
    });
  });

  test('SIGTERM to the script once the primary created the slot, before psql returned: no slot and no copy (round 1c review, B1)', OPTS, async () => {
    test.skip(bin === undefined, NO_PG);
    await withPrimary(async (primary, standbyDir) => {
      const marker = join(primary.dir, 'reserved');
      const real = join(bin as string, 'psql');
      // Widens the window between the slot's creation on the primary and the script's next step.
      const pausing = wrapped(primary.dir, 'psql', `"${real}" "$@"; rc=$?\ncase "$*" in *pg_create_physical_replication_slot*) touch "${marker}"; sleep 3 ;; esac\nexit $rc`);
      const run = script(primary, 'start', { bin: pausing, port: await freePort(), dir: standbyDir });
      await waitUntil(() => (existsSync(marker) ? true : undefined), 'the slot created, psql not yet returned', { timeoutMs: 60_000 });
      expect((await slots(primary)).length).toBe(1);
      process.kill(run.child.pid as number, 'SIGTERM');
      const result = await run.done;
      expect(result.code, result.out).toBe(143);
      expect(await slots(primary), result.out).toEqual([]);
      expect(existsSync(standbyDir), result.out).toBe(false);
    });
  });

  test("another run's inactive slot: start reports it with the statement that drops it, and start and stop leave it", OPTS, async () => {
    test.skip(bin === undefined, NO_PG);
    await withPrimary(async (primary, standbyDir) => {
      const other = 'ripresa_dev_standby_other_run';
      await primary.sql(`select pg_create_physical_replication_slot('${other}', true)`);
      const port = await freePort();
      const started = await script(primary, 'start', { bin: bin as string, port, dir: standbyDir }).done;
      expect(started.code, started.out).toBe(0);
      expect(started.out).toContain(`postgres://ripresa:ripresa@127.0.0.1:${port}/postgres`);
      expect(started.out).toContain(`inactive slot ${other} of another run`);
      expect(started.out).toContain(`select pg_drop_replication_slot('${other}')`);
      const own = readFileSync(join(standbyDir, 'dev-standby.slot'), 'utf8').trim();
      expect(own).not.toBe(other);
      expect((await slots(primary)).map((s) => s.split(' ')[0]).sort()).toEqual([own, other].sort());
      const stopped = await script(primary, 'stop', { bin: bin as string, port, dir: standbyDir }).done;
      expect(stopped.code, stopped.out).toBe(0);
      expect(stopped.out).toContain(`inactive slot ${other} of another run`);
      expect(await slots(primary), stopped.out).toEqual([other]);
    });
  });

  test("a start while another holds the copy's lock refuses: no slot, and the copy and lock stay", OPTS, async () => {
    test.skip(bin === undefined, NO_PG);
    await withPrimary(async (primary, standbyDir) => {
      // A live start's lock (this process stands in for it) and its copy in the making.
      mkdirSync(`${standbyDir}.lock`);
      writeFileSync(join(`${standbyDir}.lock`, 'pid'), String(process.pid));
      mkdirSync(standbyDir);
      const result = await script(primary, 'start', { bin: bin as string, port: await freePort(), dir: standbyDir }).done;
      expect(result.code, result.out).toBe(1);
      expect(result.out).toContain('another start');
      expect(await slots(primary)).toEqual([]);
      expect(existsSync(standbyDir)).toBe(true);
      expect(existsSync(`${standbyDir}.lock`)).toBe(true);
    });
  });

  test('a normal start then stop: a standby in recovery, then no slot and no copy', OPTS, async () => {
    test.skip(bin === undefined, NO_PG);
    await withPrimary(async (primary, standbyDir) => {
      const port = await freePort();
      const started = await script(primary, 'start', { bin: bin as string, port, dir: standbyDir }).done;
      expect(started.code, started.out).toBe(0);
      expect(started.out.trim()).toBe(`postgres://ripresa:ripresa@127.0.0.1:${port}/postgres`);
      const client = new pg.Client({ connectionString: started.out.trim() });
      await client.connect();
      try {
        expect((await client.query<{ r: boolean }>('select pg_is_in_recovery() as r')).rows[0]?.r).toBe(true);
      } finally {
        await client.end();
      }
      await waitUntil(() => slotActive(primary), "the standby's walreceiver on the slot", { timeoutMs: 60_000 });
      const own = readFileSync(join(standbyDir, 'dev-standby.slot'), 'utf8').trim();
      expect(own).toMatch(/^ripresa_dev_standby_[0-9]+_[0-9a-f]{8}$/);
      expect(readFileSync(join(standbyDir, 'postgresql.auto.conf'), 'utf8')).toContain(`primary_slot_name = '${own}'`);
      expect(await slots(primary)).toEqual([`${own} active`]);
      const stopped = await script(primary, 'stop', { bin: bin as string, port, dir: standbyDir }).done;
      expect(stopped.code, stopped.out).toBe(0);
      expect(await slots(primary), stopped.out).toEqual([]);
      expect(existsSync(standbyDir)).toBe(false);
      expect(await refused(port)).toBe(true);
    });
  });
});
