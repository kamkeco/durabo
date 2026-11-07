// The lifetime of a scratch directory (scratch-postgres.ts, E11 engine round 1f's B1): pg_ctl
// daemonizes the servers, so a test worker killed by SIGTERM or SIGKILL, whose `finally` never
// runs, would leave them running and their directory in place.
//
// Each directory /tmp/ripresa-scratch-* records its owner in owner.json: the pid of the process that
// made it, that process's start time as `ps -o lstart=` prints it (a pid reused by another process
// has another start time, so it's never taken for the owner), and the binaries' directory.
//
//   node scratch-guardian.ts <dir>
//
// is the guardian the helper starts, detached, for each directory before its first server: it
// polls the owner every second, and once the owner is gone it stops every server whose data
// directory is in <dir> (`pg_ctl stop -m immediate -D`, standbys first: never another server),
// removes <dir> and exits. It exits as well once <dir> is gone or has no owner record. A normal
// teardown stops it first (SIGTERM). sweepScratch does the same at the start of every e2e run
// (support/preflight.ts), for a directory whose guardian was killed too.

import { execFileSync } from 'node:child_process';
import { existsSync, lstatSync, readdirSync, readFileSync, rmSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';

export const SCRATCH_ROOT = '/tmp';
export const SCRATCH_PREFIX = 'ripresa-scratch-';
export const OWNER_FILE = 'owner.json';
/** The guardian's pid, for tests. */
export const GUARDIAN_FILE = 'guardian.pid';

export interface ScratchOwner {
  readonly pid: number;
  readonly start: string;
  readonly bin: string;
}

/** When process `pid` started, as `ps -o lstart=` prints it; undefined when it's gone (or a zombie). */
export function startOf(pid: number): string | undefined {
  let out: string;
  try {
    out = execFileSync('ps', ['-o', 'stat=,lstart=', '-p', String(pid)], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }).trim();
  } catch {
    return undefined; // ps exits 1 when no process has the pid.
  }
  const m = /^(\S+)\s+(\S.*)$/.exec(out);
  if (m === null || (m[1] as string).startsWith('Z')) return undefined;
  return (m[2] as string).replace(/\s+/g, ' ');
}

/** The owner record in `dir`, or undefined when there is none, or it isn't one. */
export function readOwner(dir: string): ScratchOwner | undefined {
  try {
    const o = JSON.parse(readFileSync(join(dir, OWNER_FILE), 'utf8')) as Partial<ScratchOwner>;
    if (Number.isInteger(o.pid) && (o.pid as number) > 1 && typeof o.start === 'string' && o.start !== '' && typeof o.bin === 'string' && o.bin !== '') return o as ScratchOwner;
  } catch {
    // No record.
  }
  return undefined;
}

export const ownerAlive = (owner: ScratchOwner): boolean => startOf(owner.pid) === owner.start;

/** pg_ctl stop -m immediate for the server of data directory `data`, if one runs. */
export function stopServer(bin: string, data: string): void {
  try {
    execFileSync(join(bin, 'pg_ctl'), ['-D', data, '-m', 'immediate', '-w', '-t', '60', 'stop'], { stdio: 'pipe' });
  } catch {
    // None runs.
  }
}

/** The data directories in `dir`: standbys first, the primary's (`data`) last. */
function dataDirs(dir: string): string[] {
  let names: string[];
  try {
    names = readdirSync(dir);
  } catch {
    return [];
  }
  const found = names.filter((n) => existsSync(join(dir, n, 'PG_VERSION')));
  return [...found.filter((n) => n !== 'data'), ...found.filter((n) => n === 'data')].map((n) => join(dir, n));
}

/** Stops every server in `dir` and removes it. */
export function removeScratch(dir: string, bin: string): void {
  for (const data of dataDirs(dir)) stopServer(bin, data);
  rmSync(dir, { recursive: true, force: true });
}

/**
 * Removes every scratch directory under `root` whose recorded owner is gone, its servers stopped
 * first, and returns them. It never touches a directory whose owner is alive, nor anything that
 * isn't a directory of this user's named ripresa-scratch-* with an owner record. `only` narrows it.
 */
export function sweepScratch(options: { root?: string; only?: (dir: string) => boolean } = {}): string[] {
  const root = options.root ?? SCRATCH_ROOT;
  let names: string[];
  try {
    names = readdirSync(root);
  } catch {
    return [];
  }
  const swept: string[] = [];
  for (const name of names) {
    if (!name.startsWith(SCRATCH_PREFIX)) continue;
    const dir = join(root, name);
    if (options.only !== undefined && !options.only(dir)) continue;
    try {
      const st = lstatSync(dir);
      if (!st.isDirectory() || st.uid !== process.getuid?.()) continue;
    } catch {
      continue;
    }
    const owner = readOwner(dir);
    if (owner === undefined || ownerAlive(owner)) continue;
    removeScratch(dir, owner.bin);
    swept.push(dir);
  }
  return swept;
}

/** The guardian's loop. */
async function guard(dir: string): Promise<void> {
  const owner = readOwner(dir);
  if (owner === undefined) return;
  while (existsSync(dir)) {
    if (!ownerAlive(owner)) {
      // A server pg_ctl was still starting when the owner died may write its postmaster.pid only
      // now: a second pass stops it. (One whose directory is gone stops itself within a minute,
      // when the postmaster finds its lock file missing.)
      for (const data of dataDirs(dir)) stopServer(owner.bin, data);
      await delay(500);
      removeScratch(dir, owner.bin);
      return;
    }
    await delay(1000);
  }
}

if (process.argv[1] !== undefined && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const dir = process.argv[2];
  if (dir === undefined) {
    console.error('usage: node scratch-guardian.ts <scratch directory>');
    process.exit(2);
  }
  await guard(dir);
}
