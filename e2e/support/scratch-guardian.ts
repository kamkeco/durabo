// The lifetime of a scratch directory /tmp/ripresa-scratch-* (scratch-postgres.ts), E11 engine
// round 1g. Nothing here asks whether a pid, or a directory, still belongs to its owner (round 1f's
// owner record and `ps` start times could be wrong, and `pg_ctl stop` signals whatever pid a stale
// postmaster.pid names): liveness is a socket, and only a parent signals, only its own children.
//
//   node scratch-guardian.ts <dir> <bin>
//
// is the guardian the owner (the process that made <dir>) starts, detached, before anything else
// goes into <dir>:
// - It listens on the Unix socket <dir>/guardian.sock for its whole life (it refuses to start when
//   that path isn't under MAX_SOCKET_PATH bytes) and prints `ready` once it does.
// - It starts the long-running servers itself, `<bin>/postgres -D <dir>/<name>` as its own children,
//   when the owner asks over the socket ({"op":"start","name":...}, one JSON line each way), and
//   answers once the server's postmaster.pid says it's ready (or standby), as `pg_ctl -w` waits.
//   initdb and pg_basebackup stay the owner's: they're short-lived.
// - Its stdin is a pipe from the owner. EOF on it (the owner ended it, or died, however it died),
//   or a SIGTERM, SIGINT or SIGHUP, starts the teardown: each server it started, the last one first,
//   SIGQUIT (an immediate shutdown) through its child-process handle, then waiting for its exit (a
//   child's pid can't be reused before its parent reaps it, so the signal can't reach another
//   process); then <dir> removed; then it exits, 0 once <dir> is gone, else 1 after printing
//   `left <dir>` (round 1j, round 1i's B6).
//
// sweepScratch, at the start of every e2e run (support/preflight.ts), removes a directory whose
// guardian is gone, killed with SIGKILL say, and never signals anything: see sweepScratch.

import { type ChildProcess, spawn } from 'node:child_process';
import { chmodSync, closeSync, lstatSync, openSync, readdirSync, readFileSync, rmSync, writeSync } from 'node:fs';
import { connect, createServer, type Socket } from 'node:net';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

export const SCRATCH_ROOT = '/tmp';
export const SCRATCH_PREFIX = 'ripresa-scratch-';
/** The guardian's socket, in its directory. */
export const SOCKET_FILE = 'guardian.sock';
/** The guardian's pid, written by the owner for tests: nothing reads it to signal. */
export const GUARDIAN_FILE = 'guardian.pid';
/** A socket path must be shorter than this, in bytes (sun_path is 104 bytes on macOS, 108 on Linux). */
export const MAX_SOCKET_PATH = 100;

/** The guardian's socket path in `dir`; throws when it isn't under MAX_SOCKET_PATH bytes. */
export function socketPath(dir: string): string {
  const path = join(dir, SOCKET_FILE);
  const bytes = Buffer.byteLength(path);
  if (bytes >= MAX_SOCKET_PATH) throw new Error(`the scratch guardian's socket path ${path} is ${bytes} bytes, and must be under ${MAX_SOCKET_PATH}`);
  return path;
}

const codeOf = (error: unknown): string => (error as NodeJS.ErrnoException).code ?? String(error);

/** Whether `path` exists, without following a symlink: false only on ENOENT. */
function present(path: string): boolean {
  try {
    lstatSync(path);
    return true;
  } catch (error) {
    return codeOf(error) !== 'ENOENT';
  }
}

/**
 * Gives this user back rwx on `path` and on every real directory under it that this user owns (round
 * 1j, round 1i's B6: a directory made 0500 in it, by a test say, fails `rmSync` with EACCES). Walks
 * with lstat and never follows a symlink: a symlink, and whatever it points at, is left as it is
 * (rmSync unlinks it). Each directory is opened up before it's read. Best effort: what it can't
 * change, or that vanishes meanwhile, is skipped.
 */
function openUp(path: string): void {
  let st;
  try {
    st = lstatSync(path);
  } catch {
    return;
  }
  if (!st.isDirectory() || st.isSymbolicLink() || st.uid !== process.getuid?.()) return;
  if ((st.mode & 0o700) !== 0o700) {
    try {
      chmodSync(path, 0o700);
    } catch {
      return;
    }
  }
  let names: string[];
  try {
    names = readdirSync(path);
  } catch {
    return;
  }
  for (const name of names) openUp(join(path, name));
}

/** How many times removeDir tries, 100 ms apart. */
const REMOVE_ATTEMPTS = 5;

/**
 * Removes `dir` and everything in it without following a symlink in it: `rmSync` with `recursive`
 * unlinks a symlink, it doesn't descend into its target (confirmed under Node 24, for a link inside
 * `dir` and for `dir` itself). After a failed attempt (ENOTEMPTY from a server still running there,
 * EBUSY, EACCES or EPERM from a directory without write permission), its permissions restored
 * (openUp), up to REMOVE_ATTEMPTS times; false when `dir` is still there then, which every caller
 * reports (round 1j, round 1i's B6).
 */
export async function removeDir(dir: string): Promise<boolean> {
  for (let attempt = 0; attempt < REMOVE_ATTEMPTS; attempt++) {
    if (attempt > 0) await delay(100);
    try {
      rmSync(dir, { recursive: true, force: true });
      return true;
    } catch {
      if (!present(dir)) return true; // A sweep racing this one removed it.
      openUp(dir);
    }
  }
  return !present(dir);
}

/** One connection attempt: 'accepted', or the error's code ('ETIMEDOUT' after `timeoutMs`). */
function connectOnce(path: string, timeoutMs: number): Promise<string> {
  return new Promise((done) => {
    let socket: Socket;
    try {
      socket = connect(path);
    } catch (error) {
      done(codeOf(error));
      return;
    }
    const finish = (outcome: string): void => {
      clearTimeout(timer);
      socket.destroy();
      done(outcome);
    };
    const timer = setTimeout(() => finish('ETIMEDOUT'), timeoutMs);
    socket.once('connect', () => finish('accepted'));
    socket.once('error', (error) => finish(codeOf(error)));
  });
}

export type Liveness = { readonly state: 'alive' } | { readonly state: 'gone' } | { readonly state: 'unknown'; readonly why: string };

/**
 * Whether the guardian of `dir` is alive: a connection to its socket accepted means alive; only
 * ECONNREFUSED on an existing socket file, three times 200 ms apart, means it's gone. Everything
 * else (no socket yet, EACCES, EMFILE, a timeout, anything unexpected) is unknown.
 */
export async function guardianLiveness(dir: string): Promise<Liveness> {
  const path = join(dir, SOCKET_FILE);
  for (let attempt = 0; attempt < 3; attempt++) {
    if (attempt > 0) await delay(200);
    try {
      if (!lstatSync(path).isSocket()) return { state: 'unknown', why: `${SOCKET_FILE} isn't a socket` };
    } catch (error) {
      const code = codeOf(error);
      return { state: 'unknown', why: code === 'ENOENT' ? "no guardian socket (a directory being made, or not a guardian's)" : `lstat of its socket: ${code}` };
    }
    const outcome = await connectOnce(path, 2_000);
    if (outcome === 'accepted') return { state: 'alive' };
    if (outcome !== 'ECONNREFUSED') return { state: 'unknown', why: `connecting to its guardian's socket: ${outcome}` };
  }
  return { state: 'gone' };
}

/** Whether `dir` is a real directory (not a symlink) of this user's. */
function ownDirectory(dir: string): boolean {
  try {
    const st = lstatSync(dir);
    return st.isDirectory() && !st.isSymbolicLink() && st.uid === process.getuid?.();
  } catch {
    return false;
  }
}

export interface SweepOptions {
  /** Where the scratch directories are: SCRATCH_ROOT by default. */
  readonly root?: string;
  /** Narrows the sweep to the directories it accepts. */
  readonly only?: (dir: string) => boolean;
  /** Told about each directory left because its guardian's state is unknown, or that wouldn't go. */
  readonly unknown?: (dir: string, why: string) => void;
}

/**
 * Removes every scratch directory directly under `root` whose guardian is gone (guardianLiveness),
 * and returns them. It signals nothing: a server still running in a removed directory stops by
 * itself within about a minute, when its postmaster finds its postmaster.pid gone (the postmaster's
 * once-a-minute RecheckDataDirLockFile, PostgreSQL 15 to 18), and a symlink in it is unlinked, its
 * target untouched. It leaves alone, and reports, a directory whose guardian it can't confirm gone.
 * Two sweeps racing tolerate each other.
 */
export async function sweepScratch(options: SweepOptions = {}): Promise<string[]> {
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
    if (!ownDirectory(dir)) continue;
    const liveness = await guardianLiveness(dir);
    if (liveness.state === 'alive') continue;
    if (liveness.state === 'unknown') {
      options.unknown?.(dir, liveness.why);
      continue;
    }
    if (!ownDirectory(dir)) continue; // Gone meanwhile (a racing sweep), or replaced.
    if (await removeDir(dir)) swept.push(dir);
    else options.unknown?.(dir, 'it would not go: left for the next sweep');
  }
  return swept;
}

/** A start request's answer. */
export type Reply = { readonly ok: true; readonly pid: number } | { readonly ok: false; readonly error: string };

interface Running {
  readonly name: string;
  readonly child: ChildProcess;
  /** Resolves once the child has exited (and been reaped), or failed to spawn. */
  readonly exited: Promise<void>;
  done: boolean;
}

/** Whether the postmaster.pid in `data` is `pid`'s and says it's ready or a standby (its 8th line). */
function ready(data: string, pid: number): boolean {
  try {
    const lines = readFileSync(join(data, 'postmaster.pid'), 'utf8').split('\n');
    return lines[0] === String(pid) && ['ready', 'standby'].includes((lines[7] ?? '').trim());
  } catch {
    return false;
  }
}

const tail = (file: string): string => {
  try {
    return readFileSync(file, 'utf8').split('\n').slice(-15).join('\n');
  } catch {
    return '';
  }
};

/** The guardian of `dir`: runs until its teardown exits the process. */
async function guard(dir: string, bin: string): Promise<void> {
  const path = socketPath(dir);
  const running: Running[] = [];
  let ending: Promise<void> | undefined;

  /**
   * SIGQUIT through the child's handle, then waiting for its exit; SIGKILL after 30 s, and 10 s more
   * at most for that (round 1i: every wait on the teardown path is bounded). A server that outlives
   * it stops by itself once the directory is gone (sweepScratch says how).
   */
  const stop = async (r: Running): Promise<void> => {
    if (r.done) return;
    r.child.kill('SIGQUIT');
    const stopped = await Promise.race([r.exited.then(() => true), delay(30_000, false)]);
    if (!stopped && !r.done) r.child.kill('SIGKILL');
    await Promise.race([r.exited, delay(10_000)]);
  };

  const start = async (name: string): Promise<Reply> => {
    if (ending !== undefined) return { ok: false, error: 'the guardian is tearing down' };
    if (!/^[a-z][a-z0-9_]*$/.test(name)) return { ok: false, error: `not a data directory's name: ${name}` };
    const data = join(dir, name);
    try {
      const st = lstatSync(data);
      if (!st.isDirectory() || st.isSymbolicLink()) return { ok: false, error: `${data} isn't a directory` };
    } catch (error) {
      return { ok: false, error: `${data}: ${codeOf(error)}` };
    }
    if (running.some((r) => r.name === name && !r.done)) return { ok: false, error: `a server already runs in ${data}` };
    const logFile = join(dir, `${name}.log`);
    const log = openSync(logFile, 'a');
    let child: ChildProcess;
    try {
      child = spawn(join(bin, 'postgres'), ['-D', data], { stdio: ['ignore', log, log] });
    } finally {
      closeSync(log);
    }
    const r: Running = {
      name,
      child,
      done: false,
      exited: new Promise<void>((settle) => {
        child.once('exit', () => settle());
        child.once('error', () => settle());
      }),
    };
    void r.exited.then(() => {
      r.done = true;
    });
    running.push(r);
    const deadline = Date.now() + 60_000;
    for (;;) {
      if (r.done) return { ok: false, error: `postgres -D ${data} exited (${String(child.exitCode ?? child.signalCode ?? 'failed to start')}) before it was ready:\n${tail(logFile)}` };
      if (child.pid !== undefined && ready(data, child.pid)) return { ok: true, pid: child.pid };
      if (Date.now() > deadline) {
        await stop(r);
        return { ok: false, error: `postgres -D ${data} wasn't ready within 60 s:\n${tail(logFile)}` };
      }
      await delay(100);
    }
  };

  const server = createServer((socket) => {
    socket.setEncoding('utf8');
    socket.on('error', () => {});
    let buffer = '';
    let handled = false;
    socket.on('data', (chunk: string) => {
      buffer += chunk;
      const nl = buffer.indexOf('\n');
      if (handled || nl < 0) return;
      handled = true;
      void (async () => {
        let reply: Reply;
        try {
          const request = JSON.parse(buffer.slice(0, nl)) as { op?: unknown; name?: unknown };
          reply = request.op === 'start' ? await start(String(request.name)) : { ok: false, error: `unknown op ${String(request.op)}` };
        } catch (error) {
          reply = { ok: false, error: (error as Error).message };
        }
        socket.end(`${JSON.stringify(reply)}\n`);
      })();
    });
  });
  await new Promise<void>((listening, failed) => {
    server.once('error', failed);
    server.listen(path, () => listening());
  });
  server.on('error', () => {});

  const teardown = (): Promise<void> =>
    (ending ??= (async () => {
      for (const r of running.slice().reverse()) await stop(r);
      // Still listening while it removes the directory: a sweep meanwhile sees it alive, or no socket.
      const removed = await removeDir(dir);
      server.close();
      if (removed) process.exit(0);
      // Its owner reads the exit status (the pipe of its stdout may be closed by now).
      try {
        writeSync(1, `left ${dir}\n`);
      } catch {
        // Nobody reads it.
      }
      process.exit(1);
    })());
  process.stdin.on('end', () => void teardown());
  process.stdin.on('close', () => void teardown());
  process.stdin.on('error', () => void teardown());
  process.stdin.resume();
  for (const signal of ['SIGTERM', 'SIGINT', 'SIGHUP'] as const) process.on(signal, () => void teardown());
  process.stdout.write('ready\n');
}

if (process.argv[1] !== undefined && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [dir, bin] = process.argv.slice(2);
  if (dir === undefined || bin === undefined) {
    console.error('usage: node scratch-guardian.ts <scratch directory> <postgres binaries directory>');
    process.exit(2);
  }
  try {
    await guard(dir, bin);
  } catch (error) {
    process.stdout.write(`refused ${(error as Error).message}\n`);
    process.exit(2);
  }
}
