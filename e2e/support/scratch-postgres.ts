// A PostgreSQL primary of the test's own, and a streaming hot standby of it (E11 engine round 1e):
// for tests that need a standby, or a cluster where no other run's transaction holds the xmin
// horizon back. Nothing here touches the shared servers: the dev standby of :55440 is retired.
//
// startScratchPrimary: initdb into a mkdtemp directory under /tmp (the socket's path must stay
// short), user ripresa with password ripresa, wal_level = replica, a pg_hba.conf that trusts the
// socket (ordinary and replication connections) and takes 127.0.0.1 by SCRAM, started on a free
// port. withScratch builds on it: a database with the engine installed exactly as
// e2e/fixtures/db.ts installs it into a test database (installEngine), optionally a standby made
// with `pg_basebackup -R` beside it (its slot lives on the scratch primary and dies with it), and
// teardown in a `finally`: both servers stopped and the directory removed first, unconditionally,
// then its pools and clients ended, each for at most END_MS (round 1i, round 1h's B5: a pool's
// end() waits forever for a client the callback checked out and never released).
//
// The servers are the children of the directory's guardian (scratch-guardian.ts, round 1g), which
// this process starts, detached, right after mkdtemp, with a pipe to its stdin: this process asks it
// to start each server, and ends the pipe to tear everything down. A `finally` doesn't run in a
// worker killed by SIGTERM or SIGKILL, but the pipe closes all the same, and the guardian tears
// down. sweepScratch, at the start of every e2e run, removes a directory whose guardian was killed
// too. Nothing here or there signals a process that isn't its own child.
//
// The binaries, as e2e/tests/cli/tls-server.ts finds them: RIPRESA_E2E_PG_BIN, else Homebrew's and
// Debian's places. Without them a test skips (skipWithoutPg), but not with CI set: there it runs
// and fails, saying why, as the TLS tests do. tls-server.ts can adopt this helper in its next slice.

import { type ChildProcess, execFile, spawn } from 'node:child_process';
import { appendFileSync, existsSync, mkdirSync, mkdtempSync, writeFileSync } from 'node:fs';
import { connect, createServer, type Socket } from 'node:net';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

import pg from 'pg';

import { engineSql, installEngine, type QueryOptions, type TestDb } from '../fixtures/db.ts';
import { GUARDIAN_FILE, removeDir, type Reply, SCRATCH_PREFIX, SCRATCH_ROOT, socketPath } from './scratch-guardian.ts';
import { waitUntil } from './wait.ts';

export { sweepScratch } from './scratch-guardian.ts';

/** The guardian script: run with this process's Node, detached, one per scratch directory. */
const GUARDIAN = join(import.meta.dirname, 'scratch-guardian.ts');

interface Guardian {
  readonly child: ChildProcess;
  /** Resolves once it has exited, with how: `0`, another code, a signal's name, or `failed: <why>`. */
  readonly exited: Promise<string>;
}

/** How long the guardian has to print `ready`, and to exit once its stdin ends, before it's killed. */
const GUARDIAN_READY_MS = 60_000;
const GUARDIAN_STOP_MS = 90_000;
/** How long teardown waits for one pool or client on a scratch server to end before abandoning it. */
const END_MS = 5_000;
/** How long freePort's listen and close may take together (round 1j, Astra's follow-up). */
const FREE_PORT_MS = 10_000;
/**
 * How long one of sqlOn's statements (CREATE DATABASE among them) may run on the server, its
 * connection's statement_timeout; the client gives up SQL_ANSWER_MS later, for a server that doesn't
 * answer at all (round 1j, Astra's follow-up). RIPRESA_E2E_SCRATCH_SQL_MS shortens it for
 * scratch.e2e.ts's regression.
 */
const SQL_MS = Number(process.env.RIPRESA_E2E_SCRATCH_SQL_MS) || 60_000;
const SQL_ANSWER_MS = SQL_MS + 5_000;

/**
 * Waits for `work` to settle, for at most `ms`, and never rejects (round 1i). For ending a pool or
 * a client: once its server is stopped its sockets fail fast, and a promise that still waits (a
 * pool's end() with a client checked out) no longer matters.
 */
async function bounded(work: () => Promise<unknown>, ms: number): Promise<void> {
  let timer: NodeJS.Timeout | undefined;
  const settled = Promise.resolve().then(work).then(() => {}, () => {});
  await Promise.race([settled, new Promise<void>((done) => {
    timer = setTimeout(done, ms);
  })]);
  clearTimeout(timer);
}

/**
 * Spawns the guardian of `dir` and returns its handle at once (round 1h, round 1g's B4): from the
 * moment spawn returns, the caller owns it, and every later step that can throw or time out (its
 * readiness, guardian.pid, the port, initdb, the configuration files, the servers' starts) is in
 * the caller's `try`, whose failure path is stopGuardian. Detached, so in a session of its own,
 * which a signal to the owner's process group misses. A spawn that throws starts nothing.
 */
function spawnGuardian(dir: string, bin: string): Guardian {
  socketPath(dir); // A path too long for a socket fails here, before anything starts.
  const child = spawn(process.execPath, [GUARDIAN, dir, bin], { detached: true, stdio: ['pipe', 'pipe', 'ignore'] });
  const exited = new Promise<string>((settle) => {
    child.once('exit', (code, signal) => settle(String(code ?? signal)));
    child.once('error', (error) => settle(`failed: ${error.message}`));
  });
  child.stdin?.on('error', () => {});
  return { child, exited };
}

/**
 * Waits until the guardian of `dir` listens on its socket (its `ready` line), up to
 * GUARDIAN_READY_MS; then unrefs it (its stdin pipe too), so the owner can exit, and writes the
 * test-only guardian.pid. Throws when it exits or fails first, or doesn't get ready in time: the
 * caller then stops it, as for any failure after the spawn.
 */
async function guardianListening(guardian: Guardian, dir: string): Promise<void> {
  const { child } = guardian;
  await new Promise<void>((listening, failed) => {
    let out = '';
    const timer = setTimeout(() => failed(new Error(`the scratch guardian of ${dir} didn't listen within ${GUARDIAN_READY_MS / 1000} s: ${out.trim()}`)), GUARDIAN_READY_MS);
    const settle = (outcome: () => void): void => {
      clearTimeout(timer);
      outcome();
    };
    child.stdout?.setEncoding('utf8');
    child.stdout?.on('data', (chunk: string) => {
      out += chunk;
      if (/^ready$/m.test(out)) settle(listening);
    });
    child.once('error', (error) => settle(() => failed(error)));
    child.once('exit', (code, signal) => settle(() => failed(new Error(`the scratch guardian of ${dir} exited (${String(code ?? signal)}) before it listened: ${out.trim()}`))));
  });
  child.stdout?.destroy();
  child.unref();
  (child.stdin as Socket | null)?.unref();
  writeFileSync(join(dir, GUARDIAN_FILE), `${String(child.pid)}\n`);
}

/**
 * Ends the guardian's stdin, which tears down (its servers stopped, the directory removed), and
 * waits for it to exit: up to GUARDIAN_STOP_MS, after which it's killed through its handle (its
 * servers, if any still run, then stop by themselves once the caller removes the directory). For a
 * guardian in any state: before or after its readiness, or already gone. Returns how it exited
 * (Guardian.exited), or `still running` when even SIGKILL didn't end it in time.
 */
async function stopGuardian(guardian: Guardian): Promise<string> {
  const { child } = guardian;
  child.ref();
  (child.stdin as Socket | null)?.ref();
  child.stdout?.destroy();
  child.stdin?.end();
  let how = await Promise.race([guardian.exited, delay(GUARDIAN_STOP_MS, undefined, { ref: false })]);
  if (how === undefined) {
    child.kill('SIGKILL');
    how = await Promise.race([guardian.exited, delay(10_000, 'still running', { ref: false })]);
  }
  // Nothing of it may keep this process alive now.
  child.stdin?.destroy();
  child.unref();
  return how;
}

/** One request to the guardian of `dir` over its socket, and its answer. */
function ask(dir: string, request: { op: 'start'; name: string }): Promise<Reply> {
  return new Promise((answered, failed) => {
    const socket = connect(socketPath(dir));
    let buffer = '';
    socket.setEncoding('utf8');
    socket.setTimeout(120_000, () => socket.destroy(new Error(`the scratch guardian of ${dir} didn't answer ${JSON.stringify(request)} within 120 s`)));
    socket.on('connect', () => socket.write(`${JSON.stringify(request)}\n`));
    socket.on('data', (chunk: string) => {
      buffer += chunk;
    });
    socket.on('error', failed);
    socket.on('close', () => {
      const line = buffer.split('\n')[0] as string;
      if (line === '') failed(new Error(`the scratch guardian of ${dir} closed without answering ${JSON.stringify(request)}`));
      else {
        try {
          answered(JSON.parse(line) as Reply);
        } catch (error) {
          failed(error as Error);
        }
      }
    });
  });
}

/** Has the guardian of `dir` start the server of data directory `dir`/`name`; resolves once it's ready. */
async function startServer(dir: string, name: string): Promise<void> {
  const reply = await ask(dir, { op: 'start', name });
  if (!reply.ok) throw new Error(reply.error);
}

/** The binaries a scratch primary and its standby need. */
const NEEDED = ['initdb', 'postgres', 'pg_basebackup'];

const hasPg = (d: string | undefined): d is string => d !== undefined && d !== '' && NEEDED.every((b) => existsSync(join(d, b)));

/**
 * A directory with initdb, postgres and pg_basebackup, or undefined: RIPRESA_E2E_PG_BIN when it is
 * set (alone: a directory without them isn't replaced by another), else Homebrew's and Debian's
 * places, 17 first.
 */
export function pgBin(): string | undefined {
  const given = process.env.RIPRESA_E2E_PG_BIN;
  if (given) return hasPg(given) ? given : undefined;
  const candidates: string[] = [];
  for (const v of ['17', '18', '16', '15']) candidates.push(`/opt/homebrew/opt/postgresql@${v}/bin`, `/usr/local/opt/postgresql@${v}/bin`, `/usr/lib/postgresql/${v}/bin`);
  return candidates.find(hasPg);
}

/**
 * Why a test that needs a scratch server skips, or false. Without the binaries it skips, visibly,
 * but not with CI set: there it runs and fails (withScratch says why), so CI never passes a test it
 * didn't run.
 */
export function skipWithoutPg(bin: string | undefined): string | false {
  return bin === undefined && !process.env.CI ? 'no initdb, postgres and pg_basebackup found: set RIPRESA_E2E_PG_BIN' : false;
}

/** A port nothing listens on, on 127.0.0.1; rejects if its listen and close take over FREE_PORT_MS. */
export async function freePort(): Promise<number> {
  const server = createServer();
  let timer: NodeJS.Timeout | undefined;
  try {
    return await new Promise<number>((resolve, reject) => {
      timer = setTimeout(() => {
        server.close(() => {});
        reject(new Error(`no free port: listening on 127.0.0.1 and closing took over ${FREE_PORT_MS} ms`));
      }, FREE_PORT_MS);
      server.once('error', reject);
      server.listen(0, '127.0.0.1', () => {
        const port = (server.address() as { port: number }).port;
        server.close(() => resolve(port));
      });
    });
  } finally {
    clearTimeout(timer);
  }
}

const run = (bin: string, cmd: string, args: string[]): Promise<void> =>
  new Promise((resolve, reject) => {
    execFile(join(bin, cmd), args, { timeout: 120_000 }, (err, _stdout, stderr) => {
      if (err === null) resolve();
      else reject(new Error(`${cmd} ${args.join(' ')} failed: ${err.message}\n${stderr}`));
    });
  });

/**
 * Runs one statement on a new connection over the socket in `host`, as ripresa: for at most SQL_MS on
 * the server (statement_timeout), and SQL_ANSWER_MS in all (round 1j, Astra's follow-up).
 */
async function sqlOn<R extends pg.QueryResultRow>(host: string, port: number, database: string, text: string, values: unknown[] = []): Promise<R[]> {
  const client = new pg.Client({ host, port, user: 'ripresa', database, connectionTimeoutMillis: 10_000, statement_timeout: SQL_MS, query_timeout: SQL_ANSWER_MS });
  client.on('error', () => {});
  await client.connect();
  try {
    return (await client.query<R>(text, values)).rows;
  } catch (error) {
    if ((error as Error).message !== 'Query read timeout') throw error;
    throw new Error(`the scratch server on port ${port} didn't answer within ${SQL_ANSWER_MS} ms: ${text}`, { cause: error });
  } finally {
    await bounded(() => client.end(), END_MS);
  }
}

export interface ScratchPrimary {
  readonly port: number;
  /** Its directory under /tmp: the data directory is `data` in it, its socket and log are here. */
  readonly dir: string;
  /** A URL for `database` over 127.0.0.1, as ripresa with its password. */
  url(database?: string): string;
  /** Runs SQL as ripresa, over the socket, in database `postgres`. */
  sql<R extends pg.QueryResultRow = Record<string, unknown>>(text: string, values?: unknown[]): Promise<R[]>;
  /**
   * Has the guardian stop every server in `dir` (standbys first) and remove `dir`, and waits; rejects,
   * naming `dir`, when `dir` is still there after it (round 1j, round 1i's B6).
   */
  stop(): Promise<void>;
}

function missingBin(): Error {
  const given = process.env.RIPRESA_E2E_PG_BIN;
  return new Error(
    `no initdb, postgres and pg_basebackup ${given ? `in RIPRESA_E2E_PG_BIN (${given})` : 'found'}, and CI is set, so this test must run, not skip: point RIPRESA_E2E_PG_BIN at the directory of a PostgreSQL server's binaries`,
  );
}

export async function startScratchPrimary(bin: string | undefined): Promise<ScratchPrimary> {
  if (bin === undefined) throw missingBin();
  const dir = mkdtempSync(join(SCRATCH_ROOT, SCRATCH_PREFIX));
  const data = join(dir, 'data');
  let guardian: Guardian | undefined;
  const stop = async (): Promise<void> => {
    const g = guardian;
    guardian = undefined;
    const how = g === undefined ? 'never started' : `exited ${await stopGuardian(g)}`;
    // The guardian removes it; this is for a guardian that never started, or that failed to. What
    // neither could remove is said, never passed over (round 1j, round 1i's B6).
    if (!(await removeDir(dir))) throw new Error(`the scratch directory ${dir} is still there after its teardown (its guardian ${how}): remove it by hand`);
  };
  // Every step after mkdtemp is in here, freePort's too (round 1f's B2: a port it couldn't have
  // left the directory behind).
  try {
    // The guardian before anything else goes into the directory (round 1g), and held from the
    // moment spawn returns (round 1h): a failure from here on, its readiness and guardian.pid
    // included, goes through `stop`.
    guardian = spawnGuardian(dir, bin);
    await guardianListening(guardian, dir);
    const port = await freePort();
    writeFileSync(join(dir, 'password'), 'ripresa\n');
    await run(bin, 'initdb', ['-D', data, '-U', 'ripresa', `--pwfile=${join(dir, 'password')}`, '--auth-local=trust', '--auth-host=scram-sha-256', '-E', 'UTF8', '--no-sync', '--no-instructions']);
    writeFileSync(join(data, 'postgresql.auto.conf'), [
      `port = ${port}`, "listen_addresses = '127.0.0.1'", `unix_socket_directories = '${dir}'`,
      // synchronous_commit stays on: a commit has then reached pg_current_wal_lsn() when it returns,
      // which `replayed` waits for (with it off, the last commits can still be in WAL buffers).
      'fsync = off', 'shared_buffers = 16MB', 'max_connections = 40',
      'wal_level = replica', 'max_wal_senders = 5', 'max_replication_slots = 5', '',
    ].join('\n'));
    writeFileSync(join(data, 'pg_hba.conf'), [
      'local all all trust',
      'local replication all trust',
      'host all ripresa 127.0.0.1/32 scram-sha-256',
      'host replication ripresa 127.0.0.1/32 scram-sha-256', '',
    ].join('\n'));
    await startServer(dir, 'data');
    const primary: ScratchPrimary = {
      port,
      dir,
      url: (database = 'postgres') => `postgresql://ripresa:ripresa@127.0.0.1:${port}/${database}`,
      sql: (text, values) => sqlOn(dir, port, 'postgres', text, values),
      stop,
    };
    return primary;
  } catch (err) {
    await stop().catch((left: unknown) => {
      throw new Error(`${(err as Error).message}; and then ${(left as Error).message}`, { cause: err });
    });
    throw err;
  }
}

/** A TestDb on a scratch server's database: Engine.open and `new Sessions(db)` take it as they take the fixture's. */
function scratchDb(host: string, port: number, name: string): TestDb & { quiet(): void; end(): Promise<void> } {
  const config = { host, port, user: 'ripresa', database: name, connectionTimeoutMillis: 10_000 };
  const pool = new pg.Pool({ ...config, max: 4 });
  pool.on('error', () => {});
  // The pool listens for errors on an idle client only: one checked out when its server stops would
  // otherwise throw its 'error' at this process (round 1i). So `quiet`, at the teardown, just before
  // the servers stop, gives each of the pool's clients a listener; not before (round 1j, round 1i's
  // S1): a checked-out client that dies during the callback throws its error at the test, as ever.
  const pooled = new Set<pg.PoolClient>();
  let quieted = false;
  const silence = (client: pg.PoolClient): void => {
    client.on('error', () => {});
  };
  pool.on('connect', (client) => {
    pooled.add(client);
    if (quieted) silence(client);
  });
  pool.on('remove', (client) => pooled.delete(client));
  const clients: pg.Client[] = [];
  const query = async <R extends pg.QueryResultRow>(text: string, params: unknown[] = [], options: QueryOptions = {}): Promise<R[]> => {
    options.signal?.throwIfAborted();
    return (await pool.query<R>(text, params)).rows;
  };
  const url = `postgresql://ripresa:ripresa@127.0.0.1:${port}/${name}`;
  return {
    name,
    url,
    directUrl: url,
    pool,
    query,
    one: async <R extends pg.QueryResultRow>(text: string, params: unknown[] = [], options: QueryOptions = {}): Promise<R> => {
      const rows = await query<R>(text, params, options);
      if (rows.length !== 1) throw new Error(`expected one row, got ${rows.length}: ${text}`);
      return rows[0] as R;
    },
    session: async () => {
      const client = new pg.Client(config);
      client.on('error', () => {});
      await client.connect();
      clients.push(client);
      return client;
    },
    keep: () => {
      throw new Error("a scratch server's database goes with its server: it can't be kept");
      },
      quiet: () => {
      if (quieted) return;
      quieted = true;
      for (const client of pooled) silence(client);
    },
    // Each bounded (round 1i): pool.end() waits for every checked-out client to be released.
    end: async () => {
      await Promise.all([...clients.splice(0).map((c) => bounded(() => c.end(), END_MS)), bounded(() => pool.end(), END_MS)]);
    },
  };
}

export interface Scratch {
  readonly primary: ScratchPrimary;
  /** The database with the engine installed, on the primary, as a TestDb. */
  readonly db: TestDb;
  /** With `standby`: the standby's port; its socket is in primary.dir. */
  readonly standbyPort: number | undefined;
  /** With `standby`: a client on the standby's copy of `db` (ended at teardown). */
  standby(): Promise<pg.Client>;
  /** With `standby`: waits until the standby has replayed the primary's current WAL position. */
  replayed(timeoutMs?: number): Promise<void>;
  /** How long making all of it took, in milliseconds. */
  readonly madeInMs: number;
}

export const SCRATCH_DB = 'ripresa_scratch';

/**
 * Runs `fn` on a scratch primary with the engine installed in database ripresa_scratch, and with
 * `standby` a streaming hot standby of it that answers pg_is_in_recovery(); then stops both and
 * removes their directory, whether `fn` passed or failed, before anything else (round 1i): the
 * pools and clients on them are ended after, each for at most END_MS.
 */
export async function withScratch<T>(bin: string | undefined, options: { standby?: boolean }, fn: (scratch: Scratch) => Promise<T>): Promise<T> {
  const began = Date.now();
  const primary = await startScratchPrimary(bin);
  const ends: (() => Promise<void>)[] = [];
  const quiets: (() => void)[] = [];
  let failure: { readonly error: unknown } | undefined;
  try {
    const pgbin = bin as string;
    await primary.sql(`create database ${SCRATCH_DB}`);
    await installEngine(primary.url(SCRATCH_DB), engineSql());
    const db = scratchDb(primary.dir, primary.port, SCRATCH_DB);
    ends.push(db.end);
    quiets.push(db.quiet);
    let standbyPort: number | undefined;
    if (options.standby) {
      const sdata = join(primary.dir, 'standby');
      mkdirSync(sdata, { mode: 0o700 });
      standbyPort = await freePort();
      await run(pgbin, 'pg_basebackup', ['-h', primary.dir, '-p', String(primary.port), '-U', 'ripresa', '-D', sdata, '-R', '-X', 'stream', '-c', 'fast', '-C', '-S', 'scratch_standby', '--no-sync']);
      // The copy carries the primary's settings: later lines win.
      appendFileSync(join(sdata, 'postgresql.auto.conf'), `port = ${standbyPort}\nhot_standby = on\n`);
      await startServer(primary.dir, 'standby');
      const port = standbyPort;
      await waitUntil(
        async () => ((await sqlOn<{ r: boolean }>(primary.dir, port, 'postgres', 'select pg_is_in_recovery() as r'))[0]?.r === true ? true : undefined),
        `the scratch standby on port ${port} to answer pg_is_in_recovery()`,
        { timeoutMs: 60_000, intervalMs: 100 },
      );
    }
    const needStandby = (): number => {
      if (standbyPort === undefined) throw new Error('this scratch primary has no standby: pass { standby: true }');
      return standbyPort;
    };
    const scratch: Scratch = {
      primary,
      db,
      standbyPort,
      madeInMs: Date.now() - began,
      standby: async () => {
        const client = new pg.Client({ host: primary.dir, port: needStandby(), user: 'ripresa', database: SCRATCH_DB, connectionTimeoutMillis: 10_000 });
        client.on('error', () => {});
        await client.connect();
        ends.push(() => client.end());
        return client;
      },
      replayed: async (timeoutMs = 60_000) => {
        const port = needStandby();
        const [at] = await primary.sql<{ lsn: string }>('select pg_current_wal_lsn()::text as lsn');
        const lsn = (at as { lsn: string }).lsn;
        await waitUntil(
          async () =>
            (await sqlOn<{ ok: boolean }>(primary.dir, port, 'postgres', 'select pg_last_wal_replay_lsn() >= $1::pg_lsn as ok', [lsn]))[0]?.ok === true ? true : undefined,
          `the scratch standby to replay the primary's WAL up to ${lsn}`,
          { timeoutMs, intervalMs: 50 },
        );
      },
    };
    return await fn(scratch);
  } catch (error) {
    failure = { error };
    throw error;
  } finally {
    // The servers first, and nothing before them (round 1i, round 1h's B5): primary.stop() is
    // bounded (stopGuardian), and a client the callback still holds can't keep them up. Then each
    // pool and client, bounded: their server is gone, their sockets fail fast. A directory left
    // fails it, the callback's own failure kept in the message (round 1j, round 1i's B6). Just before
    // they stop, the pool's clients stop throwing their errors (round 1j, round 1i's S1).
    const pending = ends.splice(0);
    for (const quiet of quiets.splice(0)) quiet();
    try {
      await primary.stop();
    } catch (left) {
      if (failure === undefined) throw left;
      throw new Error(`${(failure.error as Error).message}; and then ${(left as Error).message}`, { cause: failure.error });
    } finally {
      await Promise.all(pending.map((end) => bounded(end, END_MS)));
    }
  }
}
