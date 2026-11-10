// A process that owns scratch PostgreSQL servers (e2e/support/scratch-postgres.ts), and the other
// processes scratch.e2e.ts needs:
//
//   node scratch-owner.ts freeport-fails   startScratchPrimary with net's listen failing (EMFILE):
//                                          prints `made <dir>` for each directory mkdtemp makes,
//                                          then `rejected <message>`
//   node scratch-owner.ts freeport-hangs   the same, with net's listen never answering: freePort
//                                          rejects after its bound (round 1j, Astra's follow-up)
//   node scratch-owner.ts sql-hangs        startScratchPrimary, run with RIPRESA_E2E_SCRATCH_SQL_MS:
//                                          prints `ready <json>` (dir), then, for primary.sql on a
//                                          60 s pg_sleep, `server <ms> <message>`, and for one
//                                          with statement_timeout off, `client <ms> <message>`
//                                          (round 1j, Astra's follow-up); then stops it, prints
//                                          `stopped` and exits
//   node scratch-owner.ts pidfile-fails    startScratchPrimary with guardian.pid's write failing
//                                          (ENOSPC), after its guardian listens; prints `made
//                                          <dir>`, `guardian <pid>`, then `rejected <message>`, and
//                                          stays alive until killed (round 1g's B4)
//   node scratch-owner.ts start-fails      the same, with the answer to the first server's start
//                                          lost (the connection reset once the server runs); prints
//                                          `postmaster <pid>` too
//   node scratch-owner.ts hold             a primary and its standby in withScratch: prints
//                                          `ready <json>` (dir, ports) and waits to be killed; with
//                                          SCRATCH_LOCKED=1, after making a nested directory 0500
//                                          in the scratch directory (lock, below)
//   node scratch-owner.ts rm-fails         withScratch with rmSync failing (EPERM) on the scratch
//                                          directory, in this process and in its guardian
//                                          (scratch-rm-fails.ts), whose callback returns: prints
//                                          `ready <json>` (dir), then `rejected <message>` or
//                                          `resolved <value>` (round 1i's B6)
//   node scratch-owner.ts idle-dies        withScratch whose callback checks out a pool client,
//                                          BEGINs, has its backend terminated, waits 250 ms,
//                                          releases it and returns (round 1i's S1): prints `ready
//                                          <json>` (dir, postmaster), `uncaught <message>` for each
//                                          uncaught exception, then `rejected <message>` or
//                                          `resolved <value>`
//   node scratch-owner.ts checkout-throws  withScratch with a standby, whose callback opens a standby
//                                          client, checks out a pool client and throws (round 1h's
//                                          B5): prints `ready <json>` (dir, postmasters' pids,
//                                          guardian's pid), `threw`, then `rejected <message>`, and
//                                          stays alive until killed
//   node scratch-owner.ts query-hangs      the same, whose callback hangs on a query to the primary;
//                                          2 s after `ready <json>` the test's own timeout fires:
//                                          prints `timed out`, abandons the callback, and exits
//   node scratch-owner.ts sweep <dir>...   sweepScratch narrowed to <dir>...: prints
//                                          `swept <json>` ({removed, unknown}) and exits
//   node scratch-owner.ts harmless         a process that isn't a server: prints `received <sig>`
//                                          for each signal it gets, `tick` every 100 ms

import cp from 'node:child_process';
import fs from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import net from 'node:net';
import { dirname, join } from 'node:path';

import { lock } from './scratch-lock.ts';

const mode = process.argv[2];
if (mode === 'rm-fails') {
  const preload = join(import.meta.dirname, 'scratch-rm-fails.ts');
  await import(preload);
  process.env.NODE_OPTIONS = `${process.env.NODE_OPTIONS ?? ''} --import ${preload}`.trim();
}

const injects = ['freeport-fails', 'freeport-hangs', 'pidfile-fails', 'start-fails'].includes(String(mode));
if (injects) {
  const mkdtemp = fs.mkdtempSync;
  Object.assign(fs, {
    mkdtempSync: (prefix: string, options?: fs.EncodingOption) => {
      const made = mkdtemp(prefix, options);
      console.log(`made ${made}`);
      return made;
    },
  });
  const spawn = cp.spawn;
  Object.assign(cp, {
    spawn: (command: string, args: readonly string[], options: cp.SpawnOptions) => {
      const child = spawn(command, args, options);
      if (args.some((a) => a.endsWith('scratch-guardian.ts'))) console.log(`guardian ${String(child.pid)}`);
      return child;
    },
  });
  if (mode === 'pidfile-fails') {
    const write = fs.writeFileSync;
    Object.assign(fs, {
      writeFileSync: (file: fs.PathOrFileDescriptor, data: string | NodeJS.ArrayBufferView, options?: fs.WriteFileOptions) => {
        if (String(file).endsWith('/guardian.pid')) throw Object.assign(new Error('injected ENOSPC writing guardian.pid'), { code: 'ENOSPC' });
        write(file, data, options);
      },
    });
  }
  if (mode === 'start-fails') {
    const connect = net.connect;
    Object.assign(net, {
      connect: (path: string) => {
        const socket = connect(path);
        if (path.endsWith('/guardian.sock')) {
          // The guardian's answer: the server runs by now. Its pid, then the connection reset.
          socket.once('data', () => {
            console.log(`postmaster ${fs.readFileSync(join(dirname(path), 'data', 'postmaster.pid'), 'utf8').split('\n')[0] as string}`);
            socket.destroy(Object.assign(new Error('injected ECONNRESET answering the first start'), { code: 'ECONNRESET' }));
          });
        }
        return socket;
      },
    });
  }
  // The helper imports these by name: this makes the names see the wrappers.
  syncBuiltinESMExports();
  if (mode === 'freeport-fails') {
    net.Server.prototype.listen = function listen(): never {
      throw Object.assign(new Error('injected listen EMFILE'), { code: 'EMFILE' });
    };
  }
  if (mode === 'freeport-hangs') {
    net.Server.prototype.listen = function listen(this: net.Server): net.Server {
      return this;
    };
  }
}

if (mode === 'harmless') {
  for (const signal of ['SIGQUIT', 'SIGTERM', 'SIGINT', 'SIGHUP', 'SIGUSR1', 'SIGUSR2'] as const) process.on(signal, () => console.log(`received ${signal}`));
  console.log(`ready ${process.pid}`);
  setInterval(() => console.log('tick'), 100);
} else {
  const { pgBin, startScratchPrimary, sweepScratch, withScratch } = await import('../../support/scratch-postgres.ts');
  if (injects) {
    try {
      const primary = await startScratchPrimary(pgBin());
      await primary.stop();
      console.log('started');
    } catch (error) {
      console.log(`rejected ${(error as Error).message}`);
    }
    // The owner lives on after the failed start, as a test's worker does, until it's killed.
    if (mode !== 'freeport-fails' && mode !== 'freeport-hangs') setInterval(() => {}, 60_000);
  } else if (mode === 'sql-hangs') {
    const primary = await startScratchPrimary(pgBin());
    console.log(`ready ${JSON.stringify({ dir: primary.dir })}`);
    for (const [side, text] of [
      ['server', 'select pg_sleep(60)'],
      ['client', 'set statement_timeout = 0; select pg_sleep(60)'],
    ] as const) {
      const began = Date.now();
      const outcome = await primary.sql(text).then(
        () => 'answered',
        (error: unknown) => (error as Error).message,
      );
      console.log(`${side} ${Date.now() - began} ${outcome}`);
    }
    await primary.stop();
    console.log('stopped');
  } else if (mode === 'hold') {
    await withScratch(pgBin(), { standby: true }, async (s) => {
      if (process.env.SCRATCH_LOCKED === '1') lock(s.primary.dir);
      console.log(`ready ${JSON.stringify({ dir: s.primary.dir, port: s.primary.port, standbyPort: s.standbyPort })}`);
      await new Promise(() => {
        setInterval(() => {}, 60_000);
      });
    });
  } else if (mode === 'checkout-throws' || mode === 'query-hangs') {
    let ready: () => void = () => {};
    const isReady = new Promise<void>((resolved) => {
      ready = resolved;
    });
    const outcome = withScratch(pgBin(), { standby: true }, async (s) => {
      const pids = ['data', 'standby'].map((d) => Number(fs.readFileSync(join(s.primary.dir, d, 'postmaster.pid'), 'utf8').split('\n')[0]));
      const guardian = Number(fs.readFileSync(join(s.primary.dir, 'guardian.pid'), 'utf8'));
      await s.standby();
      console.log(`ready ${JSON.stringify({ dir: s.primary.dir, pids, guardian })}`);
      ready();
      if (mode === 'query-hangs') {
        await s.db.query('select pg_sleep(3600)');
        return;
      }
      await s.db.pool.connect(); // Never released.
      console.log('threw');
      throw new Error('callback failed after pool checkout');
    });
    if (mode === 'checkout-throws') {
      outcome.then(
        () => console.log('resolved'),
        (error: unknown) => console.log(`rejected ${(error as Error).message}`),
      );
      setInterval(() => {}, 60_000);
    } else {
      // As a test runner does when a test's timeout fires: the body is abandoned, still hanging, and
      // its worker exits later (here half a second after, its output flushed).
      outcome.then(
        () => console.log('resolved'),
        (error: unknown) => console.log(`rejected ${(error as Error).message}`),
      );
      await isReady;
      await new Promise((elapsed) => setTimeout(elapsed, 2_000));
      console.log('timed out');
      await new Promise((elapsed) => setTimeout(elapsed, 500));
      process.exit(0);
    }
  } else if (mode === 'idle-dies') {
    process.on('uncaughtException', (error) => console.log(`uncaught ${error.message}`));
    await withScratch(pgBin(), {}, async (s) => {
      const postmaster = Number(fs.readFileSync(join(s.primary.dir, 'data', 'postmaster.pid'), 'utf8').split('\n')[0]);
      console.log(`ready ${JSON.stringify({ dir: s.primary.dir, postmaster })}`);
      const client = await s.db.pool.connect();
      const [row] = (await client.query<{ pid: number }>('select pg_backend_pid() as pid')).rows;
      await client.query('begin');
      await s.db.query('select pg_terminate_backend($1)', [(row as { pid: number }).pid]);
      await new Promise((elapsed) => setTimeout(elapsed, 250));
      client.release();
      return 'passed';
    }).then(
      (value) => console.log(`resolved ${value}`),
      (error: unknown) => console.log(`rejected ${(error as Error).message}`),
    );
  } else if (mode === 'rm-fails') {
    await withScratch(pgBin(), {}, async (s) => {
      const postmaster = Number(fs.readFileSync(join(s.primary.dir, 'data', 'postmaster.pid'), 'utf8').split('\n')[0]);
      console.log(`ready ${JSON.stringify({ dir: s.primary.dir, postmaster })}`);
      return 'passed';
    }).then(
      (value) => console.log(`resolved ${value}`),
      (error: unknown) => console.log(`rejected ${(error as Error).message}`),
    );
  } else if (mode === 'sweep') {
    const dirs = process.argv.slice(3);
    const unknown: string[] = [];
    const removed = await sweepScratch({ only: (dir) => dirs.includes(dir), unknown: (dir) => unknown.push(dir) });
    console.log(`swept ${JSON.stringify({ removed, unknown })}`);
  } else {
    console.error(`unknown mode ${String(mode)}`);
    process.exit(2);
  }
}
