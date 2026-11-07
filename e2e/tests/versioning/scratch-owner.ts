// A process that owns scratch PostgreSQL servers (e2e/support/scratch-postgres.ts), and the other
// processes scratch.e2e.ts needs:
//
//   node scratch-owner.ts freeport-fails   startScratchPrimary with net's listen failing (EMFILE):
//                                          prints `made <dir>` for each directory mkdtemp makes,
//                                          then `rejected <message>`
//   node scratch-owner.ts pidfile-fails    startScratchPrimary with guardian.pid's write failing
//                                          (ENOSPC), after its guardian listens; prints `made
//                                          <dir>`, `guardian <pid>`, then `rejected <message>`, and
//                                          stays alive until killed (round 1g's B4)
//   node scratch-owner.ts start-fails      the same, with the answer to the first server's start
//                                          lost (the connection reset once the server runs); prints
//                                          `postmaster <pid>` too
//   node scratch-owner.ts hold             a primary and its standby in withScratch: prints
//                                          `ready <json>` (dir, ports) and waits to be killed
//   node scratch-owner.ts sweep <dir>...   sweepScratch narrowed to <dir>...: prints
//                                          `swept <json>` ({removed, unknown}) and exits
//   node scratch-owner.ts harmless         a process that isn't a server: prints `received <sig>`
//                                          for each signal it gets, `tick` every 100 ms

import cp from 'node:child_process';
import fs from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import net from 'node:net';
import { dirname, join } from 'node:path';

const mode = process.argv[2];
const injects = ['freeport-fails', 'pidfile-fails', 'start-fails'].includes(String(mode));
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
    if (mode !== 'freeport-fails') setInterval(() => {}, 60_000);
  } else if (mode === 'hold') {
    await withScratch(pgBin(), { standby: true }, async (s) => {
      console.log(`ready ${JSON.stringify({ dir: s.primary.dir, port: s.primary.port, standbyPort: s.standbyPort })}`);
      await new Promise(() => {
        setInterval(() => {}, 60_000);
      });
    });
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
