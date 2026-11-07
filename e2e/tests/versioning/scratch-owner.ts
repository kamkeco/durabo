// A process that owns scratch PostgreSQL servers (e2e/support/scratch-postgres.ts), for
// scratch.e2e.ts:
//
//   node scratch-owner.ts freeport-fails   startScratchPrimary with net's listen failing (EMFILE):
//                                          prints `made <dir>` for each directory mkdtemp makes,
//                                          then `rejected <message>`
//   node scratch-owner.ts hold             a primary and its standby in withScratch: prints
//                                          `ready <json>` (dir, ports) and waits to be killed

import fs from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import net from 'node:net';

const mode = process.argv[2];
if (mode === 'freeport-fails') {
  const mkdtemp = fs.mkdtempSync;
  Object.assign(fs, {
    mkdtempSync: (prefix: string, options?: fs.EncodingOption) => {
      const made = mkdtemp(prefix, options);
      console.log(`made ${made}`);
      return made;
    },
  });
  // The helper imports mkdtempSync by name: this makes the name see the wrapper.
  syncBuiltinESMExports();
  net.Server.prototype.listen = function listen(): never {
    throw Object.assign(new Error('injected listen EMFILE'), { code: 'EMFILE' });
  };
}

const { pgBin, startScratchPrimary, withScratch } = await import('../../support/scratch-postgres.ts');

if (mode === 'freeport-fails') {
  try {
    const primary = await startScratchPrimary(pgBin());
    primary.stop();
    console.log('started');
  } catch (error) {
    console.log(`rejected ${(error as Error).message}`);
  }
} else if (mode === 'hold') {
  await withScratch(pgBin(), { standby: true }, async (s) => {
    console.log(`ready ${JSON.stringify({ dir: s.primary.dir, port: s.primary.port, standbyPort: s.standbyPort })}`);
    await new Promise(() => {
      setInterval(() => {}, 60_000);
    });
  });
} else {
  console.error(`unknown mode ${String(mode)}`);
  process.exit(2);
}
