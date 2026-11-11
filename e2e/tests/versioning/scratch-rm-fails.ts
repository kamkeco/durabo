// A preload (node --import) for scratch.e2e.ts's directory that can't be removed (E11 engine round
// 1j, round 1i's B6): in the process that loads it, rmSync fails with EPERM on every scratch
// directory under /tmp, as on a file with the immutable flag set. scratch-owner.ts rm-fails loads it
// itself and passes it on, through NODE_OPTIONS, to the guardian it spawns.

import fs from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';

const rmSync = fs.rmSync;
Object.assign(fs, {
  rmSync: (path: fs.PathLike, options?: fs.RmOptions) => {
    if (String(path).startsWith('/tmp/ripresa-scratch-')) throw Object.assign(new Error(`injected EPERM removing ${String(path)}`), { code: 'EPERM' });
    rmSync(path, options);
  },
});
// The helpers import rmSync by name: this makes the name see the wrapper.
syncBuiltinESMExports();
