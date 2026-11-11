// Preloaded by tests with NODE_OPTIONS=--import=<this file>: holds the SDK's lease thread back for
// SLOW_KEEPER_MS (default 1500) before its own module runs, the way a loaded machine delays a thread's
// boot. The main thread meanwhile claims and runs handlers; their slots come back only once the lease
// thread runs. Preloads run in worker threads too; this one recognises the lease thread by its
// workerData (as crash-keeper.ts does) and blocks nothing else.

import { isMainThread, workerData } from 'node:worker_threads';

const isKeeper = typeof (workerData as { workerId?: unknown } | null)?.workerId === 'string';
if (!isMainThread && isKeeper) {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, Number(process.env.SLOW_KEEPER_MS ?? '1500'));
}
