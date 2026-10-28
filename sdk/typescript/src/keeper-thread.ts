// The lease thread (core contract, section 6, steps 4 and 5), a worker_thread with its own event
// loop and its own connection, so neither a handler that blocks the main thread with synchronous
// CPU work nor a renewal that hangs on the network can stop leases from being renewed or a
// handler from being aborted.
//
// - The renewer renews every held lease in one `renew` call every lease / 3. A call without an
//   answer after 0.9 × lease / 3 has its socket destroyed, and the renewer reconnects at once.
// - The watchdog does no I/O. Every 50 ms it marks DEADLINE every lease not renewed for
//   2 × lease / 3 (measured from when the last successful renew or the claim was sent) and tells
//   the main thread to abort its handler, whatever the renewer is doing.
//
// The main thread learns of lost leases, cancellation requests and deadlines from the shared
// words (synchronously, before every durable call) and from 'abort' messages (to fire the
// handler's AbortSignal once its event loop runs).
//
// This thread failing is fatal to the process: nothing else renews leases or kills a stuck
// handler, so a handler could run on after another worker took its task over. An uncaught
// exception, an unhandled rejection or an exit that `stop` didn't ask for kills the process from
// here at once, even while a synchronous handler blocks the main thread (which also kills it when
// it sees the thread go, in case this thread couldn't).

import { writeSync } from 'node:fs';
import { parentPort, workerData } from 'node:worker_threads';

import pg from 'pg';

import {
  CANCEL_REQUESTED, DEADLINE, type FromKeeper, genOf, type KeeperInit, LOST, markRenewed, monoUs, renewable, sharedLeases,
  stateOf, type ToKeeper, transition, watched,
} from './lease-shared.ts';
import { isTransient, sqlstate, transientDelay } from './dberrors.ts';
import { describeThrown } from './safe.ts';
import { RENEW } from './sql.ts';

interface Held {
  readonly slot: number;
  readonly gen: number;
  readonly taskId: string;
  readonly epoch: number;
  readonly token: string;
}

const init = workerData as KeeperInit;
const port = parentPort;
if (port === null) throw new Error('keeper-thread.ts runs as a worker thread');
const { words, running, renewed } = sharedLeases(init.buffer, init.slots);
const intervalMs = init.leaseMs / 3;
const callTimeoutMs = intervalMs * 0.9;
const deadlineUs = BigInt(Math.floor((init.leaseMs * 2000) / 3));
// A handler still running this long after the last renewal was sent could outlive the lease.
const stuckUs = BigInt(Math.floor((init.leaseMs - Math.min(250, init.leaseMs / 10)) * 1000));
const held = new Map<number, Held>();
/** Removed leases whose handler still runs: watched until it settles, then their slot is freed. */
const zombies = new Set<number>();
const warned = new Set<Held>();
let client: pg.Client | undefined;
let dropped = false;
let stopping = false;
let wake: (() => void) | undefined;

function fatal(what: string): void {
  try {
    writeSync(2, `${new Date().toISOString()} ERROR ripresa.worker: the lease thread failed (${what}); killing the process: without it no lease is renewed or watched\n`);
  } finally {
    process.kill(process.pid, 'SIGKILL');
  }
}

process.on('uncaughtException', (err) => fatal(describeThrown(err)));
process.on('unhandledRejection', (err) => fatal(describeThrown(err)));
process.on('exit', () => {
  if (!stopping) fatal('it exited without being asked to');
});

function post(message: FromKeeper): void {
  port?.postMessage(message);
}

function log(level: 'debug' | 'info' | 'warn' | 'error', message: string, fields?: Record<string, unknown>): void {
  post(fields === undefined ? { t: 'log', level, message } : { t: 'log', level, message, fields });
}

function current(lease: Held): number | undefined {
  const w = Atomics.load(words, lease.slot);
  return held.get(lease.slot) === lease && genOf(w) === (lease.gen & 0x0fffffff) ? stateOf(w) : undefined;
}

port.on('message', (message: ToKeeper) => {
  switch (message.t) {
    case 'add':
      held.set(message.slot, { slot: message.slot, gen: message.gen, taskId: message.taskId, epoch: message.epoch, token: message.token });
      break;
    case 'remove': {
      const lease = held.get(message.slot);
      if (lease !== undefined && lease.gen === message.gen && Atomics.load(running, message.slot) === 1) {
        zombies.add(message.slot); // its handler ignored the abort: keep watching it
        break;
      }
      if (lease !== undefined && lease.gen === message.gen) held.delete(message.slot);
      post({ t: 'removed', slot: message.slot, gen: message.gen });
      break;
    }
    case 'stop':
      stopping = true;
      wake?.();
      break;
  }
});

// -- the watchdog ----------------------------------------------------------------------------

const watchdog = setInterval(() => {
  const now = monoUs();
  for (const lease of held.values()) {
    const since = Atomics.load(renewed, lease.slot);
    const state = current(lease);
    if (state !== undefined && watched(state) && now - since > deadlineUs && transition(words, lease.slot, lease.gen, DEADLINE)) {
      const seconds = (Number(now - since) / 1e6).toFixed(2);
      log('error', `task ${lease.taskId}: lease not renewed for ${seconds} s (2/3 of the lease); aborting its handler`, { taskId: lease.taskId, epoch: lease.epoch });
      post({ t: 'abort', slot: lease.slot, gen: lease.gen, reason: 'deadline' });
    }
    if (Atomics.load(running, lease.slot) === 1 && now - since >= stuckUs) stuck(lease, now - since);
  }
  for (const slot of zombies) {
    const lease = held.get(slot);
    if (lease === undefined || Atomics.load(running, slot) === 1) continue;
    zombies.delete(slot);
    held.delete(slot);
    post({ t: 'removed', slot, gen: lease.gen });
  }
}, 50);

/**
 * The handler still runs at its local lease deadline, after it was aborted: another worker may take
 * the task over at any moment. By default the whole process goes (SIGKILL: nothing more of the
 * handler runs, even if it blocks the main thread); `stuckHandler: 'warn'` only says so.
 */
function stuck(lease: Held, sinceUs: bigint): void {
  const what = `task ${lease.taskId} (epoch ${lease.epoch}): lease not renewed for ${(Number(sinceUs) / 1e6).toFixed(2)} s and its handler still runs after the abort`;
  if (init.stuckHandler === 'exit') {
    writeSync(2, `${new Date().toISOString()} ERROR ripresa.worker: ${what}; killing the process (stuckHandler: 'exit') before another worker can take over\n`);
    process.kill(process.pid, 'SIGKILL');
    return;
  }
  if (warned.has(lease)) return;
  warned.add(lease);
  log('error', `${what}; it may now run alongside another worker (stuckHandler: 'warn')`, { taskId: lease.taskId, epoch: lease.epoch });
}

// -- the renewer -----------------------------------------------------------------------------

function pause(ms: number): Promise<void> {
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      wake = undefined;
      resolve();
    }, Math.max(0, ms));
    wake = () => {
      clearTimeout(timer);
      wake = undefined;
      resolve();
    };
  });
}

async function connection(): Promise<pg.Client> {
  if (client !== undefined) return client;
  const fresh = new pg.Client(init.config);
  fresh.on('error', (err) => log('debug', `renewal connection error: ${err.message}`));
  client = fresh;
  try {
    await fresh.connect();
  } catch (err) {
    drop();
    throw err;
  }
  if (dropped) {
    dropped = false;
    log('warn', 'renewal connection re-established');
  }
  return fresh;
}

function destroy(c: pg.Client): void {
  const stream = (c as unknown as { connection?: { stream?: { destroy(): void } } }).connection?.stream;
  stream?.destroy();
  c.end().catch(() => undefined);
}

function drop(): void {
  const c = client;
  client = undefined;
  dropped = true;
  if (c !== undefined) destroy(c);
}

async function renew(leases: readonly Held[]): Promise<{ rows: Array<{ task_id: string; status: string }>; sentUs: bigint }> {
  const c = await connection();
  const payload = JSON.stringify(leases.map((l) => ({ task_id: l.taskId, epoch: l.epoch, lease_token: l.token })));
  const sentUs = monoUs();
  const timer = setTimeout(() => {
    log('warn', `lease renewal hung for ${(callTimeoutMs / 1000).toFixed(2)} s; closing its connection`);
    destroy(c);
  }, callTimeoutMs);
  try {
    const result = await c.query<{ task_id: string; status: string }>(RENEW, [init.workerId, payload, init.leaseMs]);
    return { rows: result.rows, sentUs };
  } finally {
    clearTimeout(timer);
  }
}

function apply(leases: readonly Held[], rows: ReadonlyArray<{ task_id: string; status: string }>, sentUs: bigint): void {
  const byId = new Map(leases.map((l) => [l.taskId, l]));
  for (const row of rows) {
    const lease = byId.get(String(row.task_id));
    if (lease === undefined) continue;
    const state = current(lease);
    if (state === undefined) continue; // removed meanwhile: nothing of it may be touched
    if (row.status === 'ok') {
      if (renewable(state)) markRenewed(renewed, lease.slot, sentUs);
    } else if (row.status === 'cancel_requested') {
      if (renewable(state)) markRenewed(renewed, lease.slot, sentUs);
      if (transition(words, lease.slot, lease.gen, CANCEL_REQUESTED)) {
        log('info', `cancellation requested for task ${lease.taskId}; aborting its handler`, { taskId: lease.taskId, epoch: lease.epoch });
        post({ t: 'abort', slot: lease.slot, gen: lease.gen, reason: 'cancel_requested' });
      }
    } else if (transition(words, lease.slot, lease.gen, LOST)) {
      log('warn', `lost the lease of task ${lease.taskId} (epoch ${lease.epoch}); aborting its handler`, { taskId: lease.taskId, epoch: lease.epoch });
      post({ t: 'abort', slot: lease.slot, gen: lease.gen, reason: 'lost' });
    }
  }
}

async function renewLoop(): Promise<void> {
  let nextUs = monoUs();
  let failures = 0;
  while (!stopping) {
    await pause(Number(nextUs - monoUs()) / 1000);
    if (stopping) break;
    const leases = [...held.values()].filter((l) => {
      const state = current(l);
      return state !== undefined && renewable(state);
    });
    if (leases.length === 0) {
      nextUs = monoUs() + BigInt(Math.floor(Math.min(intervalMs, 200) * 1000));
      continue;
    }
    try {
      const { rows, sentUs } = await renew(leases);
      if (failures > 0) {
        log('warn', `lease renewal recovered after ${failures} failed attempts`);
        failures = 0;
      }
      apply(leases, rows, sentUs);
      nextUs = sentUs + BigInt(Math.floor(intervalMs * 1000));
    } catch (err) {
      failures += 1;
      if (isTransient(err)) {
        // A serialization failure or deadlock aborted the renew's transaction: rerun it, same connection.
        log('warn', `lease renewal aborted (SQLSTATE ${sqlstate(err)}, attempt ${failures}); rerunning it`);
        nextUs = monoUs() + BigInt(Math.floor(Math.min(transientDelay(Math.min(failures, 5)), intervalMs / 3) * 1000));
        continue;
      }
      log('warn', `lease renewal failed (attempt ${failures}): ${describeThrown(err)}; reconnecting`);
      drop();
      nextUs = monoUs() + BigInt(Math.floor(Math.min(100 * failures, intervalMs / 3) * 1000));
    }
  }
}

try {
  await renewLoop();
} catch (err) {
  fatal(describeThrown(err));
}
clearInterval(watchdog);
const last = client;
client = undefined;
if (last !== undefined) destroy(last);
post({ t: 'stopped' });
port.close();
