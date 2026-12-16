// The lease thread (core contract, section 6, steps 6–8), a worker_thread with its own event
// loop and its own connection, so neither a handler that blocks the main thread with synchronous
// CPU work nor a renewal that hangs on the network can stop leases from being renewed or a
// handler from being aborted.
//
// - A lease is due lease / 3 after the claim or last successful renewal was sent. One `renew`
//   call takes all leases at least halfway there. If it hasn't answered after 0.9 × lease / 3,
//   the renewer destroys its socket and reconnects.
// - The watchdog does no I/O. Every 50 ms it marks DEADLINE every lease not renewed for
//   2 × lease / 3 (measured from when the last successful renew or the claim was sent) and tells
//   the main thread to abort its handler, whatever the renewer is doing.
//
// The main thread learns of lost leases, cancellation requests and deadlines from the shared
// words (synchronously, before every durable call) and from 'abort' messages (to fire the
// handler's AbortSignal once its event loop runs).
//
// A lease is renewed only for work that wasn't aborted or abandoned (the `running` word): code
// that ignores its abort, or step functions a settled handler left behind, have until the current
// lease deadline to settle.
//
// This thread failing is fatal to the process: nothing else renews leases or stops a stuck
// handler, so a handler could run on after another worker took its task over. An uncaught
// exception, an unhandled rejection or an exit that `stop` didn't ask for ends the process from
// here at once with status 71, even while a synchronous handler blocks the main thread (which also
// exits when it sees the thread go, in case this thread couldn't). See exitProcess.

import { writeSync } from 'node:fs';
import { parentPort, workerData } from 'node:worker_threads';

import pg from 'pg';

import {
  ABANDONED, ACTIVE, CANCEL_REQUESTED, DEADLINE, EXIT_LEASE_THREAD_FAILED, EXIT_STUCK_HANDLER, exitMarginMs, FINISHING, type FromKeeper, genOf, IDLE,
  type KeeperInit, LOST, markRenewed, monoUs, renewable, sharedLeases, stateOf, stuckAfterUs, SUSPENSION_GRACE_MS, type ToKeeper, transition, watched,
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
const { words, running, renewed, grace, bodies } = sharedLeases(init.buffer, init.slots);
const intervalMs = init.leaseMs / 3;
const intervalUs = BigInt(Math.floor((init.leaseMs * 1000) / 3));
const callTimeoutMs = intervalMs * 0.9;
/** Recheck leases still due after a renewal (e.g. a busy row) within 500 ms. */
const retryUs = BigInt(Math.floor(Math.min(intervalMs / 4, 500) * 1000));
const deadlineUs = BigInt(Math.floor((init.leaseMs * 2000) / 3));
// A handler still running this long after the last renewal was sent could outlive the lease. The
// margin left before the lease deadline, clamp(5% of the lease, 100 ms, 1 s), is what exitProcess
// may spend.
const marginMs = exitMarginMs(init.leaseMs);
const stuckUs = stuckAfterUs(init.leaseMs);
const leaseUs = BigInt(Math.floor(init.leaseMs * 1000));
const marginUs = BigInt(Math.floor(marginMs * 1000));
/** exitProcess's SIGKILL comes this long before its deadline (a fifth of the margin, at least 10 ms), in case this thread wakes late. */
const killSlackUs = BigInt(Math.max(10, Math.floor(marginMs / 5)) * 1000);
const WATCH_MS = 50;
// Lets this thread run code in the main thread even while synchronous code blocks it, through an
// in-process session that never opens a network port (absent from Node builds without the
// inspector: exitProcess then goes from the message to SIGKILL). When the main thread's inspector
// listens (--inspect), a debugger may hold the main thread: SIGKILL instead (STATUS, SDK round 3).
const inspector = init.inspectorOpen ? undefined : await import('node:inspector').catch(() => undefined);
const held = new Map<number, Held>();
/** Removed leases whose handler still runs: watched until it settles, then their slot is freed. */
const zombies = new Set<number>();
const warned = new Set<Held>();
let client: pg.Client | undefined;
let dropped = false;
let stopping = false;
let wake: (() => void) | undefined;
let exiting = false;

function fatal(what: string): void {
  exitProcess(EXIT_LEASE_THREAD_FAILED, `the lease thread failed (${what}); exiting the process with status ${EXIT_LEASE_THREAD_FAILED}: without it no lease is renewed or watched`);
}

/** An error line on stderr, written synchronously: the main thread may be blocked. */
function say(line: string): void {
  try {
    writeSync(2, `${new Date().toISOString()} ERROR durabo.worker: ${line}\n`);
  } catch {
    // stderr is gone: exit all the same
  }
}

/**
 * Ends the whole process with `code`, whatever the main thread is doing, before `byUs` (monotonic:
 * the local deadline of the lease at stake, by default the exit margin from now). A worker thread
 * can't exit the process itself: it asks the main thread (which exits at once if its event loop is
 * free) and, at the same moment, has the inspector run process.exit there (which interrupts
 * synchronous code, even an Atomics.wait), then waits for either until just before `byUs`. If the
 * process is still there (a loaded machine may not schedule the main thread in time), it says so and
 * kills it with SIGKILL: the deadline holds, the status is lost. This thread blocks until then:
 * nothing else of it may run.
 */
function exitProcess(code: number, line: string, byUs: bigint = monoUs() + marginUs): void {
  if (exiting) return;
  exiting = true;
  say(line);
  const askedUs = monoUs();
  const pause = new Int32Array(new SharedArrayBuffer(4));
  try {
    port?.postMessage({ t: 'exit', code } satisfies FromKeeper);
    try {
      const session = inspector === undefined ? undefined : new inspector.Session();
      session?.connectToMainThread();
      session?.post('Runtime.evaluate', { expression: `process.exit(${code})` });
    } catch {
      // no session: the main thread's own exit, or SIGKILL
    }
    const waitUs = byUs - killSlackUs - monoUs();
    if (waitUs > 0n) Atomics.wait(pause, 0, 0, Number(waitUs) / 1000);
    const now = monoUs();
    say(
      `the process didn't exit with status ${code} within ${(Number(now - askedUs) / 1000).toFixed(0)} ms; ` +
        `killing it with SIGKILL, ${(Number(byUs - now) / 1000).toFixed(0)} ms before its deadline`,
    );
  } finally {
    process.kill(process.pid, 'SIGKILL');
  }
}

process.on('uncaughtException', (err) => fatal(describeThrown(err)));
process.on('unhandledRejection', (err) => fatal(describeThrown(err)));
process.on('exit', () => {
  if (!stopping && !exiting) fatal('it exited without being asked to');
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
      if (lease !== undefined && lease.gen === message.gen && Atomics.load(running, message.slot) !== IDLE) {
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

/** A one-shot timer for the next stuck deadline that falls before the next tick, and when it fires. */
let precise: NodeJS.Timeout | undefined;
let preciseAtUs = 0n;

function watch(): void {
  const now = monoUs();
  let nextUs = 0n;
  for (const lease of held.values()) {
    const since = Atomics.load(renewed, lease.slot);
    const state = current(lease);
    if (state !== undefined && watched(state) && now - since > deadlineUs && transition(words, lease.slot, lease.gen, DEADLINE)) {
      const seconds = (Number(now - since) / 1e6).toFixed(2);
      log('error', `task ${lease.taskId}: lease not renewed for ${seconds} s (2/3 of the lease); aborting its handler`, { taskId: lease.taskId, epoch: lease.epoch });
      post({ t: 'abort', slot: lease.slot, gen: lease.gen, reason: 'deadline' });
    }
    if (Atomics.load(running, lease.slot) !== IDLE) {
      const until = Atomics.load(grace, lease.slot);
      const bodiesAt = Atomics.load(bodies, lease.slot);
      if (now - since >= stuckUs) {
        stuck(lease, `lease not renewed for ${(Number(now - since) / 1e6).toFixed(2)} s and its handler still runs after the abort`, since + leaseUs);
      } else if (until !== 0n && now >= until) {
        stuck(lease, `its handler still runs ${SUSPENSION_GRACE_MS / 1000} s after the engine let go of the lease (a suspension)`, now + marginUs);
      } else if (bodiesAt !== 0n && now >= bodiesAt) {
        stuck(lease, 'a step function still runs after its timeout, past the lease deadline it had then', bodiesAt + marginUs);
      } else {
        for (const at of [since + stuckUs, until, bodiesAt]) if (at > now && (nextUs === 0n || at < nextUs)) nextUs = at;
      }
    }
  }
  for (const slot of zombies) {
    const lease = held.get(slot);
    if (lease === undefined || Atomics.load(running, slot) !== IDLE) continue;
    zombies.delete(slot);
    held.delete(slot);
    post({ t: 'removed', slot, gen: lease.gen });
  }
  // A stuck deadline before the next tick is checked when it comes, not up to a tick late: the exit
  // gets the whole margin.
  if (nextUs !== 0n && nextUs - now < BigInt(WATCH_MS * 1000) && (precise === undefined || nextUs < preciseAtUs)) {
    clearTimeout(precise);
    preciseAtUs = nextUs;
    precise = setTimeout(() => {
      precise = undefined;
      watch();
    }, Number(nextUs - now) / 1000);
  }
}

const watchdog = setInterval(watch, WATCH_MS);

/**
 * User code still runs at its local lease deadline, after it was aborted or abandoned, or past the
 * grace after a suspension: another worker may run the task at any moment. By default the whole
 * process exits with status 70 (nothing more of it runs, even if it blocks the main thread);
 * `stuckHandler: 'warn'` only says so.
 */
function stuck(lease: Held, why: string, byUs: bigint): void {
  const what = `task ${lease.taskId} (epoch ${lease.epoch}): ${why}`;
  if (init.stuckHandler === 'exit') {
    exitProcess(EXIT_STUCK_HANDLER, `${what}; exiting the process with status ${EXIT_STUCK_HANDLER} (stuckHandler: 'exit') before another worker can take over`, byUs);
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

/** Applies a renew's answers. */
function apply(leases: readonly Held[], rows: ReadonlyArray<{ task_id: string; status: string }>, sentUs: bigint): void {
  const byId = new Map(leases.map((l) => [l.taskId, l]));
  for (const row of rows) {
    const lease = byId.get(String(row.task_id));
    if (lease === undefined) continue;
    const state = current(lease);
    if (state === undefined) continue; // removed meanwhile: nothing of it may be touched
    if (row.status === 'ok') {
      if (renewable(state)) markRenewed(renewed, lease.slot, sentUs);
    } else if (row.status === 'busy') {
      // Another transaction holds the task's row (renew never waits for it): not renewed, nothing
      // changed. The lease is kept and asked for again soon (renewLoop); the local deadline still
      // counts from the last successful renewal.
      if (state === FINISHING) continue; // the final call's own answer decides
      log('info', `the lease of task ${lease.taskId} is busy (another transaction holds its row); renewing it again`, { taskId: lease.taskId, epoch: lease.epoch });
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

/**
 * Renewed only for work that may go on: not while only aborted code or abandoned step functions run
 * (the main thread's word), nor while the handler runs after a cancellation or a stop it may not
 * have seen yet. With no user code running, the worker's own calls keep it renewed.
 */
function forWork(slot: number, state: number): boolean {
  const what = Atomics.load(running, slot);
  if (what === ABANDONED) return false;
  return what === IDLE || state === ACTIVE || state === FINISHING;
}

async function renewLoop(): Promise<void> {
  let nextUs = monoUs();
  let failures = 0;
  while (!stopping) {
    await pause(Number(nextUs - monoUs()) / 1000);
    if (stopping) break;
    const now = monoUs();
    const leases: Held[] = [];
    let soonestUs: bigint | undefined;
    for (const lease of held.values()) {
      const state = current(lease);
      if (state === undefined || !renewable(state) || !forWork(lease.slot, state)) continue;
      const since = Atomics.load(renewed, lease.slot);
      const dueUs = since + intervalUs;
      if (soonestUs === undefined || dueUs < soonestUs) soonestUs = dueUs;
      if (now - since >= intervalUs / 2n) leases.push(lease);
    }
    try {
      // Open the connection at first sight, but send a batch only when a lease is due.
      // A premature renewal can race a short task's own completion or move its expiry.
      if (soonestUs === undefined || soonestUs > now) {
        nextUs = now + 200_000n; // notice new claims even with a long lease
        if (soonestUs !== undefined) {
          if (soonestUs < nextUs) nextUs = soonestUs;
          if (client === undefined) await connection();
        }
        continue;
      }
      const { rows, sentUs } = await renew(leases);
      if (failures > 0) {
        log('warn', `lease renewal recovered after ${failures} failed attempts`);
        failures = 0;
      }
      apply(leases, rows, sentUs);
      // Busy rows keep their old send time. Recheck them soon, along with staggered claims.
      nextUs = sentUs + retryUs;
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
clearTimeout(precise);
const last = client;
client = undefined;
if (last !== undefined) destroy(last);
post({ t: 'stopped' });
port.close();
