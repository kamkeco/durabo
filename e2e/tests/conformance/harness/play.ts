// Plays one scenario against one runner: sets up queues and the virtual clock, starts runner
// processes behind the recording proxy (and a fault proxy each), follows the script, then reads
// the database and the wire record into the scenario's normalized history and trace and checks
// the scenario's own expectations. Golden comparison is in golden.ts.

import type pg from 'pg';

import type { FaultProxy, Network, Processes, TestDb, VirtualClock } from '../../../fixtures/index.ts';
import { overBothPlaces, testViews } from '../../../support/invariants.ts';
import { timestampText } from '../runners/protocol.ts';
import { loadSignatures } from './calls.ts';
import { type HoldPolicy, RunnerProcess, type RunnerEvent } from './driver.ts';
import { attemptRewrites, type Effect, installTransitionLog, readHistory } from './history.ts';
import { auditLogs, type LogRecord, logRecords } from './logs.ts';
import { canonical, fromPlain, isObject, type Json, type JsonObject, Num, obj, summarizeLong, toPlain } from './json.ts';
import { flatInstructions, handlerKey, missingApis, type Route, type RunnerSpec, type Scenario, unroutedApis } from './scenario.ts';
import { auditCalls, buildTraces, ENGINE_ERROR_TYPES, toldLost } from './trace.ts';
import { RecordingProxy } from './wire.ts';
import { POOLER_URL } from "../../../fixtures/db.ts";

export interface PlayFixtures {
  db: TestDb;
  procs: Processes;
  network: Network;
  clock: VirtualClock;
}

export interface PlayOptions {
  runner: RunnerSpec;
  /** Extra arguments for the runner's command (the broken runners take their defect here). */
  args?: string[];
  /** Default deadline of each await in the script. */
  awaitTimeoutMs?: number;
  /**
   * The longest any one wait may take, whatever the scenario's own `timeout_ms` says: for a broken
   * runner that never does what a long wait waits for.
   */
  waitCapMs?: number;
  /** How the runner reaches the server (scenario.ts, Route): this run's (currentRoute) unless a test of the rule says otherwise. */
  route?: Route;
}

export interface PlayResult {
  /** Every problem, one line each: `safety`, then `settled`'s, then `expectations`. Empty when the scenario passed. */
  problems: string[];
  /**
   * What no known discrepancy may forgive (runners.json, "known"; review B2): a failed script step,
   * a runner that didn't end its attempts or stop, and every finding of the safety audits (calls,
   * events, logs, state predicates, attempt rewrites, stray tasks, traffic the proxy can't record).
   */
  safety: string[];
  /** The scenario's own expectations against `actual` (checkExpectations), which known.ts checks again on the history it corrected. */
  expectations: string[];
  /**
   * Each `await_state` for a final state that found its task in a state it doesn't leave by itself:
   * another final state, or `scheduled` once the wait's deadline passed (the virtual clock never
   * brings a retry due). The script went on, and the difference is the history's (a known entry's
   * `state`).
   */
  settled: Settled[];
  /** The normalized history and trace of every task: what goldens hold. */
  actual: JsonObject;
  /** Every runner's events, for failure messages. */
  events: Map<string, RunnerEvent[]>;
  /** Every runner's output as it kept it (stdout and stderr), by label: a mutation control reads it. */
  output: Map<string, string>;
  /** Every record the runners' SDKs logged (their `log` events), as the log audit read them. */
  logs: LogRecord[];
}

/** States a task leaves only by a script's own action (resume_task): an await for another one is over. */
const SETTLED = new Set(['succeeded', 'failed', 'cancelled', 'quarantined']);

/**
 * A script step that met another outcome than the scenario's, which the script can go on from: an
 * `await_state` whose task is settled elsewhere (`what` absent: the history's `state`), or an
 * `enqueue` refused with another error than expected (`what: "rejected"`, no task made either way).
 */
export interface Settled {
  task: string;
  want: string;
  got: string;
  what?: 'state' | 'rejected';
  line?: string;
}

/** A settled script step as a problem line. */
export function settledLine(s: Settled): string {
  return s.line ?? `task ${s.task} is ${s.got}, not ${s.want}, and stays so unless the script acts`;
}

/** Scenario values in the tagged encoding, as the JSON an exact codec writes. */
export function untag(value: Json): Json {
  if (Array.isArray(value)) return value.map(untag);
  if (!isObject(value)) return value;
  const keys = Object.keys(value);
  if (keys.length === 1 && keys[0]!.startsWith('$')) {
    const inner = value[keys[0]!]!;
    switch (keys[0]) {
      case '$int': case '$float': return new Num(String(inner));
      case '$timestamp': return timestampText(inner, '$timestamp');
      case '$object': return inner;
      default: return null;
    }
  }
  const out: JsonObject = Object.create(null) as JsonObject;
  for (const [k, v] of Object.entries(value)) {
    if (isObject(v) && Object.keys(v).length === 1 && '$absent' in v) continue;
    out[k] = untag(v);
  }
  return out;
}

function num(value: Json | undefined): number | undefined {
  return value instanceof Num ? Number(value.text) : undefined;
}

/** The handler instructions of a task by alias, children (`t1/c1`) by their parents' spawns. */
export function handlerOf(scenario: Scenario, alias: string): Json[] | undefined {
  const task = scenario.tasks[alias];
  if (task !== undefined) return scenario.handlers[handlerKey(task.task, task.options)]; // E11: job@2 for version 2
  const cut = alias.lastIndexOf('/');
  if (cut < 0) return undefined;
  const spawn = flatInstructions(handlerOf(scenario, alias.slice(0, cut)) ?? []).find((i) => i.op === 'spawn' && (i.name ?? i.task) === alias.slice(cut + 1));
  return spawn !== undefined && typeof spawn.task === 'string' ? scenario.handlers[handlerKey(spawn.task, spawn.options)] : undefined;
}

/** What a `step` instruction declares its catch receives (`"caught": {...}`), or undefined (`true`, or no catch). */
export function declaredCatch(scenario: Scenario, alias: string, op: number): JsonObject | undefined {
  const ins = handlerOf(scenario, alias)?.[op];
  return isObject(ins ?? null) && isObject((ins as JsonObject).caught ?? null) ? ((ins as JsonObject).caught as JsonObject) : undefined;
}

/**
 * How long each live runner must send nothing but its polling, after its last attempt ended, before
 * the script's end stops it (review 3 N2): longer than the review's complete sent 1,000 ms after
 * handler_done, so such a call reaches the record instead of dying with the runner.
 */
export const QUIET_MS = 1_500;
/** A runner's polling: claims, lease renewals and ticks, and E07's listener's calls, which it sends however idle it is. */
const POLLING_CALL = /ripresa_v1"?\s*\.\s*"?(claim|renew|tick|wake_arm|wake_check|wake_release|wake_handover|ping_listener)\b/i;

/**
 * T22: each state has its predicate (the specification's S1 to S6, docs/spec/invariants.md, and the
 * attempts of state-machine section 7). Rows returned are violations.
 */
const STATE_PREDICATES = `
  select 'finished_at is set exactly when the task is terminal' as rule, t.id from ripresa.tasks as t
    where (t.state in ('succeeded', 'failed', 'cancelled')) <> (t.finished_at is not null)
  union all
  select 'no cancellation is pending on a task that can still be promoted, claimed or woken', t.id from ripresa.tasks as t
    where t.cancel_requested and t.state in ('scheduled', 'ready', 'held', 'waiting')
  union all
  select 'a lease token and a worker are set exactly when the task is running', t.id from ripresa.tasks as t
    where (t.state = 'running') <> (t.lease_token is not null) or (t.state = 'running') <> (t.worker_id is not null)
  union all
  select 'a lease row exists exactly when the task is running', t.id from ripresa.tasks as t
    where (t.state = 'running') <> exists (select 1 from ripresa.leases as l where l.task_id = t.id)
  union all
  select 'a failed or quarantined task has an error', t.id from ripresa.tasks as t
    where t.state in ('failed', 'quarantined') and t.error is null
  union all
  select 'only a succeeded task has a result', t.id from ripresa.tasks as t where t.result is not null and t.state <> 'succeeded'
  union all
  select 'a running attempt at the current epoch exists exactly when the task is running', t.id from ripresa.tasks as t
    where (t.state = 'running') <> exists (
      select 1 from ripresa.attempts as a where a.task_id = t.id and a.outcome = 'running' and a.epoch = t.epoch)
  union all
  select 'attempts are numbered 1..epoch, one per claim', t.id from ripresa.tasks as t
    where (select count(*) from ripresa.attempts as a where a.task_id = t.id) <> t.epoch
       or exists (select 1 from ripresa.attempts as a where a.task_id = t.id and (a.epoch < 1 or a.epoch > t.epoch))
  union all
  select 'an attempt has ended exactly when its outcome is final', a.task_id from ripresa.attempts as a
    where (a.outcome = 'running') = (a.ended_at is not null)`;

export async function play(scenario: Scenario, fx: PlayFixtures, options: PlayOptions): Promise<PlayResult> {
  const { db, procs, network, clock } = fx;
  // Release gate 4 counts the APIs an SDK ships (STATUS): a scenario needing one the runner's SDK
  // doesn't ship (runners.json `ships`) is outside its suite, so the runner is never asked to play it.
  const outside = missingApis(options.runner, scenario);
  if (outside.length > 0) {
    throw new Error(`${scenario.id} needs the ${outside.join(', ')} API, which runner ${options.runner.name}'s SDK doesn't ship (runners.json): outside its suite, not played`);
  }
  // The same rule for the route (scenario.ts, unroutedApis): an API that needs a session of its own
  // is outside every runner's suite in a run behind a transaction pooler.
  const unrouted = unroutedApis(scenario, options.route);
  if (unrouted.length > 0) {
    throw new Error(`${scenario.id} needs the ${unrouted.join(', ')} API, which needs a session of its own, and this run reaches the server through a transaction pooler (core contract, "Poll-only mode"): outside runner ${options.runner.name}'s suite here, not played`);
  }
  const awaitMs = options.awaitTimeoutMs ?? 30_000;
  const waitMs = (a: JsonObject): number => Math.min(num(a.timeout_ms) ?? awaitMs, options.waitCapMs ?? Number.POSITIVE_INFINITY);
  const problems: string[] = []; // the safety list (PlayResult.safety)
  const settled: PlayResult['settled'] = [];
  const ids = new Map<string, string>(); // alias → task id
  const aliases = new Map<string, string>(); // task id → alias
  const runners = new Map<string, { runner: RunnerProcess; proxy: FaultProxy }>();
  let locker: pg.Client | undefined; // a suite session holding a task's row lock (lock_task)
  let heads: { locker: pg.Client; ids: string[] } | undefined; // the suite's locked heads (lock_heads)
  const events = new Map<string, RunnerEvent[]>();

  const session: pg.Client = await clock.session();
  // E17's history layout: a finished task and its history have left ripresa.tasks and the members,
  // so the suite's reads of them go through the test views over both places.
  const views = await testViews(session);
  const both = (sql: string): string => overBothPlaces(sql, views);
  await installTransitionLog(session);
  let now = await clock.set(scenario.clock);
  const target = new URL(db.url);
  // Behind a transaction pooler (RIPRESA_TEST_POOLER_URL), each cycle carries the clock (wire.ts).
  const recording = new RecordingProxy({ host: target.hostname, port: Number(target.port || 5432) }, { pooled: POOLER_URL !== undefined });
  await recording.start();
  await recording.setClock(now);
  const signatures = await loadSignatures(session);
  for (const [name, queue] of Object.entries(scenario.queues)) {
    // E06's per-task bounds are ripresa.queues columns until put_queue takes them as options
    // (contract, "Waits, mailboxes and child workflows (E06)", Bounds): the suite sets them itself.
    const { max_task_messages: messages, max_task_children: children, ...options } = queue;
    await session.query('select * from ripresa_v1.put_queue($1, $2::jsonb)', [name, canonical(untag(obj(Object.entries(options))))]);
    if (messages !== undefined || children !== undefined) {
      await session.query('update ripresa.queues set max_task_messages = coalesce($2, max_task_messages), max_task_children = coalesce($3, max_task_children) where name = $1',
        [name, num(messages) ?? null, num(children) ?? null]);
    }
  }

  // Kill points the script waits for, in script order. A reported kill point is held by the first
  // unclaimed one it matches; every other kill point is answered at once, and so is every kill
  // point once the script is over.
  const armed = scenario.script.flatMap((action, index) => (action.do === 'await_kill_point' ? [{ index, action, event: undefined as RunnerEvent | undefined }] : []));
  let over = false;
  const policy: HoldPolicy = (runner, event) => {
    if (over) return 'continue';
    for (const slot of armed) {
      const a = slot.action;
      if (slot.event !== undefined || (a.runner !== undefined && a.runner !== runner.label) || a.point !== event.point) continue;
      if (num(a.op) !== undefined && num(a.op) !== event.op) continue;
      if (num(a.attempt) !== undefined && num(a.attempt) !== event.attempt) continue;
      if (typeof a.name === 'string' && a.name !== event.name) continue; // a member of a group (one op)
      if (typeof a.task === 'string') {
        const alias = aliases.get(event.task_id ?? '');
        if (alias === undefined) return 'undecided';
        if (alias !== a.task) continue;
      }
      slot.event = event;
      return 'hold';
    }
    return 'continue';
  };
  const learn = (alias: string, id: string): void => {
    ids.set(alias, id);
    aliases.set(id, alias);
    for (const { runner } of runners.values()) runner.redecide();
  };
  const runnerFor = (label: Json | undefined): RunnerProcess => {
    const found = typeof label === 'string' ? runners.get(label) : runners.values().next().value;
    if (found === undefined) throw new Error(`no runner ${typeof label === 'string' ? label : ''} started`);
    return found.runner;
  };
  // A child a runner spawned is `<parent>/<spawn name>` (normalization.md, rule 1), learned from its
  // parent's spawn checkpoint, grandchildren too; a script can wait `withinMs` for it to exist.
  const learnChildren = async (): Promise<void> => {
    for (let more = true; more;) {
      more = false;
      const { rows } = await session.query<{ parent: string; name: string; child: string | null }>(
        both("select c.task_id::text as parent, c.name, c.value ->> 'task_id' as child from ripresa.checkpoints as c where c.kind = 'spawn' and c.task_id = any($1::uuid[]) order by c.task_id, c.seq"),
        [[...aliases.keys()]]);
      for (const r of rows) {
        if (r.child === null || aliases.has(r.child) || !aliases.has(r.parent)) continue;
        learn(`${aliases.get(r.parent)}/${r.name}`, r.child);
        more = true;
      }
    }
  };
  const taskId = async (alias: Json | undefined, withinMs = 0): Promise<string> => {
    const deadline = Date.now() + withinMs;
    for (;;) {
      const id = ids.get(String(alias));
      if (id !== undefined) return id;
      const child = String(alias).includes('/');
      if (child) await learnChildren();
      if (ids.has(String(alias))) continue;
      if (Date.now() >= deadline) throw new Error(`task ${String(alias)} was not enqueued${child ? ', and no spawn checkpoint names it' : ''}`);
      await new Promise((r) => setTimeout(r, 50));
    }
  };
  const stateOf = async (id: string): Promise<string> => {
    const { rows } = await session.query<{ state: string }>(both('select state from ripresa.tasks where id = $1'), [id]);
    return rows[0]?.state ?? 'deleted';
  };
  /** A graceful stop: `stopped`, then exit code 0 (runner-protocol.md, "Commands"). */
  const stopGracefully = async (runner: RunnerProcess): Promise<void> => {
    const reply = await runner.request({ type: 'stop' }, awaitMs);
    if (reply.event !== 'stopped') throw new Error(`the runner answered ${JSON.stringify(reply)}, not stopped`);
    const exit = await runner.proc.waitForExit({ timeoutMs: awaitMs });
    if (exit.code !== 0) throw new Error(`the runner exited with ${JSON.stringify(exit)}, not code 0`);
  };
  /**
   * The attempts `runner` started that it hasn't reported handler_done for: every task a claim it
   * sent answered with (unless the script withheld that reply), and every attempt its events name.
   */
  const unended = (runner: RunnerProcess): string[] => {
    const app = `conformance-${runner.label}`;
    const started = new Set<string>();
    for (const call of recording.calls) {
      const result = call.results.at(-1);
      if (call.app !== app || !call.done || call.replyLost === true || call.error !== undefined || call.rolledBack === true || result === undefined) continue;
      if (!/ripresa_v1"?\s*\.\s*"?claim\b/i.test(call.sql)) continue;
      const [id, epoch] = ['task_id', 'epoch'].map((c) => result.columns.indexOf(c)) as [number, number];
      // A row with no task_id reports heads the claim couldn't take (STATUS: a claim reports work it couldn't take).
      if (id >= 0 && epoch >= 0) for (const row of result.rows) if (row[id] !== null) started.add(`${row[id]}@${row[epoch]}`);
    }
    for (const e of runner.events) if (e.task_id !== undefined && e.attempt !== undefined) started.add(`${e.task_id}@${e.attempt}`);
    for (const e of runner.events) if (e.event === 'handler_done') started.delete(`${e.task_id}@${e.attempt}`);
    return [...started];
  };
  /**
   * The latest sign of life from `live` runners that isn't polling: an attempt's handler_done
   * reaching the suite, or a call other than a claim or a renewal reaching the proxy.
   */
  const lastActivity = (live: readonly RunnerProcess[]): number => {
    let at = 0;
    for (const runner of live) {
      runner.events.forEach((e, i) => {
        if (e.event === 'handler_done') at = Math.max(at, runner.arrivals[i] ?? 0);
      });
      const app = `conformance-${runner.label}`;
      for (const call of recording.calls) if (call.app === app && !POLLING_CALL.test(call.sql)) at = Math.max(at, call.sentAt ?? 0);
    }
    return at;
  };
  /**
   * The script is over (review N1): the suite lets go of everything it held (a paused runner, held
   * calls, kill points) and waits, as long as an await, until each live runner has reported
   * handler_done for every attempt it started and then kept QUIET_MS without a call but its
   * polling (review 3 N2), then stops it gracefully and waits for it to exit. Whatever a runner
   * sends late, such as a second complete a second after it reported handler_done, is then in the
   * record the audit reads, instead of lost because the stop made the runner exit first. Returns
   * what went wrong.
   */
  const settle = async (): Promise<string[]> => {
    over = true;
    const live = [...runners.values()].map(({ runner }) => runner).filter((runner) => runner.proc.running);
    for (const runner of live) {
      if (runner.proc.paused) runner.proc.resume();
      recording.releaseCalls(`conformance-${runner.label}`);
      runner.redecide();
      runner.continueAll();
    }
    const deadline = Date.now() + awaitMs;
    while (Date.now() < deadline) {
      const open = live.some((runner) => unended(runner).length > 0);
      if (!open && Date.now() - lastActivity(live) >= QUIET_MS) break;
      await new Promise((r) => setTimeout(r, 20));
    }
    const out: string[] = [];
    for (const runner of live) {
      const open = unended(runner);
      for (const key of open) {
        const [id, epoch] = key.split('@') as [string, string];
        out.push(`runner ${runner.label} never reported handler_done for ${aliases.get(id) ?? id} attempt ${epoch} within ${awaitMs} ms of the script's end; `
          + 'a runner reports it for every attempt it starts, once it will send nothing more for it (runner-protocol.md, "Events")');
      }
      if (open.length > 0) continue; // a stop would release its task: it is killed instead
      await stopGracefully(runner).catch((error: Error) => out.push(`runner ${runner.label} didn't stop gracefully at the script's end: ${error.message}`));
    }
    return out;
  };

  const actions: Record<string, (a: JsonObject) => Promise<void>> = {
    start: async (a) => {
      const label = String(a.runner ?? 'A');
      const worker = { ...scenario.worker, ...(isObject(a.worker ?? null) ? (toPlain(a.worker!) as object) : {}) };
      // E07 (T26): a runner with wake-ups on gets a fault proxy that reads the protocol, so the script
      // can drop its notifications (drop_notifications); it shapes nothing until then.
      const notifications = (worker as { wake_ups?: boolean }).wake_ups === true ? { notifications: {} } : {};
      const proxy = await network.proxy({ name: `runner-${label}`, url: recording.route(db.url), ...notifications });
      const url = new URL(proxy.url);
      url.searchParams.set('application_name', `conformance-${label}`);
      const runner = await RunnerProcess.start({
        procs, label, spec: options.runner, policy, ...(options.args ? { args: options.args } : {}),
        start: {
          protocol: 1, database_url: url.toString(), worker, handlers: toPlain(obj(Object.entries(scenario.handlers))),
          // The unit of the SDK duration API the scenario is for: the reference runner emulates it.
          duration_unit: scenario.durationUnit ?? options.runner.duration_unit ?? 'ms',
        },
      });
      runners.set(label, { runner, proxy });
      events.set(label, runner.events);
      const missing = [...new Set(Object.values(scenario.handlers).flatMap(flatInstructions).map((i) => String(i.op)))].filter((op) => !runner.supports.includes(op));
      if (missing.length > 0) throw new Error(`runner ${options.runner.name} doesn't support ${missing.join(', ')}`);
      // An API runners.json says the SDK ships, the runner reports in `supports` too: declaring it
      // means playing its scenarios, and passing them.
      const unreported = scenario.needs.filter((api) => !runner.supports.includes(api));
      if (unreported.length > 0) throw new Error(`runner ${options.runner.name} ships the ${unreported.join(', ')} API (runners.json), but its ready event doesn't report it in supports`);
    },
    stop: async (a) => {
      await stopGracefully(runnerFor(a.runner)).catch((error: Error) => {
        throw new Error(`stop: ${error.message}`);
      });
    },
    kill: async (a) => runnerFor(a.runner).kill(),
    pause: async (a) => runnerFor(a.runner).proc.pause(),
    resume: async (a) => runnerFor(a.runner).proc.resume(),
    // Round 10, item 4: an exit the script expects, such as status 70 from a handler stuck past its
    // local lease deadline (contract section 6, item 8). The runner is gone: the script's end skips
    // it, as it does every runner no longer running, so no handler_done is asked of it.
    await_exit: async (a) => {
      const runner = runnerFor(a.runner);
      const exit = await runner.proc.waitForExit({ timeoutMs: waitMs(a) });
      if (exit.code !== num(a.code)) throw new Error(`runner ${runner.label} exited with ${JSON.stringify(exit)}, not code ${String(num(a.code))}`);
    },
    // Round 10, item 4: time on the suite's own clock while the database clock stands still, for what
    // a runner measures on its own (a claim reply held past half the lease).
    wait_real_time: async (a) => {
      await new Promise((r) => setTimeout(r, num(a.ms) ?? 0));
    },
    network: async (a) => {
      const proxy = runners.get(String(a.runner ?? 'A'))?.proxy;
      if (proxy === undefined) throw new Error(`no runner ${String(a.runner)}`);
      if (a.mode === 'blackhole') proxy.blackhole();
      else if (a.mode === 'reset') proxy.reset();
      else proxy.pass();
    },
    // E07 (T26): from now on every notification on a wake channel (wake-ups and handovers) is
    // dropped on its way to the runner; health pings pass. await_dropped waits until some were.
    drop_notifications: async (a) => {
      const proxy = runners.get(String(a.runner ?? 'A'))?.proxy;
      if (proxy === undefined) throw new Error(`no runner ${String(a.runner)}`);
      proxy.setNotificationFaults({ drop: 1, channels: /^ripresa_wake_/ });
    },
    await_dropped: async (a) => {
      const proxy = runners.get(String(a.runner ?? 'A'))?.proxy;
      if (proxy === undefined) throw new Error(`no runner ${String(a.runner)}`);
      const count = num(a.count) ?? 1;
      const deadline = Date.now() + waitMs(a);
      while (proxy.notificationStats.dropped < count) {
        if (Date.now() > deadline) throw new Error(`runner ${String(a.runner ?? 'A')}'s proxy dropped ${proxy.notificationStats.dropped} wake notification(s) within ${waitMs(a)} ms, not ${count}`);
        await new Promise((r) => setTimeout(r, 25));
      }
    },
    enqueue: async (a) => {
      const alias = String(a.task);
      const task = scenario.tasks[alias]!;
      const expect = isObject(a.expect ?? null) ? (a.expect as JsonObject) : {};
      let reply: RunnerEvent;
      if (a.via === 'suite') {
        // The suite's own producer call; with rollback, in a transaction that is then rolled back.
        if (a.rollback === true) await session.query('begin');
        const { rows } = await session.query<{ task_id: string; created: boolean }>(
          'select task_id, created from ripresa_v1.enqueue($1, $2, $3::jsonb, $4::jsonb)',
          [task.queue, task.task, canonical(untag(task.payload)), canonical(untag(task.options ?? {}))]);
        if (a.rollback === true) await session.query('rollback');
        reply = { event: 'enqueued', task_id: rows[0]!.task_id, created: rows[0]!.created };
      } else {
        reply = await runnerFor(a.via).request({
          type: 'enqueue', queue: task.queue, task: task.task, payload: toPlain(task.payload), ...(task.options === null ? {} : { options: toPlain(task.options) }),
          ...(typeof a.transaction === 'string' ? { transaction: a.transaction } : {}),
        }, awaitMs);
      }
      if (expect.rejected !== undefined) {
        const said = `enqueue ${alias}: expected a ${String(expect.rejected)} rejection, got ${JSON.stringify(reply)}`;
        // Refused with another error: no task either way, so the script goes on (a known entry's `rejected`).
        if (reply.event === 'rejected' && reply.error !== expect.rejected) {
          settled.push({ task: alias, want: String(expect.rejected), got: String(reply.error), what: 'rejected', line: said });
          return;
        }
        if (reply.event !== 'rejected') throw new Error(said);
        return;
      }
      if (reply.event !== 'enqueued') throw new Error(`enqueue ${alias}: ${JSON.stringify(reply)}`);
      const created = expect.created === undefined ? true : expect.created === true;
      if (reply.created !== created) throw new Error(`enqueue ${alias}: created is ${String(reply.created)}, expected ${String(created)}`);
      if (typeof expect.same_as === 'string' && reply.task_id !== ids.get(expect.same_as)) {
        throw new Error(`enqueue ${alias}: got another task than ${expect.same_as}`);
      }
      if (aliases.has(String(reply.task_id))) ids.set(alias, String(reply.task_id)); // the same task again
      else learn(alias, String(reply.task_id));
    },
    cancel: async (a) => {
      const id = await taskId(a.task);
      let status: string;
      if (a.via === 'suite') status = (await session.query<{ s: string }>('select ripresa_v1.cancel($1) as s', [id])).rows[0]!.s;
      else status = String((await runnerFor(a.via).request({ type: 'cancel', task_id: id }, awaitMs)).status);
      if (typeof a.expect === 'string' && status !== a.expect) throw new Error(`cancel ${String(a.task)}: ${status}, expected ${a.expect}`);
    },
    // S3: `count` ready tasks of (queue, handler) the suite enqueues itself, ahead of the script's,
    // then holds locked (FOR UPDATE, as a claim in flight does) in a transaction of its own, so a
    // claim meets `count` heads it can't take: at 100, the give-up row (contract section 7).
    // unlock_heads cancels them in that transaction and commits, so nothing ever claims them. They
    // are the suite's: in no history, and named head-1... for the stray-task check.
    lock_heads: async (a) => {
      if (heads !== undefined) throw new Error('lock_heads: heads are locked already');
      const n = num(a.count) ?? 100;
      const { rows } = await session.query<{ id: string }>(
        "select (ripresa_v1.enqueue($1, $2, 'null'::jsonb, '{}'::jsonb)).task_id as id from generate_series(1, $3)", [String(a.queue), String(a.handler), n]);
      rows.forEach(({ id }, k) => {
        aliases.set(id, `head-${k + 1}`);
      });
      heads = { locker: await clock.session(), ids: rows.map((r) => r.id) };
      await heads.locker.query('begin');
      const locked = await heads.locker.query('select id from ripresa.tasks where id = any($1::uuid[]) for update', [heads.ids]);
      if (locked.rowCount !== n) throw new Error(`lock_heads: locked ${locked.rowCount} of ${n} heads`);
    },
    unlock_heads: async () => {
      if (heads === undefined) throw new Error('unlock_heads: no heads are locked');
      for (const id of heads.ids) await heads.locker.query('select ripresa_v1.cancel($1)', [id]);
      await heads.locker.query('commit');
      heads = undefined;
    },
    // E11's drains (contract, "Versions and drains"), as an administrator makes them: the suite's own
    // session, at READ COMMITTED, outside any transaction.
    drain: async (a) => {
      const { rows } = await session.query<{ s: string }>('select ripresa_v1.drain_version($1, $2, $3) as s', [String(a.queue), String(a.handler), num(a.version)]);
      const want = typeof a.expect === 'string' ? a.expect : 'draining';
      if (rows[0]!.s !== want) throw new Error(`drain ${String(a.queue)}/${String(a.handler)}@${String(num(a.version))}: ${rows[0]!.s}, expected ${want}`);
    },
    undrain: async (a) => {
      const { rows } = await session.query<{ s: string }>('select ripresa_v1.undrain_version($1, $2, $3) as s', [String(a.queue), String(a.handler), num(a.version)]);
      const want = typeof a.expect === 'string' ? a.expect : 'undrained';
      if (rows[0]!.s !== want) throw new Error(`undrain ${String(a.queue)}/${String(a.handler)}@${String(num(a.version))}: ${rows[0]!.s}, expected ${want}`);
    },
    // Until drain_status reports the state; 40001 (the drain redone meanwhile) is asked again.
    await_drain: async (a) => {
      const deadline = Date.now() + waitMs(a);
      let state = '';
      for (;;) {
        try {
          const { rows } = await session.query<{ s: { state: string } }>('select ripresa_v1.drain_status($1, $2, $3) as s', [String(a.queue), String(a.handler), num(a.version)]);
          state = rows[0]!.s.state;
        } catch (error) {
          if ((error as { code?: string }).code !== '40001') throw error;
        }
        if (state === a.state) return;
        if (Date.now() > deadline) throw new Error(`drain ${String(a.queue)}/${String(a.handler)}@${String(num(a.version))} is ${state}, not ${String(a.state)}, after ${waitMs(a)} ms`);
        await new Promise((r) => setTimeout(r, 25));
      }
    },
    resume_task: async (a) => {
      const { rows } = await session.query<{ s: string }>('select ripresa_v1.resume($1) as s', [await taskId(a.task)]);
      if (rows[0]!.s !== 'resumed') throw new Error(`resume ${String(a.task)}: ${rows[0]!.s}`);
    },
    await_kill_point: async (a) => {
      const slot = armed.find((s) => s.action === a)!;
      const runner = runnerFor(a.runner);
      await runner.waitFor(() => slot.event !== undefined, waitMs(a), `kill point ${String(a.point)} of ${String(a.task ?? 'any task')}`);
    },
    continue: async (a) => runnerFor(a.runner).continueAll(),
    await_state: async (a) => {
      const id = await taskId(a.task, waitMs(a));
      const deadline = Date.now() + (waitMs(a));
      let state = await stateOf(id);
      const over = (): boolean => SETTLED.has(String(a.state)) && SETTLED.has(state); // settled elsewhere
      while (state !== a.state && !over() && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 25));
        state = await stateOf(id);
      }
      if (state !== a.state && (over() || (SETTLED.has(String(a.state)) && state === 'scheduled'))) {
        settled.push({ task: String(a.task), want: String(a.state), got: state });
        return;
      }
      if (state !== a.state) throw new Error(`task ${String(a.task)} is ${state}, not ${String(a.state)}, after ${waitMs(a)} ms`);
    },
    await_handler: async (a) => {
      const id = await taskId(a.task, waitMs(a));
      await runnerFor(a.runner).waitFor((e) => e.event === 'handler_done' && e.task_id === id
        && (a.outcome === undefined || e.outcome === a.outcome) && (num(a.attempt) === undefined || e.attempt === num(a.attempt)),
      waitMs(a), `handler of ${String(a.task)} ending ${String(a.outcome ?? '')}`);
    },
    // A message to a task (E06): through a runner's producer API, or the suite's own call.
    send: async (a) => {
      const target = typeof a.task === 'string' ? { task_id: await taskId(a.task) } : toPlain(a.target ?? null);
      const payload = a.message ?? null;
      let reply: RunnerEvent;
      if (a.via === 'suite') {
        try {
          const { rows } = await session.query<{ status: string; task_id: string | null }>('select status, task_id from ripresa_v1.send($1::jsonb, $2, $3::jsonb)',
            [JSON.stringify(target), String(a.topic), canonical(untag(payload))]);
          reply = { event: 'sent', delivery: rows[0]!.status };
        } catch (error) {
          if ((error as { code?: string }).code !== 'RP003') throw error;
          // The bound the engine names in CONSTRAINT (E06's SDK rule 8), as a runner reads it.
          const constraint = (error as { constraint?: string }).constraint;
          reply = { event: 'rejected', error: 'task_bound', bound: constraint === 'max_task_messages' ? 'messages' : constraint === 'max_task_children' ? 'children' : null };
        }
      } else {
        reply = await runnerFor(a.via).request({ type: 'send', target, topic: String(a.topic), payload: toPlain(payload) }, awaitMs);
      }
      const expect = isObject(a.expect ?? null) ? (a.expect as JsonObject) : {};
      const said = reply.event === 'rejected' ? `rejected ${String(reply.error)} (${String(reply.bound)})` : `${String(reply.event)} ${String(reply.delivery)}`;
      const want = expect.rejected !== undefined ? `rejected ${String(expect.rejected)} (${String(expect.bound)})` : `sent ${String(expect.delivery ?? 'queued')}`;
      if (said !== want) throw new Error(`send to ${String(a.task ?? canonical(a.target ?? null))}: ${said}, expected ${want}`);
    },
    // A clock step returns once every runner connection is on the new time (review F3).
    advance_clock: async (a) => {
      now = await clock.advance(num(a.ms) ?? 0);
      await recording.setClock(now);
    },
    set_clock: async (a) => {
      now = await clock.set(String(a.at));
      await recording.setClock(now);
    },
    lose_reply: async (a) => {
      recording.loseReply(`conformance-${String(a.runner ?? 'A')}`, String(a.call));
    },
    // A deterministic gate on a call the runner makes on its own schedule, such as a renewal (review F6).
    hold_call: async (a) => {
      const app = `conformance-${String(a.runner ?? 'A')}`;
      recording.holdCall(app, String(a.call), a.every === true);
      if (a.wait === false) return; // armed for whenever the call comes
      const deadline = Date.now() + (waitMs(a));
      while (!recording.holding(app)) {
        if (Date.now() > deadline) throw new Error(`runner ${String(a.runner ?? 'A')} made no ${String(a.call)} call to hold within ${waitMs(a)} ms`);
        await new Promise((r) => setTimeout(r, 10));
      }
    },
    // With `call`, only that function's holds (round 10, item 3): a renewal released while the
    // acknowledge_cancel it provokes stays held. Then until the calls it sent on have been answered,
    // so the next clock step can't come while one still runs on the old time (setClock would wait
    // only inFlightMs for it, and then fail the scenario).
    release_call: async (a) => {
      const app = `conformance-${String(a.runner ?? 'A')}`;
      const fn = typeof a.call === 'string' ? a.call : undefined;
      const from = recording.calls.length;
      const released = recording.releaseCalls(app, fn);
      if (fn === undefined || released === 0) return;
      const pattern = new RegExp(`ripresa_v1"?\\s*\\.\\s*"?${fn}\\b`, 'i');
      const deadline = Date.now() + waitMs(a);
      while (recording.calls.slice(from).filter((c) => c.app === app && c.done && pattern.test(c.sql)).length < released) {
        if (Date.now() > deadline) throw new Error(`runner ${String(a.runner ?? 'A')}: the ${released} ${fn} call(s) released weren't answered within ${waitMs(a)} ms`);
        await new Promise((r) => setTimeout(r, 10));
      }
    },
    // Review B3: until the runner was told the attempt's lease is lost (a renewal answered lost for
    // it, or a call of it answered lease_lost), then `after_ms` more on the suite's clock: the
    // moment from which TS-4's grace is over and the SDK may send nothing at all for the attempt.
    await_told: async (a) => {
      const id = await taskId(a.task, waitMs(a));
      const app = `conformance-${String(a.runner ?? 'A')}`;
      const epoch = String(num(a.attempt) ?? 1);
      const deadline = Date.now() + waitMs(a);
      let told: number | undefined;
      while ((told = toldLost(recording.calls, signatures, app, id, epoch)) === undefined) {
        if (Date.now() > deadline) throw new Error(`runner ${String(a.runner ?? 'A')} was not told within ${waitMs(a)} ms that ${String(a.task)}@${epoch} lost its lease`);
        await new Promise((r) => setTimeout(r, 20));
      }
      const rest = told + (num(a.after_ms) ?? 0) - Date.now();
      if (rest > 0) await new Promise((r) => setTimeout(r, rest));
    },
    await_call: async (a) => {
      const from = recording.calls.length;
      const app = `conformance-${String(a.runner ?? 'A')}`;
      const pattern = new RegExp(`ripresa_v1"?\\s*\\.\\s*"?${String(a.call)}\\b`, 'i');
      const deadline = Date.now() + (waitMs(a));
      if (a.blocked === true) {
        // Until the call waits on a lock, such as the task row lock_task holds (review F12).
        const sql = "select 1 from pg_stat_activity where application_name = $1 and wait_event_type = 'Lock' and query ~* $2";
        while ((await session.query(sql, [app, `ripresa_v1"?\\s*\\.\\s*"?${String(a.call)}\\M`])).rows.length === 0) {
          if (Date.now() > deadline) throw new Error(`runner ${String(a.runner ?? 'A')} had no ${String(a.call)} call waiting on a lock within ${waitMs(a)} ms`);
          await new Promise((r) => setTimeout(r, 25));
        }
        return;
      }
      while (!recording.calls.slice(from).some((c) => c.app === app && c.done && pattern.test(c.sql))) {
        if (Date.now() > deadline) throw new Error(`runner ${String(a.runner ?? 'A')} made no ${String(a.call)} call within ${waitMs(a)} ms`);
        await new Promise((r) => setTimeout(r, 25));
      }
    },
    // A stored row the engine would never write (review F10, F12), straight into this test's own
    // database: any CHECK constraint on the column that would refuse it is dropped there first.
    corrupt: async (a) => {
      const id = await taskId(a.task);
      const unchecked = async (table: string, column: string): Promise<void> => {
        const { rows } = await session.query<{ name: string }>(
          "select conname as name from pg_constraint where conrelid = $1::regclass and contype = 'c' and pg_get_constraintdef(oid) ~ $2",
          [table, `\\m${column}\\M`]);
        for (const { name } of rows) await session.query(`alter table ${table} drop constraint "${name.replace(/"/g, '""')}"`);
      };
      if (typeof a.payload === 'string') {
        await unchecked('ripresa.tasks', 'payload');
        await session.query('update ripresa.tasks set payload = $2::jsonb where id = $1', [id, a.payload]);
      }
      // A retry policy tick can't read (T24): only the engine reads it, when a deadline or the reaper ends the attempt.
      if (typeof a.retry === 'string') {
        await unchecked('ripresa.tasks', 'retry');
        await session.query('update ripresa.tasks set retry = $2::jsonb where id = $1', [id, a.retry]);
      }
      if (isObject(a.checkpoint ?? null)) {
        const c = a.checkpoint as JsonObject;
        await unchecked('ripresa.checkpoints', 'value');
        await session.query(`insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
          select t.id, $2, $3, $4, $5::jsonb, t.epoch, ripresa.now() from ripresa.tasks as t where t.id = $1
          on conflict (task_id, seq) do update set value = excluded.value`, [id, num(c.seq), String(c.kind), String(c.name), String(c.value)]);
      }
      // A resolved child wait's recorded row gone: a set of rows its record doesn't fit (E06, rule 7).
      if (isObject(a.delete_wait_result ?? null)) {
        const w = a.delete_wait_result as JsonObject;
        const { rowCount } = await session.query('delete from ripresa.wait_results where task_id = $1 and seq = $2 and idx = $3', [id, num(w.seq), num(w.idx)]);
        if (rowCount !== 1) throw new Error(`corrupt: ${String(a.task)} has no recorded row at seq ${num(w.seq)}, idx ${num(w.idx)}`);
      }
    },
    // Another writer of a task's checkpoint, for a first-write-wins race (review F12): the suite takes
    // the task's row lock in a transaction of its own, writes the checkpoint, and holds the lock
    // until unlock_task commits.
    lock_task: async (a) => {
      if (locker !== undefined) throw new Error('lock_task: a task is locked already');
      const id = await taskId(a.task);
      locker = await clock.session();
      await locker.query('begin');
      await locker.query('select 1 from ripresa.tasks where id = $1 for update', [id]);
      if (isObject(a.checkpoint ?? null)) {
        const c = a.checkpoint as JsonObject;
        await locker.query(`insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
          select t.id, $2, $3, $4, $5::jsonb, t.epoch, ripresa.now() from ripresa.tasks as t where t.id = $1`,
        [id, num(c.seq), String(c.kind), String(c.name), String(c.value)]);
      }
    },
    unlock_task: async () => {
      if (locker === undefined) throw new Error('unlock_task: no task is locked');
      await locker.query('commit');
      locker = undefined;
    },
    // Ticks until every job has done what is due at the script's time. A job's share of one tick is
    // bounded, so again while a job reports more (STATUS, tick jobs); and again while a job was
    // skipped or work is still due now: another session held the job's lock or a row it needs (a
    // runner's own tick or call in flight, or the last statement of a runner just killed). A script
    // must not go on as if the job had run: the clock won't move again by itself.
    tick: async () => {
      const deadline = Date.now() + awaitMs;
      for (;;) {
        const { rows } = await session.query<{ report: Record<string, unknown> | null }>('select report from ripresa_v1.tick()');
        const report = rows[0]?.report ?? {};
        const more = Object.values(report).some((job) => job !== null && typeof job === 'object' && (job as { more?: unknown }).more === true);
        const skipped = Array.isArray(report.skipped) ? report.skipped.map(String) : [];
        // Due now after a whole tick: a row someone else holds. The suite's own lock_task excepted.
        const due = report.due_in_ms === 0 && locker === undefined;
        if (!more && skipped.length === 0 && !due) return;
        if (Date.now() > deadline) {
          throw new Error(`tick: after ${awaitMs} ms, ${skipped.length > 0 ? `job(s) ${skipped.join(', ')} still skipped: another session holds their lock`
            : more ? 'a job still reports more' : 'work is still due now: another session holds a row it needs'}`);
        }
        if (!more) await new Promise((r) => setTimeout(r, 20));
      }
    },
  };

  let failed = false;
  for (const [k, action] of scenario.script.entries()) {
    try {
      await actions[String(action.do)]!(action);
    } catch (error) {
      problems.push(`script step ${k} (${canonical(action)}): ${(error as Error).message}`);
      failed = true;
      break;
    }
  }
  if (locker !== undefined) await locker.query('rollback').catch(() => {});
  if (heads !== undefined) {
    // A script that never unlocked its heads: cancel them, as unlock_heads would, so no runner claims the suite's tasks.
    for (const id of heads.ids) await heads.locker.query('select ripresa_v1.cancel($1)', [id]).catch(() => {});
    await heads.locker.query('commit').catch(() => {});
    if (!failed) problems.push('the script locked heads it never unlocked (unlock_heads)');
  }
  if (!failed) problems.push(...(await settle()));
  // Freeze the record: no runner may write while it is read.
  for (const { runner } of runners.values()) await runner.kill();
  await recording.close();
  if (recording.clockError !== undefined) problems.push(`the proxy could not set the clock: ${recording.clockError}`);
  for (const what of recording.unsupported) problems.push(`the runner sent traffic the recording proxy can't record: ${what}`);

  await learnChildren();
  const effects: Effect[] = [...runners.values()]
    .flatMap(({ runner }) => runner.events.filter((e) => e.event === 'effect'))
    .map((e) => ({ alias: aliases.get(e.task_id ?? '') ?? '?', attempt: e.attempt ?? 0, op: e.op ?? 0, name: e.name ?? '' }))
    .sort((x, y) => x.attempt - y.attempt || x.op - y.op || (x.name < y.name ? -1 : x.name > y.name ? 1 : 0));
  const knownErrors = new Set([...scenario.errorTypes, ...ENGINE_ERROR_TYPES]);
  const traces = buildTraces(recording.calls, { signatures, aliases, knownErrors });
  const tasks: Array<[string, Json]> = [];
  // The script's tasks, then the children their handlers spawned, by alias.
  const children = [...ids.keys()].filter((alias) => alias.includes('/')).sort();
  for (const alias of [...Object.keys(scenario.tasks), ...children]) {
    const owner = aliases.get(ids.get(alias) ?? '');
    if (owner !== undefined && owner !== alias) {
      tasks.push([alias, obj([['same_task_as', owner]])]);
      continue;
    }
    const history = await readHistory(session, ids.get(alias), alias, effects, knownErrors, aliases);
    // Review B4: what each declared catch received, live and on every replay, as the runner saw it,
    // keeping the fields the scenario declares (a message only where the scenario chose it).
    const caught = [...runners.values()]
      .flatMap(({ runner }) => runner.events.filter((e) => e.event === 'caught' && aliases.get(e.task_id ?? '') === alias))
      .flatMap((e) => {
        const declared = declaredCatch(scenario, alias, e.op ?? -1);
        if (declared === undefined) return [];
        const got = isObject(fromPlain(e.error ?? null)) ? (fromPlain(e.error) as JsonObject) : {};
        return [obj([['attempt', new Num(String(e.attempt))], ['op', new Num(String(e.op))], ['name', e.name ?? null],
          ['error', obj(Object.keys(declared).sort().map((k) => [k, got[k] ?? null]))]])];
      })
      .sort((x, y) => Number((x.attempt as Num).text) - Number((y.attempt as Num).text) || Number((x.op as Num).text) - Number((y.op as Num).text));
    if (caught.length > 0) history.caught = caught;
    if (scenario.ignore.trace === undefined) {
      history.producer_calls = traces.get(alias)?.producer ?? [];
      history.worker_calls = traces.get(alias)?.worker ?? [];
    }
    for (const field of Object.keys(scenario.ignore)) delete history[field];
    tasks.push([alias, history]);
  }
  // Long strings summarized (normalization.md, "Values", rule 5): a megabyte value is a length and a hash.
  const actual = summarizeLong(obj([['scenario', scenario.id], ['tasks', obj(tasks)]])) as JsonObject;
  const expectations = checkExpectations(scenario, actual);
  const { rows: violations } = await session.query<{ rule: string; id: string }>(both(STATE_PREDICATES));
  for (const v of violations) problems.push(`state predicate broken (T22): ${v.rule}, task ${aliases.get(v.id) ?? v.id}`);
  problems.push(...(await attemptRewrites(session, aliases)));
  for (const [alias, trace] of traces) {
    if (alias.startsWith('<')) problems.push(`calls the suite could not attribute to a task (${alias}): ${[...trace.producer, ...trace.worker].map(canonical).join('; ')}`);
  }
  // Every row is a task the script enqueued: a refused enqueue must leave none.
  const { rows: stray } = await session.query<{ id: string }>(both('select id from ripresa.tasks'));
  for (const { id } of stray) if (!aliases.has(id)) problems.push(`task ${id} exists, but no enqueue the script made returned it, and no spawn checkpoint names it`);
  for (const [label, list] of events) problems.push(...auditEvents(scenario, label, list, aliases));
  // When each attempt's handler_done reached the suite, by task@epoch as the audit names it (review 3 N2).
  const handlerDone = new Map<string, number>();
  for (const { runner } of runners.values()) {
    runner.events.forEach((e, i) => {
      if (e.event !== 'handler_done' || e.task_id === undefined || e.attempt === undefined) return;
      const key = `${aliases.get(e.task_id) ?? e.task_id}@${e.attempt}`;
      const at = runner.arrivals[i] ?? 0;
      if (at < (handlerDone.get(key) ?? Number.POSITIVE_INFINITY)) handlerDone.set(key, at);
    });
  }
  problems.push(...auditCalls(recording.calls, signatures, aliases, handlerDone));
  // Review B1: every SDK log record, message and fields, before anything is normalized.
  const logs = [...events].flatMap(([label, list]) => logRecords(label, list));
  problems.push(...auditLogs(logs, scenario));
  const output = new Map([...runners].map(([label, { runner }]) => [label, runner.proc.output()]));
  return { problems: [...problems, ...settled.map(settledLine), ...expectations], safety: problems, expectations, settled, actual, events, output, logs };
}

/**
 * What a runner reported, beyond what the script waited for (runner-protocol.md): no fatal error,
 * no aborted handler, no operation accepted that the scenario says must be refused, and for every
 * handler run that reached its last operation, exactly one op_rejected, with the scenario's error,
 * for each refused instruction before it.
 */
function auditEvents(scenario: Scenario, label: string, list: RunnerEvent[], aliases: Map<string, string>): string[] {
  const out: string[] = [];
  const who = (e: RunnerEvent): string => `${aliases.get(String(e.task_id)) ?? String(e.task_id)} attempt ${String(e.attempt)}`;
  const runs = new Map<string, { task: string; attempt: number; rejected: RunnerEvent[]; end?: number }>();
  for (const e of list) {
    if (e.event === 'fatal') out.push(`runner ${label} reported fatal: ${String(e.message)}`);
    if (e.event === 'op_accepted') out.push(`runner ${label} accepted op ${String(e.op)} of ${who(e)}, which the scenario says must be refused`);
    if (e.event === 'handler_done' && e.outcome === 'aborted') out.push(`runner ${label}: the handler of ${who(e)} aborted (the runner itself failed)`);
    if (e.task_id === undefined || e.attempt === undefined) continue;
    const key = `${e.task_id}@${e.attempt}`;
    const run = runs.get(key) ?? { task: e.task_id, attempt: e.attempt, rejected: [] };
    runs.set(key, run);
    if (e.event === 'op_rejected') run.rejected.push(e);
    if (e.event === 'kill_point' && ['before_complete', 'before_sleep', 'before_fail'].includes(String(e.point)) && typeof e.op === 'number') run.end = e.op;
  }
  for (const run of runs.values()) {
    const alias = aliases.get(run.task);
    const handler = alias === undefined || scenario.tasks[alias] === undefined ? undefined : handlerOf(scenario, alias);
    if (handler === undefined) continue;
    const where = (op: unknown): string => `op ${String(op)} of ${alias} attempt ${run.attempt}`;
    for (const e of run.rejected) {
      const ins = handler[Number(e.op)];
      const rejected = isObject(ins ?? null) ? (ins as JsonObject).rejected : undefined;
      if (rejected === undefined) out.push(`runner ${label} refused ${where(e.op)}, which the scenario doesn't refuse`);
      else if (e.error !== rejected) out.push(`runner ${label} refused ${where(e.op)} as ${String(e.error)}, not ${String(rejected)}`);
      // RP003 names its bound (E06's SDK rule 8): children or messages.
      else if (isObject(ins ?? null) && (ins as JsonObject).bound !== undefined && e.bound !== (ins as JsonObject).bound) {
        out.push(`runner ${label} refused ${where(e.op)} at the ${String(e.bound)} bound, not ${String((ins as JsonObject).bound)}`);
      }
    }
    // A run that ended early (a lost lease, a kill) or at a replayed sleep doesn't say which operations it passed.
    if (run.end === undefined) continue;
    handler.forEach((ins, op) => {
      if (op >= run.end! || !isObject(ins) || ins.rejected === undefined) return;
      const n = run.rejected.filter((e) => e.op === op).length;
      if (n !== 1) out.push(`runner ${label} reported ${where(op)} refused ${n} time(s), expected once`);
    });
  }
  return out;
}

/** The scenario's hand-written expectations against the normalized result. */
export function checkExpectations(scenario: Scenario, actual: JsonObject): string[] {
  const out: string[] = [];
  const tasks = actual.tasks as JsonObject;
  for (const [alias, expected] of Object.entries(scenario.expect)) {
    const h = tasks[alias] as JsonObject;
    const say = (what: string, want: Json, got: Json | undefined): void => {
      out.push(`${alias}: ${what} is ${got === undefined ? 'missing' : canonical(got)}, expected ${canonical(want)}`);
    };
    for (const field of ['state', 'result', 'payload', 'failures', 'epoch'] as const) {
      const want = expected[field];
      if (want === undefined) continue;
      const got = h[field];
      if (got === undefined || canonical(summarizeLong(untag(want))) !== canonical(got)) say(field, summarizeLong(untag(want)), got);
    }
    if (isObject(expected.error ?? null)) {
      const got = isObject(h.error ?? null) ? (h.error as JsonObject) : {};
      for (const [k, v] of Object.entries(expected.error as JsonObject)) if (canonical(v) !== canonical(got[k] ?? null)) say(`error.${k}`, v, got[k]);
    }
    if (Array.isArray(expected.attempts)) {
      const got = (h.attempts as JsonObject[] | undefined)?.map((a) => a.outcome ?? null) ?? [];
      if (canonical(expected.attempts) !== canonical(got)) say('attempts', expected.attempts, got);
    }
    if (Array.isArray(expected.checkpoints)) {
      const got = (h.checkpoints as JsonObject[] | undefined) ?? [];
      const ok = got.length === expected.checkpoints.length && expected.checkpoints.every((want, i) =>
        Object.entries(want as JsonObject).every(([k, v]) => canonical(summarizeLong(untag(v))) === canonical(got[i]![k] ?? null)));
      if (!ok) say('checkpoints', summarizeLong(expected.checkpoints), got);
    }
    if (Array.isArray(expected.ledger)) {
      // E08: what the task's transactional steps committed of their own SQL.
      const got = (h.ledger as JsonObject[] | undefined) ?? [];
      const ok = got.length === expected.ledger.length && expected.ledger.every((want, i) =>
        Object.entries(want as JsonObject).every(([k, v]) => canonical(untag(v)) === canonical(got[i]![k] ?? null)));
      if (!ok) say('ledger', expected.ledger, got);
    }
    if (Array.isArray(expected.budgets)) {
      // E22: the task's own budgets, by scope and unit, each matching the fields given.
      const got = (h.budgets as JsonObject[] | undefined) ?? [];
      const ok = got.length === expected.budgets.length && expected.budgets.every((want, i) =>
        Object.entries(want as JsonObject).every(([k, v]) => canonical(untag(v)) === canonical(got[i]![k] ?? null)));
      if (!ok) say('budgets', expected.budgets, got);
    }
    if (isObject(expected.effects ?? null)) {
      const got = (h.effects as JsonObject[] | undefined) ?? [];
      for (const [step, count] of Object.entries(expected.effects as JsonObject)) {
        const n = got.filter((e) => e.step === step).length;
        if (n !== num(count)) out.push(`${alias}: step ${step} ran ${n} time(s), expected ${canonical(count)}`);
      }
    }
  }
  // Review B4: every catch a runner reported, in any task, received what the scenario declares.
    for (const [alias, h] of Object.entries(tasks)) {
    for (const c of isObject(h) && Array.isArray(h.caught) ? h.caught.filter(isObject) : []) {
      const declared = declaredCatch(scenario, alias, num(c.op) ?? -1);
      if (declared !== undefined && canonical(obj(Object.keys(declared).sort().map((k) => [k, declared[k]!]))) !== canonical(c.error ?? null)) {
        out.push(`${alias}: attempt ${canonical(c.attempt ?? null)}'s catch at op ${canonical(c.op ?? null)} (${String(c.name)}) received ${canonical(c.error ?? null)}, expected ${canonical(declared)}`);
      }
    }
  }
  return out;
}
