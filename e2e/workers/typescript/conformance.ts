// The TypeScript SDK's conformance runner (conformance/runner-protocol.md; conformance/runners.json
// names it): the suite's commands mapped onto the SDK's public API. The producer side uses the App
// (TaskHandle.enqueue, app.cancel, app.send, a caller's own client for a transaction); the worker is
// app.worker() with the start command's options; each task's handler runs its instruction list
// through the Context (conformance-handlers.ts). Kill points and handler_done come from
// conformance-observer.ts until the SDK has its testing observer.
//
//   node e2e/workers/typescript/conformance.ts           (the suite starts it, from the repository root)
//   node e2e/workers/typescript/conformance.ts <defect>  (broken-runners.e2e.ts: the SDK misconfigured, CONFIG_DEFECTS)

import {
  App, connect, type LogFields, type Logger, TaskBoundError, type TaskHandle, ValueProfileError, type Worker,
} from '../../../sdk/typescript/src/index.ts';
import type pgTypes from 'pg';

import { type Command, PROTOCOL, Protocol, type StartCommand } from '../../tests/conformance/runners/protocol.ts';
import { enqueueOptions, handlerFor, native, registerErrors, type Runtime } from './conformance-handlers.ts';
import { Observer, pg } from './conformance-observer.ts';

const SUPPORTS = ['step', 'group', 'sleep', 'complete', 'fail', 'block', 'keep_going', 'spawn', 'send', 'receive', 'wait', 'continue_as_new'];
/**
 * The SQL broken runners' defects (runners/broken.ts) that a TypeScript application gets from the
 * SDK's own options, with no patch to the SDK (item 9): its worker options as a user could set them.
 */
const CONFIG_DEFECTS: Record<string, (o: { concurrency: number }) => { concurrency?: number; debugValues?: boolean }> = {
  // serial-worker: one handler at a time, whatever concurrency the suite asked for.
  'serial-worker': () => ({ concurrency: 1 }),
  // leaky-*: diagnostics with the values they name (WorkerOptions.debugValues), which by default carry none.
  'debug-values': () => ({ debugValues: true }),
  // leaky-logger (review B1): the logger the SDK is given adds the task's payload to each record
  // naming a task, as an application logger adding its request context would (logger() below).
  'leaky-logger': () => ({}),
};
const defect = process.argv[2];
if (defect !== undefined && CONFIG_DEFECTS[defect] === undefined) throw new Error(`no configuration defect ${defect}`);
const TASK_ID = /task ([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})/;

const protocol = new Protocol();
const observer = new Observer(protocol);
let app: App | undefined;
let worker: Worker | undefined;
let running: Promise<void> | undefined;
let url = '';
const handles = new Map<string, TaskHandle<unknown, unknown>>();

/** A log field as JSON: BigInts as their digits, errors with their name, message and own members, cycles cut. */
function plain(value: unknown, seen = new WeakSet<object>()): unknown {
  if (typeof value === 'bigint') return value.toString();
  if (typeof value === 'function' || typeof value === 'symbol') return String(value);
  if (value === null || typeof value !== 'object') return value;
  if (seen.has(value)) return '[circular]';
  seen.add(value);
  if (value instanceof Date) return value.toISOString();
  if (Array.isArray(value)) return value.map((v) => plain(v, seen));
  const own = Object.fromEntries(Object.entries(value).map(([k, v]) => [k, plain(v, seen)]));
  if (value instanceof Error) return { name: value.name, message: value.message, stack: value.stack, ...(value.cause === undefined ? {} : { cause: plain(value.cause, seen) }), ...own };
  return own;
}

/** Each running task's payload as its handler got it: only the leaky-logger defect reads it. */
const payloads = new Map<string, unknown>();

/**
 * The SDK's logs: every record as a `log` event, its message and every structured field, for the
 * suite's log audit (runner-protocol.md, "Events"; review B1), and on stderr for people; and where
 * the SDK gives an attempt up without an engine call (a lost lease it noticed itself, a claim it
 * drops unrun, an outcome it couldn't report), the attempt's handler_done, which no answer reports.
 */
function logger(): Logger {
  const at = (level: string) => (message: string, given?: LogFields): void => {
    const leaked = defect === 'leaky-logger' && typeof given?.taskId === 'string' && payloads.has(given.taskId);
    const fields = leaked ? { ...given, payload: payloads.get(String(given!.taskId)) } : given;
    protocol.emit({ event: 'log', level, message, fields: plain(fields ?? {}) });
    process.stderr.write(`${level} ${message}\n`);
    const taskId = typeof fields?.taskId === 'string' ? fields.taskId : TASK_ID.exec(message)?.[1];
    const state = taskId === undefined ? undefined : observer.attempts.get(taskId);
    if (state === undefined) return;
    if (/abandoned after losing its lease|dropping it without running it/.test(message)) observer.done(state, 'lease_lost');
    else if (/its lease will (expire|run out)|could not report its outcome/.test(message)) observer.done(state, 'aborted');
  };
  return { debug: at('debug'), info: at('info'), warn: at('warn'), error: at('error') };
}

const runtime: Runtime = {
  emit: (event) => protocol.emit(event),
  started: (taskId, payload) => {
    if (defect === 'leaky-logger') payloads.set(taskId, payload);
  },
  killPoint: (point, state, op, name) => protocol.killPoint(point, { task_id: state.taskId, attempt: state.epoch, op, name }),
  hold: (point, state, op) => protocol.killPoint(point, { task_id: state.taskId, attempt: state.epoch, op }),
  attempt: (taskId) => observer.attempts.get(taskId),
  afterClaim: (state) => observer.afterClaim(state),
};

async function start(command: StartCommand): Promise<void> {
  if (command.protocol !== PROTOCOL) throw new Error(`runner protocol ${PROTOCOL}, suite sent ${command.protocol}`);
  url = command.database_url;
  app = connect({ url, logger: logger() });
  registerErrors(command.handlers);
  const queue = command.worker.queues[0] ?? 'default';
  for (const [task, instructions] of Object.entries(command.handlers)) {
    // The definition's queue is only enqueue's default, which every enqueue command overrides.
    handles.set(task, app.task<unknown, unknown>(task, { queue }, handlerFor(instructions, runtime)));
  }
  const o = command.worker;
  worker = app.worker({
    queues: o.queues, concurrency: o.concurrency, leaseMs: o.lease_ms, pollIntervalMs: o.poll_ms, shutdownGraceMs: o.shutdown_grace_ms,
    handleSignals: false, logger: logger(), ...(defect === undefined ? {} : CONFIG_DEFECTS[defect]!(o)),
  });
  running = worker.run();
  running.catch((error: unknown) => {
    protocol.emit({ event: 'fatal', message: `the worker stopped: ${String((error as Error).stack ?? error)}` });
    process.exit(70);
  });
  await observer.registered;
  protocol.emit({ event: 'ready', runner: 'typescript', protocol: PROTOCOL, supports: SUPPORTS });
}

/** A producer call inside a transaction its caller owns: the caller's client, begun and ended by it (contract section 6, item 17). */
async function inCallerTransaction<R>(end: 'commit' | 'rollback', work: (client: pgTypes.Client) => Promise<R>): Promise<R> {
  const client = new pg.Client({ connectionString: url });
  client.on('error', () => {});
  await client.connect();
  try {
    await client.query('begin');
    const out = await work(client);
    await client.query(end);
    return out;
  } catch (error) {
    await client.query('rollback').catch(() => {});
    throw error;
  } finally {
    await client.end().catch(() => {});
  }
}

async function enqueue(command: Extract<Command, { type: 'enqueue' }>): Promise<void> {
  const handle = handles.get(command.task);
  if (handle === undefined) throw new Error(`no handler for task ${command.task}: the runner enqueues only the tasks it was given`);
  try {
    const options = { ...enqueueOptions(command.options), queue: command.queue };
    const ref = command.transaction === undefined
      ? await handle.enqueue(native(command.payload ?? null), options)
      : await inCallerTransaction(command.transaction, (client) => handle.enqueue(native(command.payload ?? null), { ...options, client }));
    protocol.emit({ event: 'enqueued', id: command.id, task_id: ref.taskId, created: ref.created });
  } catch (error) {
    if (!(error instanceof ValueProfileError)) throw error;
    protocol.emit({ event: 'rejected', id: command.id, error: 'value_profile', message: error.message });
  }
}

async function send(command: Extract<Command, { type: 'send' }>): Promise<void> {
  const t = command.target as { task_id?: string; queue?: string; idempotency_key?: string };
  const target = t.task_id !== undefined ? { taskId: t.task_id } : { queue: String(t.queue), idempotencyKey: String(t.idempotency_key) };
  try {
    const sent = await app!.send(target, command.topic, native(command.payload ?? null));
    protocol.emit({ event: 'sent', id: command.id, task_id: sent.taskId, delivery: sent.delivery });
  } catch (error) {
    if (!(error instanceof TaskBoundError)) throw error;
    protocol.emit({ event: 'rejected', id: command.id, error: 'task_bound', bound: error.bound, message: error.message });
  }
}

/** A graceful stop (contract section 6, step 8): the worker's own stop, then the connections closed. */
async function stop(id: number): Promise<void> {
  worker?.stop();
  await running?.catch(() => {});
  await app?.close();
  protocol.emit({ event: 'stopped', id });
  process.exit(0);
}

async function handle(command: Command): Promise<void> {
  switch (command.type) {
    case 'start': return start(command);
    case 'enqueue': return enqueue(command);
    case 'cancel':
      protocol.emit({ event: 'cancel_result', id: command.id, status: await app!.cancel(command.task_id) });
      return;
    case 'send': return send(command);
    case 'stop': return stop(command.id);
    default: return;
  }
}

protocol.onCommand((command) => {
  handle(command).catch((error: unknown) => {
    protocol.emit({ event: 'fatal', message: String((error as Error).stack ?? error) });
    process.exit(70);
  });
});
