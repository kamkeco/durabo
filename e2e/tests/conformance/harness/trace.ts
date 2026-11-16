// Golden traces: the ripresa_v1 calls a runner made for each task, as recorded on the wire, with
// everything that legitimately varies between runs or SDKs taken out. Each rule below is listed,
// with its reason, in conformance/normalization.md; keep the two in step.

import { type ArgText, parseCalls, type Signatures } from './calls.ts';
import { canonical, canonicalNumber, isObject, type Json, type JsonObject, Num, obj, parseJson } from './json.ts';
import type { WireCall } from './wire.ts';

/**
 * Calls about the session or about time, never about one task's progress (rule 3); E07's listener's
 * among them (T26: its arms and releases follow the runner's idle moments, which no golden can hold).
 */
const SESSION_CALLS = new Set(['hello', 'protocol_range', 'register_worker', 'heartbeat_worker', 'tick', 'renew', 'task', 'engine_database',
  'queue_channels', 'wake_arm', 'wake_check', 'wake_release', 'wake_handover', 'ping_listener']);
/**
 * Producer calls (rule 2): the runner's client API, driven by the script. They run concurrently with
 * the worker's own calls for the same task, so the two are kept as separate lists, each in order.
 */
export const PRODUCER_CALLS = new Set(['enqueue', 'enqueue_many', 'cancel', 'resume', 'put_queue']);
/** Lease-owned calls: (p_task_id, p_epoch, p_lease_token) become one `lease` field (rule 5). */
const LEASE_ARGS = ['p_task_id', 'p_epoch', 'p_lease_token'];
/** Option objects: absent, SQL NULL and {} are the same, and a member whose value is null counts as absent. */
const OPTION_ARGS = new Set(['p_options', 'p_info']);

function withoutNulls(value: Json): Json {
  if (value === null) return obj([]);
  if (!isObject(value)) return value;
  // A deadline that is null is no deadline (contract section 2), as absent: `deadlines` drops them too.
  return obj(Object.entries(value).filter(([, v]) => v !== null).map(([k, v]) => [k, k === 'deadlines' && isObject(v) ? withoutNulls(v) : v]));
}

/**
 * Option members equal to the engine's default count as absent too (rule 6; coordinator's decision
 * on review 5's S1): a child wait's `cancel_on_timeout: true`, `handler_version: 1` on enqueue and
 * spawn, and a spawn's `queue` when it is the caller's (`callerQueue`, the queue its claim named). An
 * SDK may send them or leave them out (E06 SDK rules 4 and 6), and both must give one trace.
 * `continue_as_new`'s `handler_version` keeps the run's version when absent, so it is never dropped.
 */
function withoutDefaults(fn: string, value: Json, callerQueue: string | undefined): Json {
  if (!isObject(value)) return value;
  const isDefault = (k: string, v: Json): boolean =>
    (fn === 'wait_tasks' && k === 'cancel_on_timeout' && v === true)
    || ((fn === 'enqueue' || fn === 'spawn') && k === 'handler_version' && v instanceof Num && canonicalNumber(v.text) === '1')
    || (fn === 'spawn' && k === 'queue' && callerQueue !== undefined && v === callerQueue);
  return obj(Object.entries(value).filter(([k, v]) => !isDefault(k, v)));
}

/**
 * An option's `run_at` is an instant, and compares as one (rule 6): written as ripresa.iso() writes
 * it, however the SDK wrote it (`2029-12-31T23:59:59Z` from the scenario, `...59.000Z` from a Date).
 */
function instantsCanonical(fn: string, value: Json): Json {
  if (!isObject(value) || (fn !== 'enqueue' && fn !== 'spawn') || typeof value.run_at !== 'string') return value;
  const at = isoMicros(value.run_at);
  return at === undefined ? value : obj(Object.entries(value).map(([k, v]) => [k, k === 'run_at' ? at : v]));
}

/** Arguments that depend on the worker, not the scenario (rule 6). */
const DROPPED_ARGS = new Set(['p_worker_id', 'p_limit', 'p_lease_ms', 'p_capabilities', 'p_after_seq', 'p_xact_id']);
/**
 * Rule 8: errors compare on their language-neutral fields only. SDKs add their own (module, args,
 * a traceback) and rebuild them their own way on replay. The engine's own errors keep the fields
 * the contract gives them.
 */
// No `retryable`: the one canonical source is the retry decision the fail call carries (its
// p_retryable argument, kept in the trace); an error's own field is audited against it (auditCalls).
const ERROR_KEYS = ['type', 'message', 'deadline', 'job', 'sqlstate'];
/** Error types the engine writes itself (contract section 2, STATUS). */
export const ENGINE_ERROR_TYPES = ['lease_expired', 'deadline_exceeded', 'maintenance_error', 'recovery_budget_exhausted', 'corrupt_checkpoint', 'cancel_enforced'];

/**
 * Keeps ERROR_KEYS. The message stays only for error types the scenario declares (it raised them,
 * so it chose the message) and the engine's; an SDK's own errors, such as `nondeterminism`, keep
 * their type, because each SDK words its diagnostics its own way.
 */
export function normalizeError(value: Json, known: ReadonlySet<string>): Json {
  if (!isObject(value)) return value;
  const keep = typeof value.type === 'string' && known.has(value.type);
  const kept: Array<[string, Json | undefined]> = ERROR_KEYS.filter((k) => k !== 'message' || keep).map((k) => [k, value[k]]);
  // E11 (core contract, "Nondeterminism's reason"): every SDK stores where the replay diverged, the
  // same in every language, so it compares: the seq, and what the code did and the history has
  // there, each by kind and name only (an SDK may add a preview when told to: TypeScript's debugValues).
  if (value.type === 'nondeterminism') {
    const op = (o: Json | undefined): Json | undefined => (isObject(o ?? null) ? obj([['kind', (o as JsonObject).kind], ['name', (o as JsonObject).name]]) : o);
    kept.push(['seq', value.seq], ['replayed', op(value.replayed)], ['recorded', op(value.recorded)]);
  }
  return obj(kept);
}

/** A checkpoint or step value with any error inside normalized: {"error": {...}} as above. */
export function normalizeValue(kind: string, value: Json, known: ReadonlySet<string>): Json {
  if ((kind === 'step' || kind === 'transaction') && isObject(value) && isObject(value.error) && Object.keys(value).length === 1) {
    return obj([['error', normalizeError(value.error, known)]]);
  }
  return value;
}

export interface TraceContext {
  signatures: Signatures;
  /** Task id → alias. */
  aliases: Map<string, string>;
  /** Error types whose messages compare: the scenario's declared ones and the engine's. */
  knownErrors: ReadonlySet<string>;
}

interface Lease {
  alias: string;
  epoch: string;
  /** The claim's run (contract section 6, item 20): 1, then one more after each continue_as_new. */
  run: string;
}

function textOf(arg: { value: ArgText } | undefined): string | null | undefined {
  if (arg === undefined) return undefined;
  return 'raw' in arg.value ? `<sql ${arg.value.raw}>` : arg.value.text;
}

/** A value with every task id it holds as a string replaced by the task's alias (normalization.md, rule 1). */
export function aliasIds(value: Json, aliases: ReadonlyMap<string, string>): Json {
  if (typeof value === 'string') return aliases.get(value) ?? value;
  if (Array.isArray(value)) return value.map((v) => aliasIds(v, aliases));
  if (isObject(value)) return obj(Object.entries(value).map(([k, v]) => [k, aliasIds(v, aliases)]));
  return value;
}

function typed(type: string, text: string | null, ctx: TraceContext, leases: Map<string, Lease>): Json {
  if (text === null) return null;
  if (text.startsWith('<sql ')) return text;
  switch (type) {
    case 'uuid[]': // a child wait's children (E06)
      return text.replace(/^\{|\}$/g, '').split(',').filter((x) => x !== '').map((id) => typed('uuid', id.replace(/"/g, ''), ctx, leases));
    case 'uuid': {
      // As PostgreSQL reads it: hyphens and braces optional, any case (psycopg writes an array's
      // UUIDs as 32 hex digits), so compare the canonical text.
      const hex = text.replace(/[{}-]/g, '').toLowerCase();
      if (/^[0-9a-f]{32}$/.test(hex)) text = `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
      const alias = ctx.aliases.get(text);
      if (alias !== undefined) return alias;
      const lease = leases.get(text);
      return lease !== undefined ? `lease ${lease.alias}@${lease.epoch}` : '<uuid>';
    }
    case 'bigint': case 'integer': case 'smallint': case 'numeric':
      return /^-?[0-9]+$/.test(text) ? new Num(text) : text;
    case 'boolean':
      return ['t', 'true', '1', 'on', 'yes'].includes(text.toLowerCase());
    case 'jsonb': case 'json':
      try {
        return aliasIds(parseJson(text), ctx.aliases); // a send's target, a result echoing a spawn
      } catch {
        return `<invalid json ${text.slice(0, 60)}>`;
      }
    case 'timestamp with time zone':
      return isoMicros(text) ?? text;
    default:
      return text;
  }
}

/**
 * A timestamptz as PostgreSQL or a runner wrote it ("2030-01-01 02:00:00.123456+02", ISO 8601 with
 * Z or an offset) in ripresa.iso()'s form, exact to the microsecond (review F9); undefined if it
 * isn't one.
 */
export function isoMicros(text: string): string | undefined {
  const m = /^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?(?:Z|([+-])(\d{2})(?::?(\d{2}))?(?::?(\d{2}))?)$/.exec(text);
  if (m === null) return undefined;
  const at = new Date(0);
  at.setUTCFullYear(Number(m[1]), Number(m[2]) - 1, Number(m[3]));
  at.setUTCHours(Number(m[4]), Number(m[5]), Number(m[6]), 0);
  const offset = m[8] === undefined ? 0 : (m[8] === '-' ? -1 : 1) * (Number(m[9]) * 3600 + Number(m[10] ?? 0) * 60 + Number(m[11] ?? 0));
  const utc = new Date(at.getTime() - offset * 1000);
  return `${utc.toISOString().slice(0, 19)}.${(m[7] ?? '').padEnd(6, '0')}Z`;
}

/** The answer of a call: its status column (or its only column), plus the columns that matter. */
function answer(call: WireCall, fn: string): Json {
  if (call.error !== undefined) return obj([['error', call.error.code]]);
  const result = call.results.at(-1);
  if (result === undefined || result.rows.length === 0) return null;
  const row = result.rows[0]!;
  const col = (name: string): string | null | undefined => {
    const k = result.columns.indexOf(name);
    return k < 0 ? undefined : row[k];
  };
  if (fn === 'enqueue') return col('created') === 't' ? 'created' : 'exists';
  const status = col('status');
  if (status === undefined) return result.columns.length === 1 ? (row[0] ?? null) : `${result.rows.length} rows`;
  // Only what every SDK must read: the status, and the stored value put_checkpoint answers with
  // (the first write wins). Columns a runner may or may not select, such as sleep's wake_at or
  // fail's retry_at, would make the trace depend on its projection (review F4); the times they
  // carry are in the history (a sleep's checkpoint) or follow from the retry policy.
  const extras: Array<[string, Json | undefined]> = [];
  if (fn === 'put_checkpoint' && status !== 'stored') {
    const v = col('value');
    if (v !== undefined && v !== null) extras.push(['value', parseJson(v)]);
  }
  return extras.length === 0 ? status : obj([['status', status], ...extras]);
}

/**
 * Builds each task's trace from the proxy's record. Returns the traces by alias and the leases the
 * claims handed out (`alias@epoch` by token), which histories don't need but failures print.
 */
export function buildTraces(calls: readonly WireCall[], ctx: TraceContext): Map<string, { producer: Json[]; worker: Json[] }> {
  const traces = new Map<string, { producer: Json[]; worker: Json[] }>();
  const leases = new Map<string, Lease>();
  /** Each claimed task's queue, by alias, from its claim's `p_queue`: a spawn's default queue (rule 6). */
  const queues = new Map<string, string>();
  /**
   * Each task's sleeps by run and seq, `alias:run:seq`: a later call at the same seq in the same run
   * is a replay (rule 13). continue_as_new clears the task's checkpoints, so a new run's sleep at a
   * seq an earlier run used is a new one, kept whole (round 8's S2).
   */
  const sleeps = new Map<string, string>();
  const push = (alias: string, entry: JsonObject): void => {
    const lists = traces.get(alias) ?? { producer: [], worker: [] };
    // The producer's send (E06) has no lease; a workflow's durable send has one.
    const producer = PRODUCER_CALLS.has(String(entry.call)) || (entry.call === 'send' && entry.lease === undefined);
    (producer ? lists.producer : lists.worker).push(entry);
    traces.set(alias, lists);
  };
  for (const call of [...calls].sort((a, b) => a.n - b.n)) {
    if (!call.done) continue; // rule 9: no answer, so it may never have run
    if (call.error?.code.startsWith('22')) continue; // rule 10: rejected input
    for (const parsed of parseCalls(call, ctx.signatures)) {
      const fn = parsed.fn;
      if (SESSION_CALLS.has(fn)) continue;
      // Rule 14: an enqueue a drain refused (E11, RP004) made no task to attribute it to; the runner's
      // `rejected` answer and the history's "never enqueued" carry the check, as rule 10's do.
      if ((fn === 'enqueue' || fn === 'enqueue_many') && call.error?.code === 'RP004') continue;
      const result = call.results.at(-1);
      if (fn === 'claim') {
        if (result === undefined || call.error !== undefined) continue;
        const [id, ep, tok, run] = ['task_id', 'epoch', 'lease_token', 'run'].map((c) => result.columns.indexOf(c));
        const queue = textOf(parsed.args.get('p_queue')) ?? null;
        for (const row of result.rows) {
          if (row[id!] === null || row[id!] === undefined) continue; // the give-up row (section 7): polling, no task
          const alias = ctx.aliases.get(row[id!] ?? '') ?? '<unknown task>';
          leases.set(row[tok!] ?? '', { alias, epoch: row[ep!] ?? '?', run: (run! >= 0 ? row[run!] : undefined) ?? '1' });
          if (queue !== null) queues.set(alias, queue);
          push(alias, obj([['call', 'claim'], ['args', obj([['queue', queue]])], ['result', `${alias}@${row[ep!]}`]]));
        }
        continue;
      }
      if (fn === 'enqueue_many') {
          // Rule 12: an enqueue_many of N items is N enqueue calls, each its task's, its arguments as
        // the item gave them and its answer the row in the same position: an SDK may enqueue one
        // task through either (the Python SDK's Task.enqueue sends one item).
        const items = parseJson(textOf(parsed.args.get('p_items')) ?? '[]');
        const [id, created] = ['task_id', 'created'].map((c) => result?.columns.indexOf(c) ?? -1) as [number, number];
        (Array.isArray(items) ? items : []).forEach((item, k) => {
          if (!isObject(item)) return;
          const row = call.error === undefined ? result?.rows[k] : undefined;
          const alias = ctx.aliases.get(row?.[id] ?? '') ?? '<unknown task>';
          const options = instantsCanonical('enqueue', withoutDefaults('enqueue', withoutNulls(item.options ?? null), undefined));
          const args = obj([['options', options], ['payload', aliasIds(item.payload ?? null, ctx.aliases)], ['queue', item.queue ?? null], ['task', item.task ?? null]]);
          const said: Json = call.error !== undefined ? obj([['error', call.error.code]]) : row === undefined ? null : row[created] === 't' ? 'created' : 'exists';
          push(alias, obj([['call', 'enqueue'], ['args', args], ['result', said], ['rolled_back', call.rolledBack === true ? true : undefined]]));
        });
        continue;
      }
      const args: Array<[string, Json]> = [];
      const callerQueue = queues.get(ctx.aliases.get(textOf(parsed.args.get('p_task_id')) ?? '') ?? '');
      for (const [name, arg] of parsed.args) {
        if (LEASE_ARGS.includes(name) || DROPPED_ARGS.has(name)) continue;
        const text = textOf(arg) ?? null;
        // Rule 6: SQL NULL means the parameter's default, so it is left out, except for JSON, where
        // the contract stores it as JSON null (and an option object as {}).
        if (text === null && arg.type !== 'jsonb' && arg.type !== 'json') continue;
        let value = typed(arg.type, text, ctx, leases);
        if (OPTION_ARGS.has(name)) value = instantsCanonical(fn, withoutDefaults(fn, withoutNulls(value), callerQueue));
        if (name === 'p_error' || name === 'p_reason') value = normalizeError(value, ctx.knownErrors);
        if (name === 'p_value') value = normalizeValue(textOf(parsed.args.get('p_kind')) ?? 'step', value, ctx.knownErrors);
        args.push([name.replace(/^p_/, ''), value]);
      }
      let alias: string;
      if (fn === 'enqueue') {
        const k = result?.columns.indexOf('task_id') ?? -1;
        alias = ctx.aliases.get(result?.rows[0]?.[k] ?? '') ?? '<unknown task>';
      } else if (fn === 'send' && parsed.args.get('p_task_id') === undefined) {
        // The producer's send belongs to the task it reached: its target's id, or the task the call returned.
        const target = parseJson(textOf(parsed.args.get('p_target')) ?? 'null');
        const k = result?.columns.indexOf('task_id') ?? -1;
        const id = isObject(target) && typeof target.task_id === 'string' ? target.task_id : (result?.rows[0]?.[k] ?? '');
        alias = ctx.aliases.get(id) ?? '<unknown task>';
      } else {
        const id = textOf(parsed.args.get('p_task_id'));
        alias = (id !== undefined && id !== null && ctx.aliases.get(id)) || '<no task>';
      }
      const entry: Array<[string, Json | undefined]> = [['call', fn]];
      const epoch = textOf(parsed.args.get('p_epoch'));
      if (epoch !== undefined) {
        const token = textOf(parsed.args.get('p_lease_token')) ?? '';
        const lease = leases.get(token);
        const genuine = lease !== undefined && lease.alias === alias && lease.epoch === epoch;
        const status = answer(call, fn);
        // Rule 7: a stale holder told lease_lost is timing, not behaviour; a forged token isn't.
        if (genuine && (status === 'lease_lost' || (isObject(status) && status.status === 'lease_lost'))) continue;
        entry.push(['lease', genuine ? `${alias}@${epoch}` : `${alias}@${epoch} with a token no claim returned`]);
      }
      if (fn === 'replay_outline') {
        // E11 (contract, "Changing workflow code (E11)", SDK rule 2): an SDK reads the run's outline
        // (its highest seq and its patches) with its first page of checkpoints at every attempt above
        // epoch 1, a read of that run of reads (rule 4), left out with them.
        continue;
      }
      if (fn === 'checkpoints') {
        // Rule 4: page size and prefetching vary; one entry per run of reads. A first attempt's
        // reads straight after its claim are left out: an SDK may skip them, since no checkpoint
        // can exist before a task's first attempt (contract section 6, item 10).
        const last = traces.get(alias)?.worker.at(-1);
        if (isObject(last) && last.call === 'checkpoints') continue;
        if (isObject(last) && last.call === 'claim' && last.result === `${alias}@1`) continue;
        push(alias, obj([['call', 'checkpoints']]));
        continue;
      }
      if (fn === 'wait_results') {
        // Rule 4 too: a child wait's rows, read in pages; one entry per run of reads of one wait.
        const seq = typed('integer', textOf(parsed.args.get('p_seq')) ?? null, ctx, leases);
        const last = traces.get(alias)?.worker.at(-1);
        if (isObject(last) && last.call === 'wait_results' && isObject(last.args) && canonical(last.args.seq ?? null) === canonical(seq)) continue;
        push(alias, obj([['call', 'wait_results'], ['args', obj([['seq', seq]])]]));
        continue;
      }
      for (const name of OPTION_ARGS) {
        const short = name.replace(/^p_/, '');
        const sig = ctx.signatures.get(fn)?.[0];
        if (sig?.params.some((p) => p.name === name) && !args.some(([k]) => k === short)) args.push([short, obj([])]);
      }
      if (fn === 'sleep') {
          // Rule 13: a replayed sleep's time is the stored one, whatever the call says (contract
        // section 6, item 13): an SDK may repeat the duration or send the stored wake time.
        // Only a later attempt's: a repeat within the attempt (a lost reply's) must be exact, and keeps them.
        // Only within the run whose checkpoint it replays (round 8's S2).
        const run = leases.get(textOf(parsed.args.get('p_lease_token')) ?? '')?.run ?? '?';
        const at = `${alias}:${run}:${canonical(args.find(([k]) => k === 'seq')?.[1] ?? null)}`;
        const first = sleeps.get(at);
        if (first !== undefined && first !== epoch) args.splice(0, args.length, ...args.filter(([k]) => k !== 'wake_at' && k !== 'delay_ms'));
        if (first === undefined) sleeps.set(at, epoch ?? '');
      }
      args.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
      entry.push(['args', obj(args)], ['result', answer(call, fn)]);
      // Rule 11: a call whose transaction rolled back was made and answered, but had no effect.
      if (call.rolledBack === true) entry.push(['rolled_back', true]);
      push(alias, obj(entry));
    }
  }
  return traces;
}

/**
 * When the runner whose connections carry `app` was first told that attempt `epoch` of task `id`
 * lost its lease (the answer's `Date.now()` at the proxy): a renewal answering `lost` for that
 * lease, or a lease-owned call of the attempt answered `lease_lost`. Undefined while it wasn't.
 */
export function toldLost(calls: readonly WireCall[], signatures: Signatures, app: string, id: string, epoch: string): number | undefined {
  let at: number | undefined;
  for (const call of calls) {
    if (call.app !== app || !call.done || call.replyLost === true || call.rolledBack === true || call.answeredAt === undefined) continue;
    for (const { fn, args } of parseCalls(call, signatures)) {
      const result = call.results.at(-1);
      let told = false;
      if (fn === 'renew' && result !== undefined) {
        const leases = parseJson(textOf(args.get('p_leases')) ?? '[]');
        const sent = Array.isArray(leases) && leases.some((l) => isObject(l) && l.task_id === id && String(l.epoch instanceof Num ? l.epoch.text : l.epoch) === epoch);
        const [tid, st] = ['task_id', 'status'].map((c) => result.columns.indexOf(c)) as [number, number];
        told = sent && result.rows.some((row) => row[tid] === id && row[st] === 'lost');
      } else if (textOf(args.get('p_task_id')) === id && textOf(args.get('p_epoch')) === epoch) {
        const reply = answer(call, fn);
        told = reply === 'lease_lost' || (isObject(reply) && reply.status === 'lease_lost');
      }
      if (told && (at === undefined || call.answeredAt < at)) at = call.answeredAt;
    }
  }
  return at;
}

/** Error types every SDK makes itself (normalization.md, rule 3): their diagnostics are audited, then reduced to their type. */
export const SDK_ERROR_TYPES = ['nondeterminism', 'undecodable_checkpoint', 'value_profile', 'step_timeout', 'unknown_task'];
const TERMINAL: Record<string, string[]> = {
  complete: ['ok'], fail: ['retry_scheduled', 'failed', 'cancelled'], release: ['ok', 'cancelled'],
  acknowledge_cancel: ['cancelled'], quarantine: ['quarantined'], sleep: ['suspended', 'cancelled', 'quarantined'],
  // E06: a wait that suspends or cancels, a run that continues as new, a corrupt checkpoint's quarantine.
  receive: ['waiting', 'cancelled', 'quarantined'], wait_tasks: ['waiting', 'cancelled', 'quarantined'],
  continue_as_new: ['continued', 'cancelled'], spawn: ['quarantined'], send: ['quarantined'],
};
/**
 * A call the runner wrote just before its handler_done line can reach the proxy a moment after the
 * suite reads the line: two pipes, read in either order. Later than this, it was sent after.
 */
const HANDLER_DONE_GRACE_MS = 100;
/**
 * TS-4 (coordinator's decision, "A call racing a renewal's lost across an SDK's threads"): a
 * lease-owned call the fence refused, sent at most this long after the runner was told its lease
 * was lost (a renewal answered lost, or a call answered lease_lost), is a race between the SDK's
 * threads, which the fence exists for: the lease-deadline exit margin. A call the engine accepted,
 * or one sent later, is a defect. A terminal answer gets no grace: the SDK ended the attempt itself.
 */
export const LOST_GRACE_MS = 1_000;
/**
 * What an SDK diagnostic must never quote (review 2's nit): the strings inside a step's `ok` value,
 * never its error envelope (the handler's or the SDK's own text, which a diagnostic may repeat), and
 * only strings an SDK-made message can't hold by accident: a seeded marker (any string holding
 * SECRET_MARKER, scenario-format.md), or one of SECRET_MIN_LENGTH characters or more that isn't the
 * name of one of the task's operations (metadata a diagnostic may carry). And the marker itself,
 * wherever a diagnostic holds it outside an operation's name: every value a diagnostic could quote
 * carries it (scenario-format.md, "The leak marker"; coverage.e2e.ts checks), so it finds a stored
 * value the runner only read, or one the profile refused, which no put_checkpoint shows the audit.
 */
export const SECRET_MARKER = 's3cr3t';
const SECRET_MIN_LENGTH = 12;
/** Session statements an SDK may send besides ripresa_v1 calls. Anything else is SQL the contract doesn't offer it. */
const SESSION_SQL = /^\s*(set|reset|show|begin|start\s+transaction|commit|end|rollback|savepoint|release|listen|unlisten|discard|deallocate|select\s+1)\b|^\s*$|^\s*select\s+current_setting\('default_transaction_isolation'\)\s+as\s+isolation\s*,/i;
// The last alternative is the session-settings check (core contract, section 6, item 2): a read of
// the session's isolation and timeouts, which an SDK makes before its first call (the Python SDK's
// SESSION_SETTINGS, sdk/python/src/ripresa/_conn.py).
/**
 * E08: a transactional step's own statements, which the contract has the SDK send (its transaction's
 * id, contract "Transactional steps (E08)" rule 3) and the scenario's step write (scenario-format.md,
 * `transaction`): application SQL, not SQL outside the contract.
 */
const STEP_SQL = /^\s*select\s+pg_current_xact_id\s*\(\s*\)(::text)?(\s+as\s+\w+)?\s*;?\s*$|^\s*insert\s+into\s+conformance\.ledger\b/i;
/**
 * E07's listener's reads of its own backend (contract, "Notifications (E07)", the listener): its PID,
 * to drop the notifications it sent, and its start time, to pay a lost listener's handovers once the
 * old backend has ended. Reads of pg_backend_pid() and pg_stat_activity only.
 */
const LISTENER_SQL = /^\s*select\s(?:(?!\bripresa)[^;])*\b(?:pg_backend_pid\s*\(\s*\)|backend_start)\b(?:(?!\bripresa)[^;])*;?\s*$/is;

/**
 * The safety audit, apart from equality (coordinator's decision on review F6 and F8): every lease
 * tuple a runner sent, renewals included, is one a claim returned; it sends no SQL outside
 * ripresa_v1 but session statements; after an answer it received saying the attempt ended (a
 * terminal answer, lease_lost, or a renewal's lost) it sends nothing more for that attempt but renewals, except calls
 * already in flight and repeats of a call whose reply was lost; once it reported an attempt's
 * handler_done (`handlerDone`: when the suite read it, by task@epoch), it sends nothing more for
 * that attempt but renewals (review 3 N2); an error object's own retryable agrees with the fail
 * call's; and the SDK's own diagnostics carry operation names, never values.
 */
export function auditCalls(
  calls: readonly WireCall[],
  signatures: Signatures,
  aliases: Map<string, string>,
  handlerDone: ReadonlyMap<string, number> = new Map(),
): string[] {
  const out: string[] = [];
  const tokens = new Map<string, string>(); // token -> task@epoch
  const ended = new Map<string, WireCall>(); // task@epoch -> the call whose answer ended it
  const lostReplies = new Map<string, Set<string>>(); // task@epoch -> the calls (function and arguments) whose reply never reached the runner
  const secrets = new Map<string, Set<string>>(); // task -> the step values its diagnostics must not quote
  const operations = new Map<string, Set<string>>(); // task -> the names of its checkpointed operations
  const name = (task: string | null | undefined, epoch: string | null | undefined): string => `${aliases.get(task ?? '') ?? task}@${epoch}`;
  const leaves = (v: Json, into: Set<string>): void => {
    if (typeof v === 'string') {
      if (v.includes(SECRET_MARKER) || v.length >= SECRET_MIN_LENGTH) into.add(v);
    } else if (Array.isArray(v)) v.forEach((x) => leaves(x, into));
    else if (isObject(v)) Object.values(v).forEach((x) => leaves(x, into));
  };
  for (const call of [...calls].sort((a, b) => a.n - b.n)) {
    const parsed = parseCalls(call, signatures);
    if (parsed.length === 0 && !SESSION_SQL.test(call.sql) && !STEP_SQL.test(call.sql) && !LISTENER_SQL.test(call.sql)) out.push(`the runner sent SQL outside ripresa_v1: ${call.sql.slice(0, 100)}`);
    for (const { fn, args } of parsed) {
      const text = (k: string): string | null | undefined => textOf(args.get(k));
      const result = call.results.at(-1);
      if (fn === 'claim' && result !== undefined) {
        const [id, ep, tok] = ['task_id', 'epoch', 'lease_token'].map((c) => result.columns.indexOf(c));
        for (const row of result.rows) tokens.set(row[tok!] ?? '', name(row[id!], row[ep!]));
        continue;
      }
      if (fn === 'renew') {
        const sent = new Map<string, string>(); // task id → task@epoch
        for (const l of (parseJson(text('p_leases') ?? '[]') as JsonObject[])) {
          const lease = name(String(l.task_id), String(l.epoch instanceof Num ? l.epoch.text : l.epoch));
          if (tokens.get(String(l.lease_token)) !== lease) out.push(`renew sent ${lease} with a token no claim returned for it`);
          sent.set(String(l.task_id), lease);
        }
        // A lease the renewal answered lost has ended, and the runner was told so (review F6), also
        // when the call that ended it had its reply lost: the renewal's answer is what tells it then.
        if (call.done && call.rolledBack !== true && result !== undefined) {
          const [id, st] = ['task_id', 'status'].map((c) => result.columns.indexOf(c));
          for (const row of result.rows) {
            const lease = sent.get(row[id!] ?? '');
            if (lease !== undefined && row[st!] === 'lost' && (!ended.has(lease) || ended.get(lease)!.replyLost === true)) ended.set(lease, call);
          }
        }
        continue;
      }
      const epoch = text('p_epoch');
      if (epoch === undefined) continue;
      const lease = name(text('p_task_id'), epoch);
      if (tokens.get(text('p_lease_token') ?? '') !== lease) out.push(`${fn} sent ${lease} with a token no claim returned for it`);
      const end = ended.get(lease);
      // The exact repeat of a call whose reply was lost is allowed whatever the runner was told
      // meanwhile, a renewal's lost included (S3, the TypeScript SDK's fencing/lost-reply-replayed
      // under load): the call may have ended the attempt itself, and only the repeat's answer (its
      // recorded one, OI-15) tells the SDK what happened; a takeover's lease_lost tells it the rest.
      const signature = `${fn}(${[...args].map(([k, a]) => `${k}=${String(textOf(a))}`).join(', ')})`;
      const repeat = lostReplies.get(lease)?.has(signature) === true;
      if (call.replyLost === true) lostReplies.set(lease, (lostReplies.get(lease) ?? new Set<string>()).add(signature));
      if (end !== undefined && end.answered !== undefined && (call.sent ?? 0) > end.answered && !end.replyLost && !repeat) {
        const endFn = parseCalls(end, signatures)[0]?.fn ?? '';
        const endReply = answer(end, endFn);
        const lost = endFn === 'renew' || endReply === 'lease_lost' || (isObject(endReply) && endReply.status === 'lease_lost');
        const reply = answer(call, fn);
        const refused = call.done && (reply === 'lease_lost' || (isObject(reply) && reply.status === 'lease_lost'));
        const after = call.sentAt !== undefined && end.answeredAt !== undefined ? call.sentAt - end.answeredAt : undefined;
        // TS-4: refused by the fence within the grace after a lost lease was told: a race, allowed.
        if (!(lost && refused && after !== undefined && after <= LOST_GRACE_MS)) {
          const why = !lost ? '' : !refused ? ', and the engine accepted it' : after === undefined ? '' : `, ${after} ms after it was told, past the ${LOST_GRACE_MS} ms grace for a call racing the loss (TS-4)`;
          out.push(`${fn} sent for ${lease} after the runner was told the attempt had ended (${endFn} answered ${endFn === 'renew' ? 'lost' : canonical(endReply)})${why}`);
        }
      }
      const doneAt = handlerDone.get(lease);
      if (doneAt !== undefined && call.sentAt !== undefined && call.sentAt > doneAt + HANDLER_DONE_GRACE_MS) {
        out.push(`${fn} sent for ${lease} ${call.sentAt - doneAt} ms after the runner reported handler_done for it, which says it sends nothing more for the attempt (runner-protocol.md, "Events")`);
      }
      const reply = answer(call, fn);
      const status = isObject(reply) ? reply.status : reply;
      if (call.done && call.rolledBack !== true && end === undefined && (status === 'lease_lost' || TERMINAL[fn]?.includes(String(status)))) ended.set(lease, call);
      const task = text('p_task_id') ?? '';
      if (fn === 'put_checkpoint') {
        const set = secrets.get(task) ?? new Set<string>();
        const value = parseJson(text('p_value') ?? 'null');
        if (isObject(value) && Object.hasOwn(value, 'ok')) leaves((value as JsonObject).ok as Json, set);
        secrets.set(task, set);
        const op = text('p_name');
        if (typeof op === 'string') operations.set(task, (operations.get(task) ?? new Set<string>()).add(op));
      }
      // The diagnostics the call carries: its error or reason, and a caught step error it checkpoints.
      const diagnostics: JsonObject[] = [];
      for (const k of ['p_error', 'p_reason']) {
        const error = text(k) === undefined || text(k) === null ? null : parseJson(text(k)!);
        if (!isObject(error)) continue;
        if (k === 'p_error' && typeof error.retryable === 'boolean' && String(error.retryable) !== String(typed('boolean', text('p_retryable') ?? 'true', { signatures, aliases, knownErrors: new Set() }, new Map()))) {
          out.push(`${fn} for ${lease}: the error says retryable ${String(error.retryable)}, the call says ${text('p_retryable')}`);
        }
        diagnostics.push(error);
      }
      if (fn === 'put_checkpoint') {
        const value = parseJson(text('p_value') ?? 'null');
        if (isObject(value) && isObject(value.error ?? null)) diagnostics.push(value.error as JsonObject);
      }
      for (const error of diagnostics) {
        if (!SDK_ERROR_TYPES.includes(String(error.type))) continue;
        // Fields beyond type, message and retryability are the SDK's own (its class, a stack trace,
        // the operations a nondeterminism names): allowed (coordinator's decisions, "Step failures
        // replay exactly" and "SDK logs"), but no value may be in them, which the checks below read.
        const said = canonical(error);
        let quoted = false;
        for (const secret of secrets.get(task) ?? []) {
          if (operations.get(task)?.has(secret) === true || !said.includes(JSON.stringify(secret).slice(1, -1))) continue;
          out.push(`${fn} for ${lease}: the ${String(error.type)} diagnostic carries a checkpoint value (${secret.slice(0, 20)})`);
          quoted = true;
        }
        // A marked value the runner never wrote (a stored value it read, one the profile refused):
        // no scenario marks an operation name or an error message, so the marker is a quoted value.
        const own = operations.get(task)?.has(String(error.name)) === true ? { ...error, name: null } : error;
        const at = canonical(own).indexOf(SECRET_MARKER);
        if (!quoted && at >= 0) out.push(`${fn} for ${lease}: the ${String(error.type)} diagnostic carries a seeded value (${canonical(own).slice(at, at + 20)})`);
      }
    }
  }
  return out;
}
