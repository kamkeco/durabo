// Golden traces: the ripresa_v1 calls a runner made for each task, as recorded on the wire, with
// everything that legitimately varies between runs or SDKs taken out. Each rule below is listed,
// with its reason, in conformance/normalization.md; keep the two in step.

import { type ArgText, parseCalls, type Signatures } from './calls.ts';
import { isObject, type Json, type JsonObject, Num, obj, parseJson } from './json.ts';
import type { WireCall } from './wire.ts';

/** Calls about the session or about time, never about one task's progress (rule 3). */
const SESSION_CALLS = new Set(['hello', 'protocol_range', 'register_worker', 'heartbeat_worker', 'tick', 'renew', 'task']);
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
  return obj(Object.entries(value).filter(([, v]) => v !== null));
}

/** Arguments that depend on the worker, not the scenario (rule 6). */
const DROPPED_ARGS = new Set(['p_worker_id', 'p_limit', 'p_lease_ms', 'p_capabilities', 'p_after_seq']);
/**
 * Rule 8: errors compare on their language-neutral fields only. SDKs add their own (module, args,
 * a traceback) and rebuild them their own way on replay. The engine's own errors keep the fields
 * the contract gives them.
 */
const ERROR_KEYS = ['type', 'message', 'retryable', 'deadline', 'job', 'sqlstate'];
/** Error types the engine writes itself (contract section 2, STATUS). */
export const ENGINE_ERROR_TYPES = ['lease_expired', 'deadline_exceeded', 'maintenance_error', 'recovery_budget_exhausted', 'corrupt_checkpoint'];

/**
 * Keeps ERROR_KEYS. The message stays only for error types the scenario declares (it raised them,
 * so it chose the message) and the engine's; an SDK's own errors, such as `nondeterminism`, keep
 * their type, because each SDK words its diagnostics its own way.
 */
export function normalizeError(value: Json, known: ReadonlySet<string>): Json {
  if (!isObject(value)) return value;
  const keep = typeof value.type === 'string' && known.has(value.type);
  return obj(ERROR_KEYS.filter((k) => k !== 'message' || keep).map((k) => [k, value[k]]));
}

/** A checkpoint or step value with any error inside normalized: {"error": {...}} as above. */
export function normalizeValue(kind: string, value: Json, known: ReadonlySet<string>): Json {
  if (kind === 'step' && isObject(value) && isObject(value.error) && Object.keys(value).length === 1) {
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
}

function textOf(arg: { value: ArgText } | undefined): string | null | undefined {
  if (arg === undefined) return undefined;
  return 'raw' in arg.value ? `<sql ${arg.value.raw}>` : arg.value.text;
}

function typed(type: string, text: string | null, ctx: TraceContext, leases: Map<string, Lease>): Json {
  if (text === null) return null;
  if (text.startsWith('<sql ')) return text;
  switch (type) {
    case 'uuid': {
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
        return parseJson(text);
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
  const push = (alias: string, entry: JsonObject): void => {
    const lists = traces.get(alias) ?? { producer: [], worker: [] };
    (PRODUCER_CALLS.has(String(entry.call)) ? lists.producer : lists.worker).push(entry);
    traces.set(alias, lists);
  };
  for (const call of [...calls].sort((a, b) => a.n - b.n)) {
    if (!call.done) continue; // rule 9: no answer, so it may never have run
    if (call.error?.code.startsWith('22')) continue; // rule 10: rejected input
    for (const parsed of parseCalls(call, ctx.signatures)) {
      const fn = parsed.fn;
      if (SESSION_CALLS.has(fn)) continue;
      const result = call.results.at(-1);
      if (fn === 'claim') {
        if (result === undefined || call.error !== undefined) continue;
        const [id, ep, tok] = ['task_id', 'epoch', 'lease_token'].map((c) => result.columns.indexOf(c));
        const queue = textOf(parsed.args.get('p_queue')) ?? null;
        for (const row of result.rows) {
          const alias = ctx.aliases.get(row[id!] ?? '') ?? '<unknown task>';
          leases.set(row[tok!] ?? '', { alias, epoch: row[ep!] ?? '?' });
          push(alias, obj([['call', 'claim'], ['args', obj([['queue', queue]])], ['result', `${alias}@${row[ep!]}`]]));
        }
        continue;
      }
      const args: Array<[string, Json]> = [];
      for (const [name, arg] of parsed.args) {
        if (LEASE_ARGS.includes(name) || DROPPED_ARGS.has(name)) continue;
        const text = textOf(arg) ?? null;
        // Rule 6: SQL NULL means the parameter's default, so it is left out, except for JSON, where
        // the contract stores it as JSON null (and an option object as {}).
        if (text === null && arg.type !== 'jsonb' && arg.type !== 'json') continue;
        let value = typed(arg.type, text, ctx, leases);
        if (OPTION_ARGS.has(name)) value = withoutNulls(value);
        if (name === 'p_error' || name === 'p_reason') value = normalizeError(value, ctx.knownErrors);
        if (name === 'p_value') value = normalizeValue(textOf(parsed.args.get('p_kind')) ?? 'step', value, ctx.knownErrors);
        args.push([name.replace(/^p_/, ''), value]);
      }
      let alias: string;
      if (fn === 'enqueue') {
        const k = result?.columns.indexOf('task_id') ?? -1;
        alias = ctx.aliases.get(result?.rows[0]?.[k] ?? '') ?? '<unknown task>';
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
      if (fn === 'checkpoints') {
        // Rule 4: page size and prefetching vary; one entry per run of reads.
        const last = traces.get(alias)?.worker.at(-1);
        if (isObject(last) && last.call === 'checkpoints') continue;
        push(alias, obj([['call', 'checkpoints']]));
        continue;
      }
      for (const name of OPTION_ARGS) {
        const short = name.replace(/^p_/, '');
        const sig = ctx.signatures.get(fn)?.[0];
        if (sig?.params.some((p) => p.name === name) && !args.some(([k]) => k === short)) args.push([short, obj([])]);
      }
      args.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
      entry.push(['args', obj(args)], ['result', answer(call, fn)]);
      push(alias, obj(entry));
    }
  }
  return traces;
}
