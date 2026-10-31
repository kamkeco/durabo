// The SDK log audit (review B1): every record an SDK runner's SDK logs reaches the suite as a `log`
// event, its message and every structured field (runner-protocol.md, "Events"), and is scanned,
// before anything is normalized, for the values the scenario handed the SDK: payloads, step
// values, results and messages. Contract section 6 item 18: an SDK's logs carry operation metadata,
// a handler error's type, bounded message and stack trace, and never a payload, a checkpoint value
// or a result unless a debug option is on (no scenario turns it on). A handler error's message is
// therefore allowed (STATUS, "SDK logs"), and error messages are not scanned for.
//
// What counts as a value's trace in a record, as for the stored diagnostics (trace.ts, auditCalls):
// a string holding the leak marker, wherever it is (scenarios seed it into values only, never into
// an operation's name or an error's message); a string value of SECRET_MIN_LENGTH characters or
// more that isn't metadata an SDK may log (an operation, task or queue name, a UUID, a timestamp);
// and a non-empty object or array value, as a structured field equal to it or as its JSON or Python
// text in the message.

import { canonical, canonicalNumber, isObject, type Json, type JsonObject, Num, obj, parseJson } from './json.ts';
import { untag } from './play.ts';
import type { Scenario } from './scenario.ts';
import { SECRET_MARKER } from './trace.ts';

/** One record an SDK logged, as its runner reported it. */
export interface LogRecord {
  runner: string;
  level: string;
  message: string;
  fields: Json;
}

const SECRET_MIN_LENGTH = 12;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const TIMESTAMP = /^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}(:?\d{2})?)?$/;

/** A tagged value as JSON: NaN and the infinities, which JSON can't hold and a log can't quote recognizably, become null. */
function plainValue(value: Json): Json {
  const exact = (v: Json): Json => {
    if (Array.isArray(v)) return v.map(exact);
    if (!isObject(v)) return v;
    const keys = Object.keys(v);
    if (keys.length === 1 && (keys[0] === '$float' || keys[0] === '$int')) {
      try {
        canonicalNumber(String(v[keys[0]!]));
        return v;
      } catch {
        return null;
      }
    }
    return obj(Object.entries(v).map(([k, x]) => [k, exact(x)]));
  };
  return untag(exact(value));
}

/** Every value the scenario hands an SDK: payloads, step values, results, messages, and the values the script stores behind it. */
export function scenarioValues(scenario: Scenario): Json[] {
  const out: Json[] = [];
  for (const t of Object.values(scenario.tasks)) out.push(plainValue(t.payload));
  const instruction = (ins: Json): void => {
    if (!isObject(ins)) return;
    for (const k of ['returns', 'result', 'payload'] as const) if (ins[k] !== undefined) out.push(plainValue(ins[k]!));
    if (Array.isArray(ins.steps)) ins.steps.forEach(instruction);
  };
  for (const list of Object.values(scenario.handlers)) list.forEach(instruction);
  for (const a of scenario.script) {
    if (a.do === 'send' && a.message !== undefined) out.push(plainValue(a.message));
    if (a.do !== 'corrupt') continue;
    for (const raw of [a.payload, isObject(a.checkpoint ?? null) ? (a.checkpoint as JsonObject).value : undefined]) {
      if (typeof raw !== 'string') continue;
      try {
        out.push(parseJson(raw));
      } catch {
        out.push(raw);
      }
    }
  }
  return out;
}

/** Names a log may carry as metadata: operations, tasks, queues, topics, error types. */
function metadata(scenario: Scenario): Set<string> {
  const names = new Set<string>([...Object.keys(scenario.queues), ...Object.keys(scenario.handlers), ...scenario.errorTypes]);
  for (const t of Object.values(scenario.tasks)) names.add(t.queue).add(t.task);
  const add = (ins: Json): void => {
    if (!isObject(ins)) return;
    for (const k of ['name', 'task', 'topic'] as const) if (typeof ins[k] === 'string') names.add(ins[k] as string);
    if (Array.isArray(ins.steps)) ins.steps.forEach(add);
  };
  for (const list of Object.values(scenario.handlers)) list.forEach(add);
  return names;
}

/** A value's JSON, compact, and as Python writes it by default (json.dumps, repr), for finding it in a message. */
function texts(value: Json): string[] {
  const plain = (v: Json): string => (v instanceof Num ? v.text : JSON.stringify(v));
  const write = (v: Json, sep: [string, string], quote: (s: string) => string, lit: (x: boolean | null) => string): string => {
    if (v === null || typeof v === 'boolean') return lit(v);
    if (typeof v === 'string') return quote(v);
    if (v instanceof Num) return v.text;
    if (Array.isArray(v)) return `[${v.map((x) => write(x, sep, quote, lit)).join(sep[0])}]`;
    return `{${Object.entries(v).map(([k, x]) => `${quote(k)}${sep[1]}${write(x, sep, quote, lit)}`).join(sep[0])}}`;
  };
  const json = (x: boolean | null): string => String(x);
  const py = (x: boolean | null): string => (x === null ? 'None' : x ? 'True' : 'False');
  const pyQuote = (s: string): string => `'${s.replace(/\\/g, '\\\\').replace(/'/g, "\\'")}'`;
  return [...new Set([canonical(value), write(value, [',', ':'], plain, json), write(value, [', ', ': '], plain, json), write(value, [', ', ': '], pyQuote, py)])];
}

/** The audit's findings over every record the runners reported (safety: never forgiven). */
export function auditLogs(records: readonly LogRecord[], scenario: Scenario): string[] {
  const names = metadata(scenario);
  const strings = new Set<string>();
  const structures = new Map<string, string>(); // canonical JSON → how it is shown
  const leaves = (v: Json): void => {
    if (typeof v === 'string') {
      if (v.includes(SECRET_MARKER) || (v.length >= SECRET_MIN_LENGTH && !names.has(v) && !UUID.test(v) && !TIMESTAMP.test(v))) strings.add(v);
    } else if (Array.isArray(v) || isObject(v)) {
      const members = Array.isArray(v) ? v : Object.values(v);
      if (members.length > 0) structures.set(canonical(v), canonical(v).slice(0, 40));
      members.forEach(leaves);
    }
  };
  scenarioValues(scenario).forEach(leaves);
  const patterns = [...structures.keys()].flatMap((k) => texts(parseJson(k)).filter((t) => t.length >= 8).map((t) => [t, structures.get(k)!] as const));
  const out: string[] = [];
  for (const r of records) {
    const found: string[] = [];
    const said = `${r.message}\n${canonical(r.fields)}`;
    const marker = said.indexOf(SECRET_MARKER);
    if (marker >= 0) found.push(`the leak marker (${said.slice(Math.max(0, marker - 10), marker + 20).replace(/\n/g, ' ')})`);
    for (const s of strings) if (marker < 0 && (r.message.includes(s) || canonical(r.fields).includes(JSON.stringify(s).slice(1, -1)))) found.push(`the value ${JSON.stringify(s.slice(0, 30))}`);
    const walk = (v: Json): void => {
      if (Array.isArray(v) || isObject(v)) {
        if (structures.has(canonical(v))) found.push(`the value ${structures.get(canonical(v))} as a field`);
        (Array.isArray(v) ? v : Object.values(v)).forEach(walk);
      }
    };
    walk(r.fields);
    for (const [text, shown] of patterns) if (r.message.includes(text)) found.push(`the value ${shown} in its message`);
    if (found.length === 0) continue;
    out.push(`runner ${r.runner}'s SDK logged ${[...new Set(found)].join(', ')} (${r.level} ${JSON.stringify(r.message.slice(0, 80))}): `
      + 'an SDK log carries no payload, step value, result or message unless a debug option is on (contract section 6, item 18)');
  }
  return out;
}

/** The `log` events of a runner as records. */
export function logRecords(runner: string, events: ReadonlyArray<Record<string, unknown>>): LogRecord[] {
  return events.filter((e) => e.event === 'log').map((e) => ({
    runner,
    level: String(e.level ?? ''),
    message: String(e.message ?? ''),
    fields: (() => {
      try {
        return parseJson(JSON.stringify(e.fields ?? null));
      } catch {
        return String(e.fields);
      }
    })(),
  }));
}
