// The SDK log audit (review B1): every record an SDK runner's SDK logs reaches the suite as a `log`
// event, its message and every structured field (runner-protocol.md, "Events"), and is scanned,
// before anything is normalized, for the values the scenario handed the SDK: payloads, step
// values, results, messages and the values stored behind them. Contract section 6 item 18: an
// SDK's logs carry operation metadata, a handler error's type, bounded message and stack trace, and
// never a payload, a checkpoint value or a result unless a debug option is on (no scenario turns it
// on). A handler error's message is therefore allowed (STATUS, "SDK logs"), and error messages are
// not scanned for.
//
// What counts as a value's trace in a record, as for the stored diagnostics (trace.ts, auditCalls):
// - a string holding the leak marker, wherever it is (scenarios seed it into values only, never into
//   an operation's name or an error's message);
// - a string value of SECRET_MIN_LENGTH characters or more that isn't metadata an SDK may log (an
//   operation, task, queue or topic name, a UUID, a timestamp);
// - a non-empty object or array value, as a structured field equal to it or as its JSON or Python
//   text in the message;
// - every scalar (round 8's B1: a number, a short string, a boolean, null), by its name and value: a
//   field whose key ends with the scalar's name and holds its value (`{payload_order: 42}` for the
//   payload's `order`), or the name followed by the value in the message or a text field
//   (`order=42`, `'seat': '12A'`, `order 42`). A scalar's name is its key, or for a whole value, the
//   operation's name or the channel's (`payload`, `result`, `value`, `message`). A small number or
//   a short string alone can't be told from metadata (an attempt, a sequence number, a delay), so a
//   general scenario's scalars are found by name and value only;
// - a sentinel number, one whose digits hold SECRET_DIGITS, by its value alone: a field equal to it,
//   wherever it is, or its text as a token anywhere (`RV total 4242424242`). The values-stay-out
//   scenarios hand the SDK sentinels only (scenario-format.md, "The leak marker"; coverage.e2e.ts);
// - a duration handed to a durable call (round 10's B1: a sleep's, a receive's or a wait's timeout,
//   a new run's delay) is a scalar like any other, found in milliseconds, in seconds (Python's API
//   takes seconds) and as Python prints the timedelta its runner passes (`4 days, 21:50:42`,
//   `datetime.timedelta(days=4, seconds=78642)`).

import { canonical, canonicalNumber, isObject, type Json, type JsonObject, Num, obj, parseJson } from './json.ts';
import { untag } from './play.ts';
import { flatInstructions, type Scenario } from './scenario.ts';
import { SECRET_MARKER } from './trace.ts';

/** One record an SDK logged, as its runner reported it. */
export interface LogRecord {
  runner: string;
  level: string;
  message: string;
  fields: Json;
}

const SECRET_MIN_LENGTH = 12;
/** The leak marker of numbers: a number whose digits hold it is a sentinel, found by its value alone. */
export const SECRET_DIGITS = '424242';
const UUID_TEXT = '[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}';
const UUID = new RegExp(`^${UUID_TEXT}$`);
const TIMESTAMP = /^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}(:?\d{2})?)?$/;
/** A codec id (contract, "Changing workflow code (E11)", Encodings). */
const CODEC_ID = /^[a-z0-9][a-z0-9._-]{0,62}\/[1-9][0-9]{0,8}$/;
/** The words of a name or a text: `payload_order`, `payloadOrder` and `payload.order` are all payload, order. */
const WORD = /\p{Lu}+(?!\p{Ll})|\p{Lu}?\p{Ll}+|\p{Lo}+|\p{N}+/gu;
// A UUID is one token in names, field keys and text. This matches a UUID-shaped
// payload key without reading the end of -c4a1- in a worker ID as the pair a=1.
const LOG_WORD = new RegExp(String.raw`\b${UUID_TEXT}\b|${WORD.source}`, 'gu');
const words = (text: string): string[] => (text.match(LOG_WORD) ?? []).map((w) => w.toLowerCase());
/** What may stand between a name and its value: a closing quote, spaces, `=`, `:`, `=>` or `->`, an opening quote. */
const PAIR = /["'`\])]?[ \t]*(?:=>|->|[=:])?[ \t]*["'`(]?/y;
/** What may not follow a value's text: a letter, a digit, an underscore, or a decimal point and digit. */
const GOES_ON = /^(?:[\p{L}\p{N}_]|\.\p{N})/u;
/** What may not precede a sentinel's text: a letter, a digit, an underscore, or a digit and a decimal point. */
const WENT_ON = /(?:[\p{L}\p{N}_]|\p{N}\.)$/u;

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

/**
 * A value the scenario hands an SDK, with the names a log could give it: `names`, its channel's, its
 * operation's or its topic's, name each scalar in it; `whole` names it only when it is a scalar
 * itself (a step returning 4200 is the step's `value` or `result`, its `{n: 1}` isn't).
 */
export interface HandedValue {
  value: Json;
  names: string[];
  whole: string[];
  /** Milliseconds a duration API takes: also found in seconds and as Python's timedelta prints. */
  duration?: true;
}

/** Every value the scenario hands an SDK: payloads, step values, results, messages, and the values the script stores behind it. */
export function scenarioValues(scenario: Scenario): HandedValue[] {
  const out: HandedValue[] = [];
  const add = (value: Json, names: ReadonlyArray<Json | undefined>, whole: readonly string[] = [], duration = false): void => {
    out.push({ value, names: names.filter((n): n is string => typeof n === 'string' && n !== ''), whole: [...whole], ...(duration ? { duration: true as const } : {}) });
  };
  // A durable call's duration (round 10's B1): a number of milliseconds; NaN and the infinities, which
  // a log can't quote recognizably, aren't looked for.
  const duration = (ms: Json | undefined, whole: readonly string[]): void => {
    const plain = ms === undefined ? undefined : plainValue(ms);
    if (plain instanceof Num) add(plain, [], whole, true);
  };
  for (const t of Object.values(scenario.tasks)) add(plainValue(t.payload), ['payload'], ['input']);
  const instruction = (ins: Json): void => {
    if (!isObject(ins)) return;
    const name = ins.name;
    if (ins.returns !== undefined) add(plainValue(ins.returns), [name], ['value', 'result', 'output', 'returned', 'ok']);
    if (ins.result !== undefined) add(plainValue(ins.result), ['result'], ['value', 'output']);
    if (ins.writes !== undefined) add(plainValue(ins.writes), [name, 'writes'], ['value']); // a transactional step's own write
    if (ins.payload !== undefined) add(plainValue(ins.payload), [name, 'payload', ins.op === 'send' ? 'message' : undefined], ['input']); // spawn, send, continue_as_new
    if (ins.op === 'sleep' || ins.op === 'continue_as_new') duration(ins.delay_ms, ['delay', 'delay_ms', 'duration']);
    if (ins.op === 'receive' || ins.op === 'wait') duration(ins.timeout_ms, ['timeout', 'timeout_ms']);
    if (Array.isArray(ins.steps)) ins.steps.forEach(instruction);
  };
  for (const list of Object.values(scenario.handlers)) flatInstructions(list).forEach(instruction); // a patch's branches too (E11)
  for (const a of scenario.script) {
    if (a.do === 'send' && a.message !== undefined) add(plainValue(a.message), ['message', a.topic], ['payload']);
    if (a.do !== 'corrupt' && a.do !== 'lock_task') continue;
    const checkpoint = isObject(a.checkpoint ?? null) ? (a.checkpoint as JsonObject) : undefined;
    for (const [raw, names, whole] of [[a.payload, ['payload'], ['input']], [checkpoint?.value, [checkpoint?.name], ['value', 'result', 'ok']]] as const) {
      if (typeof raw !== 'string') continue;
      try {
        add(parseJson(raw), names, whole);
      } catch {
        add(raw, names, whole);
      }
    }
  }
  return out;
}

/** A scalar the scenario hands an SDK (round 8's B1): its value, the names a log could give it, and its text in a log. */
interface Scalar {
  value: null | boolean | string | Num;
  names: string[][];
  texts: string[];
  /** The keys a logged scalar equal to it has (loggedKeys): its own, and a duration's in seconds. */
  keys: string[];
  /** A number whose digits hold SECRET_DIGITS: found by its value alone. */
  sentinel: boolean;
  shown: string;
}

/** A Python float's repr from the shortest round-trip digits JavaScript prints. */
function pythonFloat(x: number): string {
  const exp = (s: string): string => s.replace(/e([+-])(\d)$/, 'e$10$2');
  if (x !== 0 && (Math.abs(x) >= 1e16 || Math.abs(x) < 1e-4)) return exp(x.toExponential());
  return Number.isInteger(x) ? `${x.toFixed(0)}.0` : String(x);
}

/** How a scalar is written in a log: as JSON, as JavaScript prints it, as Python prints it (str and repr). */
function scalarTexts(v: Scalar['value']): string[] {
  if (v === null) return ['null', 'None'];
  if (typeof v === 'boolean') return v ? ['true', 'True'] : ['false', 'False'];
  if (typeof v === 'string') {
    if (v === '') return []; // nothing to find between a name and what follows it
    return [...new Set([v, JSON.stringify(v).slice(1, -1), v.replace(/\\/g, '\\\\').replace(/'/g, "\\'")])];
  }
  const out = new Set([v.text]);
  try {
    out.add(canonicalNumber(v.text));
  } catch {
    // not a number JSON can hold: its own text only
  }
  const x = Number(v.text);
  if (Number.isFinite(x)) out.add(String(x)).add(/[.eE]/.test(v.text) ? pythonFloat(x) : v.text);
  return [...out];
}

/**
 * A duration in milliseconds as an SDK may hold it: in seconds (Python's API takes seconds), and as
 * Python prints the timedelta its runner passes for a whole number of milliseconds (str and repr).
 */
function durationForms(ms: Num): { texts: string[]; keys: string[] } {
  const x = Number(ms.text);
  if (!Number.isFinite(x)) return { texts: [], keys: [] };
  const seconds = x / 1000;
  const texts = new Set([String(seconds), pythonFloat(seconds)]);
  if (Number.isSafeInteger(x) && x >= 0) {
    const days = Math.floor(x / 86_400_000);
    const rest = x - days * 86_400_000;
    const secs = Math.floor(rest / 1000);
    const micro = (rest % 1000) * 1000;
    const two = (n: number): string => String(n).padStart(2, '0');
    const clock = `${Math.floor(secs / 3600)}:${two(Math.floor(secs / 60) % 60)}:${two(secs % 60)}${micro > 0 ? `.${String(micro).padStart(6, '0')}` : ''}`;
    texts.add(days > 0 ? `${days} day${days === 1 ? '' : 's'}, ${clock}` : clock);
    const parts = [days > 0 ? `days=${days}` : '', secs > 0 ? `seconds=${secs}` : '', micro > 0 ? `microseconds=${micro}` : ''].filter((p) => p !== '');
    texts.add(`datetime.timedelta(${parts.length > 0 ? parts.join(', ') : '0'})`);
  }
  return { texts: [...texts], keys: [scalarKey(new Num(String(seconds)))!] };
}

/** The key a scalar compares by: its type and canonical value. */
function scalarKey(v: Json): string | undefined {
  if (v === null) return 'null';
  if (typeof v === 'boolean' || typeof v === 'string') return `${typeof v}:${v}`;
  if (!(v instanceof Num)) return undefined;
  try {
    return `number:${canonicalNumber(v.text)}`;
  } catch {
    return `number:${v.text}`;
  }
}

/** The keys a logged scalar compares by: a string also as the number, boolean or null it spells. */
function loggedKeys(v: Json): string[] {
  const own = scalarKey(v);
  if (own === undefined) return [];
  if (typeof v !== 'string') return [own];
  const out = [own];
  if (/^-?\d+(\.\d+)?([eE][+-]?\d+)?$/.test(v)) out.push(scalarKey(new Num(v))!);
  if (v === 'true' || v === 'True' || v === 'false' || v === 'False') out.push(`boolean:${v.toLowerCase()}`);
  if (v === 'None') out.push('null');
  return out;
}

/**
 * Names an SDK's logs give their own attempt metadata ("task ... continued as new (run 1 ends",
 * "epoch 2", "attempt 1 of 3", "seq 0"): a scalar of the same name can't be told from it by name, so
 * it isn't looked for by that name (a sentinel still is, by its value).
 */
const METADATA_NAMES = new Set(['run', 'epoch', 'attempt', 'seq']);

/** Every scalar of the values handed: its own key names it, or, for a whole value (or its array's items), the names it was handed with. */
function scalars(handed: readonly HandedValue[], metadata: ReadonlySet<string>): Scalar[] {
  const out: Scalar[] = [];
  const visit = (v: Json, names: readonly string[], inherited: readonly string[], duration: boolean): void => {
    if (Array.isArray(v)) return v.forEach((x) => visit(x, names, inherited, duration));
    // A codec envelope's id (E11, Encodings) is metadata the contract has diagnostics name, never data.
    if (isObject(v)) return Object.entries(v).filter(([k, x]) => !(k === '$codec' && typeof x === 'string' && CODEC_ID.test(x))).forEach(([k, x]) => visit(x, [k, ...inherited], inherited, duration));
    if (typeof v === 'string' && (metadata.has(v) || UUID.test(v) || TIMESTAMP.test(v))) return; // metadata a log may carry
    const sentinel = v instanceof Num && v.text.replace(/\D/g, '').includes(SECRET_DIGITS);
    const shown = v instanceof Num ? v.text : JSON.stringify(v).slice(0, 40);
    const named = names.map(words).filter((w) => w.length > 0 && !(w.length === 1 && METADATA_NAMES.has(w[0]!)));
    const forms = duration && v instanceof Num ? durationForms(v) : { texts: [], keys: [] };
    out.push({ value: v, names: named, texts: [...new Set([...scalarTexts(v), ...forms.texts])], keys: [scalarKey(v)!, ...forms.keys], sentinel, shown });
  };
  for (const h of handed) visit(h.value, [...h.names, ...h.whole], h.names, h.duration === true);
  return out;
}

/** Whether `name`'s words end `key`'s. */
const endsWith = (key: readonly string[], name: readonly string[]): boolean =>
  name.length <= key.length && name.every((w, i) => key[key.length - name.length + i] === w);

/** Whether `text`, from `at`, holds one of the scalar's texts, ending there. */
function holdsAt(text: string, at: number, s: Scalar): boolean {
  return s.texts.some((t) => text.startsWith(t, at) && !GOES_ON.test(text.slice(at + t.length, at + t.length + 2)));
}

/** The scalars a text holds: a sentinel's text as a token anywhere, any scalar's text right after one of its names. */
function scalarsIn(text: string, all: readonly Scalar[]): Array<[Scalar, string]> {
  const out: Array<[Scalar, string]> = [];
  const found = [...text.matchAll(LOG_WORD)].map((m) => ({ word: m[0].toLowerCase(), end: m.index + m[0].length }));
  for (const s of all) {
    if (s.sentinel && s.texts.some((t) => [...text.matchAll(new RegExp(t.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'), 'g'))].some((m) => !WENT_ON.test(text.slice(Math.max(0, m.index - 2), m.index)) && holdsAt(text, m.index, s)))) {
      out.push([s, s.shown]);
    }
    for (const name of s.names) {
      for (let i = 0; i + name.length <= found.length; i++) {
        if (!name.every((w, j) => found[i + j]!.word === w)) continue;
        PAIR.lastIndex = found[i + name.length - 1]!.end;
        if (PAIR.exec(text) !== null && holdsAt(text, PAIR.lastIndex, s)) out.push([s, `${name.join('_')}=${s.shown}`]);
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
  for (const list of Object.values(scenario.handlers)) flatInstructions(list).forEach(add);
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
  const handed = scenarioValues(scenario);
  handed.forEach((h) => leaves(h.value));
  const patterns = [...structures.keys()].flatMap((k) => texts(parseJson(k)).filter((t) => t.length >= 8).map((t) => [t, structures.get(k)!] as const));
  const all = scalars(handed, names);
  const byKey = new Map<string, Scalar[]>();
  for (const s of all) for (const k of new Set(s.keys)) byKey.set(k, [...(byKey.get(k) ?? []), s]);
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
    // Scalars: each field by its key and value, the message and each text field by what they say.
    const textual: Array<[string, string]> = [[r.message, 'in its message']];
    const fields = (v: Json, path: string[]): void => {
      if (Array.isArray(v)) return v.forEach((x) => fields(x, path));
      if (isObject(v)) return Object.entries(v).forEach(([k, x]) => fields(x, [...path, k]));
      const where = path.length === 0 ? 'its fields' : path.join('.');
      if (typeof v === 'string') textual.push([v, `in the field ${where}`]);
      const key = words(path[path.length - 1] ?? '');
      for (const s of loggedKeys(v).flatMap((k) => byKey.get(k) ?? [])) {
        if (s.sentinel) found.push(`the value ${s.shown} as the field ${where}`);
        const name = s.names.find((n) => endsWith(key, n));
        if (name !== undefined) found.push(`the value ${name.join('_')}=${s.shown} as the field ${where}`);
      }
    };
    fields(r.fields, []);
    for (const [text, where] of textual) for (const [, shown] of scalarsIn(text, all)) found.push(`the value ${shown} ${where}`);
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
