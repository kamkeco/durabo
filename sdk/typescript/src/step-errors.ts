// Step failures in checkpoints. A step's checkpoint value is an envelope: {"ok": value}, or
// {"error": record} for a failure the handler survived (caught and moved past). A replay throws the
// failure again without running the step, and the handler must see what it saw the first time:
//
// - A thrown JSON primitive (a string, a safe finite number, a boolean, null) stays itself.
// - An instance of a registered class keeps its class, name, message, own enumerable properties
//   (as [key, JSON text] pairs: jsonb would reorder object keys), cause and (AggregateError)
//   errors, the last two recorded the same way. The built-in errors and
//   Ripresa's are registered; registerError() adds yours. The first run throws the original, a
//   replay a rebuilt one (made from the class's prototype, without running its constructor).
// - Anything else (an unregistered class, a symbol, a function, a plain object, a property JSON
//   can't carry exactly such as a Date, a getter anywhere (a name, a message, an entry of errors),
//   a Proxy, a cycle, an object, array or errors list held twice anywhere in the failure, a
//   record over 64 KiB) reaches the handler as a StepError with the original's type and message,
//   on the first run too, so both runs take the same branch. The log names the class to register.
//   Each record is rebuilt at once and compared with the original (STATUS, SDK durable API):
//   anything that differs makes it a StepError too.
//
// A record this code can't rebuild any more (its class was renamed or not registered) is
// nondeterminism: the run quarantines the task.

import { types } from 'node:util';

import {
  NonRetryableError, ProtocolMismatchError, ResultTimeoutError, RipresaError, SDK_TYPES, StepError, StepTimeoutError, TaskCancelledError,
  TaskFailedError, ValueProfileError,
} from './errors.ts';
import { checkText, encodeJson, type JsonValue, MAX_DEPTH, MAX_ERROR_BYTES } from './profile.ts';
import { bounded, guard, messageOf, prop, textProp, typeOf } from './safe.ts';

type ErrorClass = abstract new (...args: never[]) => Error;
type Rec = { [key: string]: JsonValue };

const classes = new Map<string, ErrorClass>();
const keyOf = new Map<object, string>();

/**
 * Lets a step failure of class `cls` replay as itself: same class (`instanceof` works), name,
 * message, own enumerable properties, cause and errors. `name` is the key stored in checkpoints
 * (default: the class name): keep it stable, a checkpoint whose class isn't registered quarantines
 * its task. Built-in errors and Ripresa's are registered already.
 */
export function registerError(cls: ErrorClass, name: string = cls.name): void {
  if (typeof cls !== 'function' || !(cls === Error || cls.prototype instanceof Error)) throw new RipresaError('registerError takes a class that extends Error');
  checkText('registerError name', name, 200);
  const known = classes.get(name);
  if (known !== undefined && known !== cls) throw new RipresaError(`registerError: another class is registered as ${JSON.stringify(name)}`);
  const key = keyOf.get(cls.prototype);
  if (key !== undefined && key !== name) throw new RipresaError(`registerError: this class is registered as ${JSON.stringify(key)} already`);
  classes.set(name, cls);
  keyOf.set(cls.prototype, name);
}

for (const cls of [Error, TypeError, RangeError, SyntaxError, ReferenceError, EvalError, URIError, AggregateError]) registerError(cls);
for (const cls of [
  RipresaError, NonRetryableError, StepTimeoutError, ValueProfileError, ProtocolMismatchError, StepError, TaskFailedError,
  TaskCancelledError, ResultTimeoutError,
]) {
  registerError(cls);
}

/** Why a failure can't be recorded exactly: words for the log, never a value. */
class Inexact extends Error {}

/** A recorded failure this code can't rebuild. */
export class Unrebuildable extends Error {}

const MAX_NESTED = 8;
const STACK_BYTES = 8000;

export interface RecordedFailure {
  /** The checkpoint value: {"error": record}, the record at most 64 KiB. */
  readonly json: string;
  /** What the handler gets, now and on replay: the original, or a StepError. */
  readonly thrown: unknown;
  /** Set when `thrown` is a StepError: the original's type and why it can't be replayed (no values). */
  readonly inexact?: { readonly type: string; readonly why: string };
}

/** Records a step failure for its checkpoint, and decides what the handler gets. Never throws. */
export function recordFailure(err: unknown): RecordedFailure {
  let why: string;
  try {
    return { json: envelope(err, true), thrown: err };
  } catch (e) {
    why = e instanceof Inexact ? e.message : 'reading it threw';
  }
  if (why === 'over 64 KiB') {
    try {
      return { json: envelope(err, false), thrown: err }; // without stacks
    } catch {
      // it stays a StepError
    }
  }
  const type = typeOf(err);
  // It keeps the original's retryability, on replays too (re-review R7).
  const retryable = !guard(() => err instanceof NonRetryableError || err instanceof ValueProfileError, false);
  const step = new StepError(type, messageOf(err, 8000), retryable);
  return { json: stepErrorEnvelope(step), thrown: step, inexact: { type, why } };
}

/** The record of a StepError the SDK made: built field by field, so it can't fail. */
function stepErrorEnvelope(step: StepError): string {
  const properties: Array<[string, string]> = [['name', '"StepError"'], ['type', JSON.stringify(step.type)]];
  if (step.retryable === false) properties.push(['retryable', 'false']);
  const rec: Rec = { type: 'StepError', message: step.message, class: 'StepError', properties };
  const stack = guard(() => step.stack, undefined);
  if (typeof stack === 'string') rec.stack = bounded(stack, STACK_BYTES);
  try {
    return `{"error":${encodeJson('step error', rec, MAX_ERROR_BYTES)}}`;
  } catch {
    return '{"error":{"type":"StepError","message":"","class":"StepError","properties":[["name","\\"StepError\\""],["type","\\"unknown\\""]]}}';
  }
}

function envelope(err: unknown, stacks: boolean): string {
  // One identity set for the whole failure graph (re-reviews R3-1, R4-1): see enter().
  const rec = record(err, 0, new Set(), stacks);
  let text: string;
  try {
    text = encodeJson('step error', rec, MAX_ERROR_BYTES);
  } catch {
    throw new Inexact('over 64 KiB');
  }
  // What a replay will throw, compared with the original now.
  let rebuilt: unknown;
  try {
    rebuilt = rebuildFailure(JSON.parse(text));
  } catch {
    throw new Inexact('its record doesn\'t rebuild');
  }
  if (!sameFailure(err, rebuilt, 0)) throw new Inexact('a replay would rebuild it differently');
  return `{"error":${text}}`;
}

/** The value `obj` has for `key`, own or inherited, read from its descriptor: a getter is Inexact. */
function dataProp(obj: object, key: string): unknown {
  for (let o: object | null = obj; o !== null; o = Object.getPrototypeOf(o) as object | null) {
    const d = Object.getOwnPropertyDescriptor(o, key);
    if (d === undefined) continue;
    if (!('value' in d)) throw new Inexact(`its ${key} is a getter`);
    return d.value;
  }
  return undefined;
}

/**
 * Whether `b`, rebuilt from the record, is what a handler reads of `a`: the same prototype, name,
 * message, cause and errors, and the same enumerable properties in the same order. Reads data
 * properties only: record() refused getters and proxies.
 */
function sameFailure(a: unknown, b: unknown, depth: number): boolean {
  if (typeof a !== 'object' || a === null) return Object.is(a, b);
  if (typeof b !== 'object' || b === null || depth > MAX_NESTED + 1) return false;
  if (Object.getPrototypeOf(a) !== Object.getPrototypeOf(b)) return false;
  if (!Object.is(dataProp(a, 'name'), dataProp(b, 'name')) || !Object.is(dataProp(a, 'message'), dataProp(b, 'message'))) return false;
  for (const k of ['cause', 'errors']) {
    const da = Object.getOwnPropertyDescriptor(a, k);
    const db = Object.getOwnPropertyDescriptor(b, k);
    if (da === undefined || db === undefined || da.enumerable === true || db.enumerable === true) {
      if ((da === undefined) !== (db === undefined) || da?.enumerable !== db?.enumerable) return false;
      continue; // absent from both, or an enumerable property compared below
    }
    if (k === 'cause' && !sameFailure(da.value, db.value, depth + 1)) return false;
    if (k === 'errors') {
      const la = da.value as unknown[];
      const lb = db.value as unknown;
      if (!Array.isArray(lb) || la.length !== lb.length || !la.every((e, i) => sameFailure(e, lb[i], depth + 1))) return false;
    }
  }
  const keys = Object.keys(a);
  const others = Object.keys(b);
  return keys.length === others.length && keys.every((k, i) => k === others[i] && sameJson((a as Rec)[k], (b as Rec)[k]));
}

/** Deep equality of JSON values, key order included; -0 differs from 0. */
function sameJson(a: unknown, b: unknown): boolean {
  if (typeof a !== 'object' || a === null || typeof b !== 'object' || b === null) return Object.is(a, b);
  if (Array.isArray(a) !== Array.isArray(b) || Object.getPrototypeOf(a) !== Object.getPrototypeOf(b)) return false;
  const ka = Object.keys(a);
  const kb = Object.keys(b);
  return ka.length === kb.length && ka.every((k, i) => k === kb[i] && sameJson((a as Rec)[k], (b as Rec)[k]));
}

/**
 * Enters a container of the failure (an error, an errors list, an object or array in a property)
 * into the failure's one identity set, before it's traversed (re-reviews R3-1, R4-1). A second
 * reference to it, from any property, cause or errors list and in any traversal order, would come
 * back as a copy on replay: Inexact, so the handler gets a StepError on the first run too.
 */
function enter(graph: Set<object>, obj: object, what: string): void {
  if (graph.has(obj)) throw new Inexact(`${what} held twice (a replay would make two copies)`);
  graph.add(obj);
}

function record(value: unknown, depth: number, graph: Set<object>, stacks: boolean): Rec {
  switch (typeof value) {
    case 'string':
      return { type: 'string', message: bounded(value, 1000), value: exact(value, 0, graph) };
    case 'number':
    case 'boolean':
      return { type: typeof value, message: String(value), value: exact(value, 0, graph) };
    case 'object':
      if (value === null) return { type: 'null', message: 'null', value: null };
      break;
    default:
      throw new Inexact(`a thrown ${typeof value}`);
  }
  const obj = value as object;
  if (types.isProxy(obj)) throw new Inexact('a Proxy, whose traps a replay wouldn\'t have');
  enter(graph, obj, 'an error');
  if (depth > MAX_NESTED) throw new Inexact(`causes nested deeper than ${MAX_NESTED}`);
  const proto = Object.getPrototypeOf(obj) as object | null;
  const key = proto === null ? undefined : keyOf.get(proto);
  if (key === undefined) {
    const name = textProp(prop(proto, 'constructor'), 'name');
    throw new Inexact(`its class${name ? ` ${bounded(name, 100)}` : ''} isn't registered (registerError)`);
  }
  const name = dataProp(obj, 'name');
  const message = dataProp(obj, 'message');
  if (typeof name !== 'string' || typeof message !== 'string') throw new Inexact('a name or message that isn\'t a string');
  // The errors the SDK makes are stored with the shared snake_case types (STATUS, SDK round 3).
  const out: Rec = { type: SDK_TYPES.get(proto as object) ?? (exact(name, 0, graph) as string), message: exact(message, 0, graph) as string, class: key };
  const properties: Array<[string, string]> = [];
  for (const k of Reflect.ownKeys(obj)) {
    if (typeof k === 'symbol') throw new Inexact('a property keyed by a symbol');
    const d = Object.getOwnPropertyDescriptor(obj, k) as PropertyDescriptor;
    const label = `property ${bounded(k, 100)}`;
    if (k === 'stack' && !d.enumerable) {
      // An accessor of V8's own in recent versions; not part of what must replay exactly.
      const stack = stacks ? guard(() => (obj as { stack?: unknown }).stack, undefined) : undefined;
      if (typeof stack === 'string') out.stack = bounded(stack, STACK_BYTES);
      continue;
    }
    if (!('value' in d)) throw new Inexact(`${label} is a getter`);
    if (k === 'message' && !d.enumerable) {
      // recorded above
    } else if (k === 'cause' && !d.enumerable) {
      out.cause = record(d.value, depth + 1, graph, false);
    } else if (k === 'errors' && !d.enumerable && Array.isArray(d.value)) {
      // Each entry through its descriptor (re-review R3-1): a getter would give the record one
      // value and the handler another. The list is in the graph too (re-review R4-1): a property,
      // a cause's property or another errors list holding it would get a copy on replay.
      const list = d.value as unknown[];
      if (types.isProxy(list) || Object.getPrototypeOf(list) !== Array.prototype) throw new Inexact('an errors list that isn\'t a plain array');
      enter(graph, list, 'an errors list');
      if (Reflect.ownKeys(list).length !== list.length + 1) throw new Inexact('an errors list with holes or extra properties');
      const errors: Rec[] = [];
      for (let i = 0; i < list.length; i += 1) {
        const entry = Object.getOwnPropertyDescriptor(list, i);
        if (entry === undefined) throw new Inexact('a sparse errors list');
        if (!('value' in entry)) throw new Inexact('an entry of errors that is a getter');
        errors.push(record(entry.value, depth + 1, graph, false));
      }
      out.errors = errors;
    } else if (!d.enumerable) {
      throw new Inexact(`${label} isn't enumerable`);
    } else {
      properties.push([k, JSON.stringify(exact(d.value, 0, graph))]);
    }
  }
  if (properties.length > 0) out.properties = properties;
  return out;
}

/**
 * `value` if JSON carries it exactly (same types, same structure, no shared objects, no -0);
 * throws Inexact otherwise. `graph` is the failure's identity set (enter), `path` the objects the
 * value is nested in (to name a cycle).
 */
function exact(value: unknown, level: number, graph: Set<object>, path: Set<object> = new Set()): JsonValue {
  switch (typeof value) {
    case 'string':
      if (value.includes('\u0000') || /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/.test(value)) {
        throw new Inexact('a string PostgreSQL can\'t store (NUL or a lone surrogate)');
      }
      return value;
    case 'number':
      if (!Number.isFinite(value) || Math.abs(value) > Number.MAX_SAFE_INTEGER) throw new Inexact('a number JSON can\'t carry exactly');
      if (Object.is(value, -0)) throw new Inexact('-0, which JSON carries as 0');
      return value;
    case 'boolean':
      return value;
    case 'object':
      if (value === null) return null;
      break;
    default:
      throw new Inexact(`a property holding a ${typeof value}`);
  }
  const obj = value as object;
  if (types.isProxy(obj)) throw new Inexact('a Proxy in a property');
  if (level >= MAX_DEPTH) throw new Inexact(`properties nested deeper than ${MAX_DEPTH}`);
  if (path.has(obj)) throw new Inexact('a cycle in a property');
  enter(graph, obj, 'an object or array');
  path.add(obj);
  const proto = Object.getPrototypeOf(obj) as unknown;
  if (Array.isArray(obj) && proto === Array.prototype) {
    const out: JsonValue[] = [];
    for (let i = 0; i < obj.length; i += 1) {
      const d = Object.getOwnPropertyDescriptor(obj, i);
      if (d === undefined) throw new Inexact('a sparse array in a property');
      if (!('value' in d)) throw new Inexact('an array element that is a getter');
      out.push(exact(d.value, level + 1, graph, path));
    }
    if (Reflect.ownKeys(obj).length !== obj.length + 1) throw new Inexact('an array with extra properties');
    path.delete(obj);
    return out;
  }
  if (proto !== Object.prototype) throw new Inexact('a property holding an object of a class (a Date, a Map...)');
  const out: Rec = {};
  for (const k of Reflect.ownKeys(obj)) {
    const d = typeof k === 'string' ? Object.getOwnPropertyDescriptor(obj, k) : undefined;
    if (d === undefined || !('value' in d) || !d.enumerable) throw new Inexact('an object with a getter, a symbol key or a hidden property');
    Object.defineProperty(out, k, { value: exact(d.value, level + 1, graph, path), enumerable: true, writable: true, configurable: true });
  }
  path.delete(obj);
  return out;
}

/** What a replay throws for a recorded step failure; Unrebuildable if this code can't rebuild it. */
export function rebuildFailure(rec: unknown, depth = 0): unknown {
  if (typeof rec !== 'object' || rec === null || Array.isArray(rec)) throw new Unrebuildable('the step failure record isn\'t an object');
  const r = rec as Record<string, unknown>;
  if (depth > MAX_NESTED + 1) throw new Unrebuildable('the step failure record nests too deep');
  if (!Object.hasOwn(r, 'class')) {
    const v = r.value;
    if (Object.hasOwn(r, 'value') && (v === null || typeof v === 'string' || typeof v === 'number' || typeof v === 'boolean')) return v;
    throw new Unrebuildable('the step failure record has neither a class nor a value');
  }
  const key = r.class;
  const cls = typeof key === 'string' ? classes.get(key) : undefined;
  if (cls === undefined) throw new Unrebuildable(`its class ${typeof key === 'string' ? bounded(key, 200) : '?'} isn't registered (registerError)`);
  const type = typeof r.type === 'string' ? r.type : 'Error';
  const message = typeof r.message === 'string' ? r.message : '';
  // A native error (util.types.isNativeError) of the class, without running its constructor (re-review
  // R1): own enumerable properties, message, cause and errors come back; private fields can't.
  const proto = cls.prototype as object;
  const native = proto === Error.prototype || Object.prototype.isPrototypeOf.call(Error.prototype, proto);
  const err = (native ? Reflect.construct(Error, [], cls) : Object.create(proto)) as Error;
  const define = (k: string, v: unknown, enumerable: boolean): void => {
    Object.defineProperty(err, k, { value: v, writable: true, configurable: true, enumerable });
  };
  define('stack', typeof r.stack === 'string' ? r.stack : `${type}: ${message}\n    (replayed from a checkpoint)`, false);
  define('message', message, false);
  if (Object.hasOwn(r, 'cause')) define('cause', rebuildFailure(r.cause, depth + 1), false);
  if (Array.isArray(r.errors)) define('errors', r.errors.map((e: unknown) => rebuildFailure(e, depth + 1)), false);
  const props = r.properties ?? [];
  if (!Array.isArray(props)) throw new Unrebuildable('the step failure record\'s properties aren\'t a list');
  for (const pair of props as unknown[]) {
    if (!Array.isArray(pair) || typeof pair[0] !== 'string' || typeof pair[1] !== 'string') throw new Unrebuildable('a property that isn\'t a [key, JSON text] pair');
    let v: unknown;
    try {
      v = JSON.parse(pair[1]) as unknown;
    } catch {
      throw new Unrebuildable('a property whose JSON text doesn\'t parse');
    }
    define(pair[0], v, true);
  }
  let name: unknown;
  try {
    name = err.name;
  } catch {
    name = undefined;
  }
  if (name !== type && SDK_TYPES.get(proto) !== type) define('name', type, false);
  return err;
}
