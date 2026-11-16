// Loading scenarios and runners: conformance/scenarios/<area>/<name>.json, validated against
// conformance/schema/scenario.schema.json by the small JSON Schema checker below (the subset of
// draft 2020-12 the schema uses), with the defaults filled in.

import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';

import { checkPlainNumbers, expandRepeats, isObject, type Json, type JsonObject, Num, parseJson, toPlain } from './json.ts';
import type { KnownEntry } from './known.ts';

export const ROOT = fileURLToPath(new URL('../../../../', import.meta.url));
export const CONFORMANCE = join(ROOT, 'conformance');

/** The clock-step limitation of I2's time comparisons (docs/spec/invariant-catalog.ts, header). */
const CLOCK_BACK = "the scenario steps the database clock back, and I2's time comparisons assume a clock that doesn't run backwards";
/**
 * Scenarios that leave data the specification's invariant catalog flags, on purpose: the invariants
 * each opts out of at the test's teardown, and why (e2e/README.md, invariants).
 */
export const CATALOG_OPT_OUTS: Readonly<Record<string, { readonly ids: readonly string[]; readonly why: string }>> = {
  'codec/malformed-stored-values': {
    ids: ['I2', 'I8'],
    why: 'the scenario stores values outside the profile behind the engine, with no attempt behind them, to see each runner quarantine them',
  },
  'fencing/clock-back-after-takeover': { ids: ['I2'], why: CLOCK_BACK },
  'tick/one-bad-row': { ids: ['I8'], why: "the scenario writes a retry policy tick can't read behind the engine, to see tick quarantine that row and carry on (T24)" },
  'fencing/clock-jumps-back': { ids: ['I2'], why: CLOCK_BACK },
  'waits/replay-result-row-missing': {
    ids: ['I3'],
    why: "the scenario deletes one of a resolved child wait's recorded rows behind the engine, to see each runner refuse the rows its record doesn't fit (I3's check 5 flags them)",
  },
};

export interface Worker {
  queues: string[];
  concurrency: number;
  lease_ms: number;
  poll_ms: number;
  shutdown_grace_ms: number;
  /** E07 (T26): the SDK's listener on, poll_ms its safety poll; absent: poll-only. */
  wake_ups?: boolean;
}

export interface Scenario {
  file: string;
  id: string;
  title: string;
  guarantees: string[];
  /** Error types the handlers raise; each runner maps them to a native error class. */
  errorTypes: string[];
  pending?: { waits_for: string; reason?: string };
  requires: string[];
  /** The SDK APIs beyond the core the scenario needs (`needs`, API_NAMES): a runner whose SDK doesn't ship one doesn't play it. */
  needs: string[];
  /** The unit of the SDK duration API the scenario is for (a fraction of a millisecond), when it matters: see plays(). */
  durationUnit?: DurationUnit;
  clock: string;
  queues: Record<string, JsonObject>;
  worker: Worker;
  handlers: Record<string, Json[]>;
  tasks: Record<string, { queue: string; task: string; payload: Json; options: Json }>;
  script: JsonObject[];
  expect: Record<string, JsonObject>;
  ignore: Record<string, string>;
}

export interface RunnerSpec {
  name: string;
  description: string;
  /** Run from the repository root; "node" means the suite's own Node. */
  command: string[];
  /** Environment variables the process gets beyond the suite's own (an SDK mutation's switch). */
  env?: Record<string, string>;
  reference: boolean;
  /** A path that must exist for the runner to be available (its SDK), relative to the root. */
  requires?: string;
  /** The SDK's package file (package.json, pyproject.toml), relative to the root: its version. */
  sdk?: string;
  /**
   * Discrepancies reported against the SDK (harness/known.ts): each forgives exactly the differences
   * it lists in one task's history, never a safety finding, and fails once they are gone, so the
   * entry goes when the SDK is fixed.
   */
  known?: KnownEntry[];
  /** Scenarios the SDK can't run yet, each with the reason (an API it doesn't have): not run. */
  pending?: Record<string, string>;
  /**
   * Why the runner doesn't run behind a transaction pooler (RIPRESA_TEST_POOLER_URL), when it
   * doesn't: then such a run leaves it out, as `available` says.
   */
  transaction_pooler?: string;
  /** The unit the SDK's duration API takes: `ms` (refuses a fraction) or `s` (rounds it up to whole milliseconds). */
  duration_unit?: DurationUnit;
  /**
   * The APIs beyond the core its SDK ships (API_NAMES; STATUS, "Release gate 4 counts the APIs an
   * SDK ships"): a scenario that needs another is outside its suite, neither run, pending nor known.
   */
  ships?: string[];
  /** For each API a scenario needs that the SDK doesn't ship yet: the version that brings it, and why. */
  ships_later?: Record<string, string>;
}

export type DurationUnit = 'ms' | 's';

/**
 * Whether a runner plays a scenario at all: a scenario written for one duration unit is played by
 * the runners whose SDK API takes it, and by the reference runner, which emulates both (it is told
 * the unit in its start command). Not pending for the others: it doesn't apply to their API. And a
 * scenario that needs an API the runner's SDK doesn't ship (missingApis), or one this run's route
 * can't carry (unroutedApis), is outside its suite.
 */
export function plays(runner: RunnerSpec, scenario: Scenario, route: Route = currentRoute()): boolean {
  return missingApis(runner, scenario).length === 0 && unroutedApis(scenario, route).length === 0
    && (scenario.durationUnit === undefined || runner.reference || (runner.duration_unit ?? 'ms') === scenario.durationUnit);
}

/**
 * How the processes under test reach the server in this run: `direct`, or through a transaction
 * pooler (RIPRESA_TEST_POOLER_URL; CI's `pgbouncer` job, e2e/README.md).
 */
export type Route = 'direct' | 'transaction_pooler';

export function currentRoute(): Route {
  return process.env.RIPRESA_TEST_POOLER_URL ? 'transaction_pooler' : 'direct';
}

/**
 * The APIs that need a session of their own, which a transaction pooler doesn't keep: E07's listener
 * (`wake_ups`) LISTENs and holds its arm on one, "a direct or session-pooled connection, never a
 * transaction pooler", and behind one a worker runs poll-only (core contract, "Notifications (E07)",
 * the listener, and "Poll-only mode"). An SDK that ships one still ships it behind a pooler, through
 * another route (the Python SDK's `listener_dsn`), which a run behind one doesn't give its runners.
 */
export const SESSION_APIS: readonly string[] = ['wake_ups'];

/**
 * The APIs a scenario needs that this run's route can't carry (SESSION_APIS behind a transaction
 * pooler): the scenario is outside every runner's suite in such a run, as it would be for an SDK
 * that doesn't ship them (release gate 4's rule, applied to the route), and runs where a runner
 * listens. What a runner ships (`ships`, coverage.e2e.ts) doesn't depend on the route.
 */
export function unroutedApis(scenario: Scenario, route: Route = currentRoute()): string[] {
  return route === 'transaction_pooler' ? scenario.needs.filter((api) => SESSION_APIS.includes(api)) : [];
}

/**
 * The APIs a scenario needs that the runner's SDK doesn't ship (runners.json `ships`): the scenario is
 * outside that runner's suite, as release gate 4 counts the APIs an SDK's version has. The reference
 * runner declares them too, and must ship every one (coverage.e2e.ts).
 */
export function missingApis(runner: RunnerSpec, scenario: Scenario): string[] {
  return scenario.needs.filter((api) => !(runner.ships ?? []).includes(api));
}

const schema = parseJson(readFileSync(join(CONFORMANCE, 'schema', 'scenario.schema.json'), 'utf8')) as JsonObject;

/** The APIs a scenario may need (the schema's `needs`): beyond the core instructions every SDK maps. */
export const API_NAMES: readonly string[] = (((schema.properties as JsonObject).needs as JsonObject).items as JsonObject).enum as string[];

function resolveRef(ref: string): JsonObject {
  let node: Json = schema;
  for (const part of ref.replace(/^#\//, '').split('/')) node = isObject(node) ? (node[part] ?? null) : null;
  if (!isObject(node)) throw new Error(`schema: unresolved ${ref}`);
  return node;
}

function typeOf(value: Json): string {
  if (value === null) return 'null';
  if (value instanceof Num) return Number.isInteger(Number(value.text)) && !/[.eE]/.test(value.text) ? 'integer' : 'number';
  if (Array.isArray(value)) return 'array';
  return typeof value === 'object' ? 'object' : typeof value;
}

/** Problems with `value` against `node`, as "path: what" lines; empty when it conforms. */
export function validate(value: Json, node: Json = schema, path = '$'): string[] {
  if (node === true || node === null || !isObject(node)) return [];
  const out: string[] = [];
  const s = node;
  if (typeof s.$ref === 'string') out.push(...validate(value, resolveRef(s.$ref), path));
  if (s.type !== undefined) {
    const types = (Array.isArray(s.type) ? s.type : [s.type]) as string[];
    const t = typeOf(value);
    if (!types.some((x) => x === t || (x === 'number' && t === 'integer'))) out.push(`${path}: must be ${types.join(' or ')}`);
  }
  if (s.const !== undefined && JSON.stringify(toPlain(s.const)) !== JSON.stringify(toPlain(value))) out.push(`${path}: must be ${JSON.stringify(toPlain(s.const))}`);
  if (Array.isArray(s.enum) && !s.enum.some((e) => JSON.stringify(toPlain(e)) === JSON.stringify(toPlain(value)))) {
    out.push(`${path}: must be one of ${s.enum.map((e) => JSON.stringify(toPlain(e))).join(', ')}`);
  }
  if (typeof value === 'string') {
    if (typeof s.pattern === 'string' && !new RegExp(s.pattern, 'u').test(value)) out.push(`${path}: must match ${s.pattern}`);
    if (s.minLength instanceof Num && [...value].length < Number(s.minLength.text)) out.push(`${path}: too short`);
    if (s.maxLength instanceof Num && [...value].length > Number(s.maxLength.text)) out.push(`${path}: too long`);
  }
  if (value instanceof Num) {
    if (s.minimum instanceof Num && Number(value.text) < Number(s.minimum.text)) out.push(`${path}: below ${s.minimum.text}`);
    if (s.maximum instanceof Num && Number(value.text) > Number(s.maximum.text)) out.push(`${path}: above ${s.maximum.text}`);
  }
  if (Array.isArray(value)) {
    if (s.minItems instanceof Num && value.length < Number(s.minItems.text)) out.push(`${path}: needs ${s.minItems.text} item(s)`);
    if (s.uniqueItems === true && new Set(value.map((v) => JSON.stringify(toPlain(v)))).size !== value.length) out.push(`${path}: items must be unique`);
    if (s.items !== undefined) value.forEach((v, i) => out.push(...validate(v, s.items!, `${path}[${i}]`)));
  }
  if (isObject(value)) {
    const props = isObject(s.properties) ? s.properties : {};
    for (const key of (Array.isArray(s.required) ? s.required : []) as string[]) if (!(key in value)) out.push(`${path}: ${key} is required`);
    for (const [key, v] of Object.entries(value)) {
      if (s.propertyNames !== undefined) out.push(...validate(key, s.propertyNames, `${path}.${key} (name)`));
      if (key in props) out.push(...validate(v, props[key]!, `${path}.${key}`));
      else if (s.additionalProperties === false) out.push(`${path}: unknown key ${key}`);
      else if (s.additionalProperties !== undefined) out.push(...validate(v, s.additionalProperties, `${path}.${key}`));
    }
  }
  if (Array.isArray(s.allOf)) for (const sub of s.allOf) out.push(...validate(value, sub, path));
  if (Array.isArray(s.anyOf) && !s.anyOf.some((sub) => validate(value, sub, path).length === 0)) out.push(`${path}: matches none of anyOf`);
  if (Array.isArray(s.oneOf) && s.oneOf.filter((sub) => validate(value, sub, path).length === 0).length !== 1) out.push(`${path}: must match exactly one of oneOf`);
  if (s.if !== undefined && validate(value, s.if, path).length === 0 && s.then !== undefined) out.push(...validate(value, s.then, path));
  return out;
}

function str(value: Json | undefined, fallback: string): string {
  return typeof value === 'string' ? value : fallback;
}

function int(value: Json | undefined, fallback: number): number {
  return value instanceof Num ? Number(value.text) : fallback;
}
/**
 * A handler's instructions with every patch's branches after the patch itself, recursively (E11's
 * `patch`: `new` and `old` are instruction lists run in its place).
 */
export function flatInstructions(list: readonly Json[]): JsonObject[] {
  return list.filter(isObject).flatMap((ins) => [ins, ...(ins.op === 'patch'
    ? flatInstructions([...(Array.isArray(ins.new) ? ins.new : []), ...(Array.isArray(ins.old) ? ins.old : [])]) : [])]);
}

/**
 * The handler key a task runs (E11): its name, or `<name>@<version>` for a version above 1, from
 * the enqueue options' (or a spawn's) `handler_version`.
 */
export function handlerKey(task: string, options: Json | undefined): string {
  const v = isObject(options ?? null) ? (options as JsonObject).handler_version : undefined;
  return v instanceof Num && v.text !== '1' ? `${task}@${v.text}` : task;
}



/** Reads and checks one scenario file; throws with every problem found. */
export function loadScenario(file: string): Scenario {
  const raw = parseJson(readFileSync(file, 'utf8'), file);
  const id = relative(join(CONFORMANCE, 'scenarios'), file).replace(/\\/g, '/').replace(/\.json$/, '');
  const problems = validate(raw);
  if (isObject(raw) && raw.id !== id) problems.push(`$.id: must be ${JSON.stringify(id)}, the file's path`);
  if (problems.length > 0 || !isObject(raw)) throw new Error(`${id}: does not match the scenario schema:\n  ${problems.join('\n  ')}`);
  for (const key of ['handlers', 'tasks', 'expect', 'queues'] as const) checkPlainNumbers(raw[key] ?? null, `${id}: $.${key}`);
  // Long strings written short ($repeat), expanded here once: runners never see the tag.
  try {
    for (const key of ['handlers', 'tasks', 'expect'] as const) raw[key] = expandRepeats(raw[key] ?? null, `$.${key}`);
  } catch (error) {
    throw new Error(`${id}: ${(error as Error).message}`);
  }
  const tasks: Scenario['tasks'] = {};
  for (const [alias, t] of Object.entries(raw.tasks as JsonObject)) {
    const task = t as JsonObject;
    tasks[alias] = { queue: str(task.queue, ''), task: str(task.task, ''), payload: task.payload ?? null, options: task.options ?? null };
  }
  const worker = (raw.worker ?? {}) as JsonObject;
  const queues = [...new Set(Object.values(tasks).map((t) => t.queue))].sort();
  const script = raw.script as JsonObject[];
  // A child a handler spawned is <parent alias>/<spawn name>: its root must be a task of the scenario.
  const known = (alias: string): boolean => alias.split('/')[0]! in tasks;
  for (const [k, action] of script.entries()) {
    const task = action.task;
    if (typeof task === 'string' && !known(task)) problems.push(`$.script[${k}]: unknown task ${task}`);
  }
  for (const alias of Object.keys(raw.expect as JsonObject)) if (!known(alias)) problems.push(`$.expect: unknown task ${alias}`);
  const errorTypes = (raw.error_types ?? []) as string[];
  for (const [task, list] of Object.entries(raw.handlers as JsonObject)) {
    for (const [k, ins] of flatInstructions(list as Json[]).entries()) {
      const members = Array.isArray(ins.steps) ? (ins.steps as JsonObject[]) : [ins];
      for (const m of members) {
        const error = (isObject(m.raises ?? null) ? (m.raises as JsonObject).error : m.error) as JsonObject | undefined;
        if (isObject(error ?? null) && !errorTypes.includes(String(error!.type))) {
          problems.push(`$.handlers.${task}[${k}]: error type ${String(error!.type)} is not in $.error_types`);
        }
      }
      if (members.length > 1 && new Set(members.map((m) => m.name)).size !== members.length) {
        problems.push(`$.handlers.${task}[${k}]: a group's steps need names of their own`);
      }
    }
  }
  // Typed API arguments are milliseconds; only timestamps inside values carry microseconds (scenario-format.md).
  const subMillisecond = (v: Json | undefined): boolean => typeof v === 'string' && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{4,}(Z|[+-]\d{2}:\d{2})$/.test(v);
  for (const [task, list] of Object.entries(raw.handlers as JsonObject)) {
    for (const [k, ins] of (list as JsonObject[]).entries()) {
      if (subMillisecond(ins.until)) problems.push(`$.handlers.${task}[${k}].until: a typed API argument has at most millisecond precision`);
    }
  }
  for (const [alias, t] of Object.entries(raw.tasks as JsonObject)) {
    const options = (t as JsonObject).options;
    if (isObject(options ?? null) && subMillisecond((options as JsonObject).run_at)) problems.push(`$.tasks.${alias}.options.run_at: a typed API argument has at most millisecond precision`);
  }
  if (problems.length > 0) throw new Error(`${id}:\n  ${problems.join('\n  ')}`);
  const pending = isObject(raw.pending ?? null) ? (raw.pending as JsonObject) : undefined;
  return {
    file,
    id,
    title: str(raw.title, id),
    guarantees: raw.guarantees as string[],
    errorTypes,
    ...(pending === undefined ? {} : { pending: { waits_for: str(pending.waits_for, ''), ...(typeof pending.reason === 'string' ? { reason: pending.reason } : {}) } }),
    requires: (raw.requires ?? []) as string[],
    needs: (raw.needs ?? []) as string[],
    ...(raw.duration_unit === 'ms' || raw.duration_unit === 's' ? { durationUnit: raw.duration_unit } : {}),
    clock: str(raw.clock, '2030-01-01T00:00:00.000Z'),
    queues: (raw.queues ?? {}) as Record<string, JsonObject>,
    worker: {
      queues: Array.isArray(worker.queues) ? (worker.queues as string[]) : queues,
      concurrency: int(worker.concurrency, 1),
      lease_ms: int(worker.lease_ms, 30_000),
      poll_ms: int(worker.poll_ms, 20),
      shutdown_grace_ms: int(worker.shutdown_grace_ms, 0),
      ...(worker.wake_ups === true ? { wake_ups: true } : {}),
    },
    handlers: raw.handlers as Record<string, Json[]>,
    tasks,
    script,
    expect: raw.expect as Record<string, JsonObject>,
    ignore: (isObject(raw.compare ?? null) && isObject((raw.compare as JsonObject).ignore ?? null) ? (raw.compare as JsonObject).ignore : {}) as Record<string, string>,
  };
}

/** Every scenario, sorted by id. */
export function loadScenarios(): Scenario[] {
  const dir = join(CONFORMANCE, 'scenarios');
  const files = readdirSync(dir, { recursive: true, encoding: 'utf8' }).filter((f) => f.endsWith('.json')).sort();
  return files.map((f) => loadScenario(join(dir, f)));
}

export function loadRunners(): RunnerSpec[] {
  const file = join(CONFORMANCE, 'runners.json');
  const raw = parseJson(readFileSync(file, 'utf8'), file) as JsonObject;
  return (raw.runners as JsonObject[]).map((r) => {
    const spec = toPlain(Object.fromEntries(Object.entries(r).filter(([k]) => k !== 'known')) as JsonObject) as RunnerSpec;
    if (!Array.isArray(r.known)) return spec;
    // A known difference's values stay exact (Num), as the history they are compared with is.
    spec.known = r.known.filter(isObject).map((k) => ({
      ...(toPlain(Object.fromEntries(Object.entries(k).filter(([key]) => key !== 'differences')) as JsonObject) as Omit<KnownEntry, 'differences'>),
      differences: (Array.isArray(k.differences) ? k.differences.filter(isObject) : []).map((d) => ({ path: String(d.path), expected: d.expected, actual: d.actual })),
    }));
    return spec;
  });
}
/**
 * Why `runner` can't run here, or undefined when it can: its SDK isn't installed (`requires`), or the
 * run goes through a transaction pooler (RIPRESA_TEST_POOLER_URL) and the runner doesn't
 * (`transaction_pooler`: the TypeScript SDK's route through one is 1.1).
 */
export function unavailable(runner: RunnerSpec): string | undefined {
  if (runner.requires !== undefined && !existsSync(join(ROOT, runner.requires))) return `${runner.requires} is missing`;
  if (currentRoute() === 'transaction_pooler' && runner.transaction_pooler !== undefined) return `not behind a transaction pooler: ${runner.transaction_pooler}`;
  return undefined;
}

/** The runners that can run here (`unavailable`). */
export function availableRunners(): RunnerSpec[] {
  return loadRunners().filter((r) => unavailable(r) === undefined);
}
