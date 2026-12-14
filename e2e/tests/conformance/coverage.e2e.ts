// The conformance suite's bookkeeping: scenarios match the schema, conformance/coverage.md agrees
// with what the scenarios declare, every guarantee in scope has a scenario that runs, and goldens
// exist exactly for the scenarios that run.

import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { join, relative } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { goldenPath } from './harness/golden.ts';
import { canonical, isObject, type Json, type JsonObject, Num, parseJson } from './harness/json.ts';
import { entryProblems } from './harness/known.ts';
import { scenarioValues, SECRET_DIGITS } from './harness/logs.ts';
import { API_NAMES, CONFORMANCE, flatInstructions, loadRunners, loadScenarios, missingApis, plays, ROOT, type RunnerSpec, type Scenario, validate } from './harness/scenario.ts';
import { SDK_ERROR_TYPES, SECRET_MARKER } from './harness/trace.ts';

/**
 * Guarantees this slice covers: the engine core's rows of the traceability table
 * (docs/spec/traceability.md, whose numbers coverage.md uses), and E14's topics.
 */
const IN_SCOPE = ['T1', 'T2', 'T3', 'T4', 'T5', 'T6', 'T7', 'T8', 'T9', 'T10', 'T11', 'T12', 'T13', 'T14', 'T15', 'T16', 'T17', 'T18', 'T19', 'T20', 'T21', 'T22', 'T23', 'T24', 'T25', 'T26', 'T27', 'T28',
          'T29', 'T30', 'T36', 'T38', 'T39', 'codec', 'timeouts', 'retries', 'cancellation', 'shutdown', 'recovery', 'versioning'];
/** Rows that wait for another epic or round, or have no runner behaviour at all: none since T24 and T26 (S3). */
const LATER: string[] = [];

/**
 * E14 Done-when 1: every guarantee names a scenario. Where no SDK can observe a guarantee, its scenario
 * cell says so instead, in the words the coordinator's decision of 2026-11-17 gives, and only for the
 * rows it names: storage, maintenance, migrations and metric rounds have no SDK behaviour; E22's
 * budgets and positions have an SDK half that 1.1 brings (their engine half is 1.0). A guarantee an
 * SDK can observe that no scenario plays yet says so too: **Pending** in the traceability table,
 * "waits for E14's next round" in coverage.md.
 */
const ENGINE_ONLY = ['T31', 'T32', 'T33', 'T34', 'T35', 'T40', 'T41'];
const ENGINE_ONLY_MARK = 'engine only: no SDK behaviour';
const SDK_LATER = ['T36', 'T37'];
const SDK_LATER_MARK = "1.1 (E22's SDK)";

/** Whether a coverage.md cell carries the marker the decision gives row g. */
function decidedMarker(g: string, cell: string): boolean {
  return (ENGINE_ONLY.includes(g) && cell.startsWith(ENGINE_ONLY_MARK)) || (SDK_LATER.includes(g) && cell.startsWith(SDK_LATER_MARK));
}

/**
 * What is wrong with row g's scenario cell (`where` names the table): it names nothing; it names a
 * scenario that doesn't exist; it carries a marker the decision doesn't allow it, or lacks the one it
 * gives it; or it says a guarantee has no scenario while one declares it. `declared` are the
 * scenarios whose `guarantees` name g; `known` every scenario's id.
 */
function scenarioCellProblems(where: string, g: string, cell: string, known: ReadonlySet<string>, declared: readonly string[]): string[] {
  const problems: string[] = [];
  const named = [...cell.matchAll(/`([a-z0-9-]+\/(?:[a-z0-9-]+|\*))`/g)].map((m) => m[1]!);
  const engineOnly = cell.includes(ENGINE_ONLY_MARK);
  const later = /\b1\.1 \(/.test(cell);
  const pending = /^(\*\*Pending\*\*|waits for E14's next round)/.test(cell.trim());
  if (named.length === 0 && !engineOnly && !later && !pending) {
    problems.push(`${where}: ${g}'s scenario cell names nothing: a scenario, or the decided "${ENGINE_ONLY_MARK}" or "${SDK_LATER_MARK}", or **Pending**`);
  }
  for (const id of named) {
    const matches = (k: string) => id.endsWith('/*') ? k.startsWith(id.slice(0, -1)) : k === id;
    if (![...known].some(matches)) problems.push(`${where}: ${g} names ${id}, but there is no such scenario`);
    else if (!declared.some(matches)) problems.push(`${where}: ${g} names ${id}, but no matching scenario declares ${g}`);
  }
  if (engineOnly && !ENGINE_ONLY.includes(g)) {
    problems.push(`${where}: ${g} says "${ENGINE_ONLY_MARK}", but an SDK can observe it: the decision allows that only for ${ENGINE_ONLY.join(', ')}`);
  }
  if (!engineOnly && ENGINE_ONLY.includes(g)) problems.push(`${where}: ${g} has no SDK behaviour (the decision of 2026-11-17), but its cell doesn't say "${ENGINE_ONLY_MARK}"`);
  if (engineOnly && named.length + declared.length > 0) {
    problems.push(`${where}: ${g} says "${ENGINE_ONLY_MARK}", but a scenario plays it: ${[...new Set([...named, ...declared])].join(', ')}`);
  }
  if (later && !SDK_LATER.includes(g)) problems.push(`${where}: ${g} puts its SDK half in 1.1, which the decision allows only for ${SDK_LATER.join(', ')}`);
  if (SDK_LATER.includes(g) && !cell.includes(SDK_LATER_MARK)) problems.push(`${where}: ${g}'s SDK half is 1.1's (the decision of 2026-11-17), but its cell doesn't say "${SDK_LATER_MARK}"`);
  if (pending && declared.length > 0) problems.push(`${where}: ${g} says no scenario plays it yet, but ${declared.join(', ')} declares it`);
  return problems;
}

/** The traceability table's rows: number, status, workbench cell and conformance cell. */
function traceabilityRows(text: string): Map<string, { status: string; workbench: string; conformance: string }> {
  const rows = new Map<string, { status: string; workbench: string; conformance: string }>();
  for (const line of text.split('\n')) {
    if (!/^\| T[0-9]+ \|/.test(line)) continue;
    const cells = line.slice(2, line.endsWith(' |') ? -2 : undefined).split(' | ');
    rows.set(cells[0]!, { status: cells[2]!.trim(), workbench: cells[7] ?? '', conformance: (cells[8] ?? '').trim() });
  }
  return rows;
}

/** Every problem of the traceability table's and coverage.md's scenario cells for the guarantee rows. */
function scenarioColumnProblems(traceability: string, coverage: Map<string, Row>, scenarios: readonly Scenario[]): string[] {
  const known = new Set(scenarios.map((s) => s.id));
  const declaring = (g: string): string[] => scenarios.filter((s) => s.guarantees.includes(g)).map((s) => s.id);
  const problems: string[] = [];
  const rows = traceabilityRows(traceability);
  for (const [g, row] of rows) problems.push(...scenarioCellProblems('traceability.md', g, row.conformance, known, declaring(g)));
  for (const [g, row] of coverage) if (/^T[0-9]+$/.test(g)) problems.push(...scenarioCellProblems('coverage.md', g, row.cell, known, declaring(g)));
  for (const g of [...ENGINE_ONLY, ...SDK_LATER]) if (!rows.has(g)) problems.push(`the decision names ${g}, which the traceability table doesn't have`);
  return problems;
}

/** The literal titles of a test file's test() and test.describe() calls (a template's text as written). */
function literalTitles(file: string): string[] {
  const call = /\btest(?:\.describe|\.skip|\.only|\.serial)?(?:\.\w+)?\(\s*('(?:[^'\\\n]|\\.)*'|"(?:[^"\\\n]|\\.)*"|`(?:[^`\\]|\\.)*`)/g;
  return [...readFileSync(file, 'utf8').matchAll(call)].map((m) => m[1]!.slice(1, -1).replace(/\\(.)/g, '$1'));
}

/**
 * The workbench column (E15 Done-when 1): every test file a cell names exists under e2e/tests, every
 * title it quotes ("...") is the literal title of a test or group in one of those files, and from T29
 * on a cell quotes at least one.
 */
function workbenchProblems(traceability: string): string[] {
  const problems: string[] = [];
  for (const [g, row] of traceabilityRows(traceability)) {
    const files = [...row.workbench.matchAll(/`([a-z0-9-]+\/[a-z0-9._-]+\.e2e\.ts)`/g)].map((m) => m[1]!);
    const titles = [...row.workbench.matchAll(/"([^"]+)"/g)].map((m) => m[1]!);
    if (files.length === 0 && !row.workbench.includes('**Pending**')) problems.push(`${g}'s workbench cell names no test file`);
    const found: string[] = [];
    for (const f of files) {
      const path = join(ROOT, 'e2e', 'tests', f);
      if (existsSync(path)) found.push(...literalTitles(path));
      else problems.push(`${g} names e2e/tests/${f}, which doesn't exist`);
    }
    for (const t of titles) if (!found.includes(t)) problems.push(`${g} quotes "${t}", which is no test's title in ${files.join(', ')}`);
    if (Number(g.slice(1)) >= 29 && titles.length === 0) problems.push(`${g}'s workbench cell quotes no test title`);
  }
  return problems;
}

interface Row {
  running: string[];
  pending: string[];
  cell: string;
}

function coverageTable(): Map<string, Row> {
  const rows = new Map<string, Row>();
  const text = readFileSync(join(CONFORMANCE, 'coverage.md'), 'utf8');
  for (const line of text.split('\n')) {
    if (line.startsWith('## ')) break; // the guarantees' table ends where the first section begins
    const m = /^\| (T[0-9]+|[a-z]+) \| [^|]+ \| (.*) \|$/.exec(line);
    if (m === null) continue;
    const [running, pending] = m[2]!.split('pending:');
    const ids = (s: string | undefined): string[] => [...(s ?? '').matchAll(/`([a-z0-9-]+\/[a-z0-9-]+)`/g)].map((x) => x[1]!);
    rows.set(m[1]!, { running: ids(running), pending: ids(pending), cell: m[2]! });
  }
  return rows;
}

test('conformance: the scenarios match the schema and the coverage table covers every guarantee in scope', async () => {
  // The schema checker isn't vacuous: it refuses a scenario with a missing field, an unknown key, a
  // bad kill point, and an error type from the SDK vocabulary, whose message no scenario chooses.
  const broken = validate(parseJson(`{"format": 1, "id": "x/y", "title": "t", "guarantees": ["T1"], "handlers": {}, "tasks": {},
    "script": [{"do": "await_kill_point", "point": "somewhere"}], "surprise": true, "error_types": ["card_declined", "value_profile"], "needs": ["telepathy"]}`));
  expect(broken.join('\n')).toMatch(/expect is required/);
  expect(broken.join('\n')).toMatch(/needs\[0\]: must be one of "agents"/);
  expect(broken.join('\n')).toMatch(/unknown key surprise/);
  expect(broken.join('\n')).toMatch(/point: must be one of/);
  expect(broken.join('\n')).toMatch(/error_types\[1\]: must match/);
  expect(broken.join('\n')).not.toMatch(/error_types\[0\]/);

  const scenarios = loadScenarios(); // throws, naming every problem, when a file doesn't match the schema
  const byId = new Map(scenarios.map((s) => [s.id, s]));
  const table = coverageTable();
  const problems: string[] = [];
  for (const g of IN_SCOPE) {
    const row = table.get(g);
    if (row === undefined) problems.push(`coverage.md has no row for ${g}`);
    else if (row.running.length === 0) problems.push(`${g} has no scenario that runs`);
  }
  for (const g of LATER) {
    const row = table.get(g);
    if (row === undefined || !/^(waits for E[0-9]+|no runner behaviour)/.test(row.cell)) {
      problems.push(`coverage.md must say which epic ${g} waits for (or that it has no runner behaviour)`);
    }
  }
  for (const [g, row] of table) {
    for (const id of [...row.running, ...row.pending]) {
      const s = byId.get(id);
      if (s === undefined) problems.push(`coverage.md lists ${id} under ${g}, but there is no such scenario`);
      else if (!s.guarantees.includes(g)) problems.push(`coverage.md lists ${id} under ${g}, but the scenario doesn't declare ${g}`);
      else if ((s.pending !== undefined) !== row.pending.includes(id)) problems.push(`coverage.md has ${id} as ${s.pending ? 'running' : 'pending'} under ${g}`);
    }
  }
  for (const s of scenarios) {
    for (const g of s.guarantees) {
      const row = table.get(g);
      if (row === undefined || ![...row.running, ...row.pending].includes(s.id)) problems.push(`${s.id} declares ${g}, but coverage.md doesn't list it there`);
    }
    if (s.pending !== undefined && !readFileSync(join(CONFORMANCE, 'coverage.md'), 'utf8').includes(`| \`${s.id}\` | ${s.pending.waits_for} |`)) {
      problems.push(`${s.id} is pending, but coverage.md's list of pending scenarios doesn't name it with what it waits for`);
    }
  }
  expect(problems).toEqual([]);
});

/** Whether a value holds a string with the leak marker. */
function marked(value: Json | undefined): boolean {
  if (typeof value === 'string') return value.includes(SECRET_MARKER);
  if (Array.isArray(value)) return value.some(marked);
  return isObject(value) && Object.values(value).some(marked);
}

/** The SDK diagnostics a scenario's expectations name: a task's error, or a checkpointed step error. */
function diagnosticsReached(s: Scenario): string[] {
  const types = new Set<string>();
  const add = (error: Json | undefined): void => {
    if (isObject(error) && SDK_ERROR_TYPES.includes(String(error.type))) types.add(String(error.type));
  };
  for (const e of Object.values(s.expect)) {
    add(e.error);
    for (const c of Array.isArray(e.checkpoints) ? e.checkpoints : []) add(isObject(c) && isObject(c.value) ? c.value.error : undefined);
  }
  return [...types].sort();
}

test('conformance: in a scenario that reaches an SDK diagnostic, every value a diagnostic could quote carries the leak marker', async () => {
  const problems: string[] = [];
  for (const s of loadScenarios()) {
    const reached = diagnosticsReached(s);
    for (const [handler, list] of Object.entries(s.handlers)) {
      for (const ins of flatInstructions(list)) {
        for (const m of Array.isArray(ins.steps) ? ins.steps.filter(isObject) : [ins]) {
          // A diagnostic may carry an operation's name and repeat an error's text: neither may look like a quoted value.
          if (typeof m.name === 'string' && m.name.includes(SECRET_MARKER)) problems.push(`${s.id}: ${handler}'s operation ${m.name} has the marker in its name`);
          if (marked((isObject(m.raises) ? m.raises.error : undefined) ?? m.error)) problems.push(`${s.id}: an error ${handler} raises holds the marker, and a diagnostic may repeat an error's text`);
          if (reached.length === 0) continue;
          for (const [what, value] of [[`step ${String(m.name)}'s value`, m.returns], ['result', m.result]] as const) {
            if (value !== undefined && !marked(value)) problems.push(`${s.id} reaches ${reached.join(', ')}, but ${handler}'s ${what} ${canonical(value).slice(0, 40)} holds no string with the marker ${SECRET_MARKER}`);
          }
        }
      }
    }
    if (reached.length === 0) continue;
    for (const [k, action] of s.script.entries()) {
      if (action.do !== 'corrupt') continue;
      if (action.payload === undefined && action.checkpoint === undefined && (action.delete_wait_result !== undefined || action.retry !== undefined)) continue; // deletes a row, or stores what only the engine reads
      const raw = action.payload ?? (isObject(action.checkpoint) ? action.checkpoint.value : undefined);
      if (typeof raw !== 'string' || !raw.includes(SECRET_MARKER)) problems.push(`${s.id} reaches ${reached.join(', ')}, but script[${k}] stores a value without the marker ${SECRET_MARKER}`);
    }
  }
  expect(problems).toEqual([]);
});

// Round 8's B1: the general scenarios' scalars are found in a log by name and value; the scenarios
// that exist for the log audit hand the SDK sentinels only, found under any name or none.
/** The values-stay-out scenarios: every value they hand an SDK is a sentinel. */
const SENTINEL_SCENARIOS = ['codec/values-stay-out-of-logs', 'transactions/values-stay-out-of-logs', 'waits/values-stay-out-of-logs'];

/** Whether a value (tagged encoding) holds a sentinel: a string with the leak marker, a number with its digits. */
function holdsSentinel(v: Json): boolean {
  if (typeof v === 'string') return v.includes(SECRET_MARKER);
  if (v instanceof Num) return v.text.replace(/\D/g, '').includes(SECRET_DIGITS);
  if (Array.isArray(v)) return v.some(holdsSentinel);
  return isObject(v) && Object.values(v).some(holdsSentinel);
}

test('conformance: the values-stay-out scenarios hand the SDK sentinels only: strings with the leak marker, numbers with its digits', async () => {
  const problems: string[] = [];
  const scenarios = loadScenarios().filter((s) => s.id.endsWith('/values-stay-out-of-logs'));
  expect(scenarios.map((s) => s.id).sort()).toEqual(SENTINEL_SCENARIOS);
  for (const s of scenarios) {
    let numbers = 0;
    const visit = (v: Json, duration: boolean): void => {
      if (Array.isArray(v)) return v.forEach((x) => visit(x, duration));
      if (isObject(v)) return Object.values(v).forEach((x) => visit(x, duration));
      if (v instanceof Num) numbers += 1;
      if (!holdsSentinel(v)) problems.push(`${s.id} hands the SDK ${canonical(v)}, which isn't a sentinel`);
      // Round 10's B1: a duration holds the digits in seconds too, the unit of Python's API.
      else if (duration && !holdsSentinel(new Num(String(Number((v as Num).text) / 1000)))) problems.push(`${s.id} hands the SDK the duration ${(v as Num).text} ms, which isn't a sentinel in seconds`);
    };
    scenarioValues(s).forEach((h) => visit(h.value, h.duration === true));
    if (s.id.startsWith('codec/') && numbers === 0) problems.push(`${s.id} hands the SDK no sentinel number`);
  }
  expect(problems).toEqual([]);
});

/**
 * Round 10's B1: each field of the format through which a scenario hands an SDK a value, by its
 * channel, the path the value takes through the SDK's API. The values-stay-out scenarios together
 * hand a sentinel through every channel, and each runner plays one that does for every channel it
 * has the API for, so an SDK that logs a value under any name, or none, fails one of them.
 */
const CHANNELS: Readonly<Record<string, string>> = {
  'task.payload': 'payload',
  'script.payload': 'payload', // corrupt: a stored payload, read as a payload is
  'step.returns': 'step value',
  'group.returns': 'step value',
  'script.checkpoint': 'step value', // corrupt and lock_task: a stored checkpoint, read back as a step's value is
  'transaction.writes': 'transaction writes',
  'transaction.returns': 'transaction returns',
  'complete.result': 'result',
  'keep_going.result': 'result',
  'send.payload': 'message sent',
  'script.message': 'message received',
  'spawn.payload': "child's payload",
  'continue_as_new.payload': "new run's payload",
  'sleep.delay_ms': 'sleep duration',
  'receive.timeout_ms': 'receive timeout',
  'wait.timeout_ms': 'wait timeout',
  'continue_as_new.delay_ms': "new run's delay",
};
/** The format's fields that carry a value or a duration but are no channel the log audit looks in, and why. */
const NOT_CHANNELS: Readonly<Record<string, string>> = {
  'task.options': 'the enqueue options (a delay, a priority, attempts, a retry policy, a key, headers, deadlines): no payload, checkpoint value or result (contract section 6, item 18)',
  'spawn.options': "a child's enqueue options, as task.options",
  'step.budget': "E22: a call's budget amounts, usage and key names (numbers and budget keys, which budget_status and task_detail show operators): no payload, checkpoint value or result",
  'step.timeout_ms': "a step's local timeout, never stored: the SDK's step_timeout error names it (Python: \"step timed out after 0.05 s\"), and an error's message may be logged",
  'group.timeout_ms': "a grouped step's local timeout, as step.timeout_ms",
  'sleep.until': 'an instant: timestamps are metadata a log may carry, which the audit never looks for',
  'step.handler_timeout_ms': "the handler's own timer around the call (Python's asyncio.timeout), never handed to the SDK",
  'script.retry': "corrupt: a task's stored retry policy, which only the engine reads (T24: tick's jobs), never handed to the SDK",
};

/**
 * The format's fields that never carry a value an SDK is handed, by their names: names, modes, flags,
 * matchers, an error (whose type and message a log may carry), and the script's own timing and
 * checks. Every other field of the format is a channel (CHANNELS) or says why it is none
 * (NOT_CHANNELS), so a field added to the format, whatever its type, is classified before it is used.
 */
const STRUCTURE: Readonly<Record<'instruction' | 'script', ReadonlySet<string>>> = {
  // E11: a patch's id and its branches (instruction lists), a new run's handler version.
  instruction: new Set(['op', 'name', 'task', 'queue', 'topic', 'to', 'children', 'mode', 'cancel_on_timeout', 'steps', 'raises', 'error', 'retryable', 'hangs', 'caught', 'key', 'echo', 'then', 'child', 'ends', 'rejected', 'bound', 'on_attempts', 'on_runs', 'stuck', 'awaited',
    'id', 'new', 'old', 'handler_version']),
  // E11: a drain's (queue, handler, version).
  script: new Set(['do', 'runner', 'worker', 'grace_ms', 'mode', 'task', 'via', 'rollback', 'wait', 'every', 'blocked', 'transaction', 'topic', 'target', 'delete_wait_result', 'expect', 'point', 'call', 'op', 'name', 'attempt', 'state', 'outcome', 'ms', 'after_ms', 'at', 'timeout_ms', 'code',
    'queue', 'handler', 'version', 'count']),
};

/** Every field of the format (`task.payload`, `sleep.delay_ms`, `script.message`), from its schema. */
function formatFields(schema: JsonObject): string[] {
  const defs = schema.$defs as JsonObject;
  const out = new Set<string>();
  const scan = (prefix: string, properties: Json | undefined): void => {
    if (isObject(properties)) for (const name of Object.keys(properties)) out.add(`${prefix}.${name}`);
  };
  scan('task', (defs.task as JsonObject).properties);
  for (const branch of ((defs.instruction as JsonObject).allOf as Json[]).filter(isObject)) {
    const then = branch.then as JsonObject;
    scan(String((((branch.if as JsonObject).properties as JsonObject).op as JsonObject).const), then.properties);
    const steps = isObject(then.properties) ? then.properties.steps : undefined;
    if (isObject(steps) && isObject(steps.items)) scan('group', steps.items.properties);
  }
  scan('script', (defs.action as JsonObject).properties);
  return [...out].sort();
}

/** The fields a scenario uses (`task.payload`, `sleep.delay_ms`, `script.message`), each with the values it puts there. */
function fieldsOf(s: Scenario): Map<string, Json[]> {
  const out = new Map<string, Json[]>();
  const put = (field: string, v: Json | undefined): void => {
    if (v !== undefined) out.set(field, [...(out.get(field) ?? []), v]);
  };
  for (const t of Object.values(s.tasks)) {
    put('task.payload', t.payload);
    if (t.options !== null) put('task.options', t.options);
  }
  for (const ins of Object.values(s.handlers).flatMap(flatInstructions)) {
    for (const [k, v] of Object.entries(ins)) put(`${String(ins.op)}.${k}`, v);
    for (const m of Array.isArray(ins.steps) ? ins.steps.filter(isObject) : []) for (const [k, v] of Object.entries(m)) put(`group.${k}`, v);
  }
  for (const a of s.script) for (const [k, v] of Object.entries(a)) put(`script.${k}`, v);
  return out;
}

/** What keeps the values-stay-out scenarios from covering every channel: for all runners together, and for each runner, every channel it has the API for. */
function channelProblems(schema: JsonObject, scenarios: readonly Scenario[], runners: readonly RunnerSpec[]): string[] {
  const problems: string[] = [];
  const fields = formatFields(schema);
  for (const f of fields) {
    const structure = STRUCTURE[f.startsWith('script.') ? 'script' : 'instruction'].has(f.slice(f.indexOf('.') + 1));
    if (CHANNELS[f] === undefined && NOT_CHANNELS[f] === undefined && !structure) {
      problems.push(`the format's ${f} may hand an SDK a value, but coverage.e2e.ts names no channel for it (CHANNELS), nor why it is none (NOT_CHANNELS), nor that it is structure (STRUCTURE)`);
    }
  }
  for (const f of [...Object.keys(CHANNELS), ...Object.keys(NOT_CHANNELS)]) if (!fields.includes(f)) problems.push(`coverage.e2e.ts classifies ${f}, which the format doesn't have`);
  const used = new Map(scenarios.map((s) => [s.id, fieldsOf(s)]));
  const exercises = (s: Scenario, channel: string): boolean => [...used.get(s.id)!].some(([f, values]) => CHANNELS[f] === channel && values.some(holdsSentinel));
  for (const channel of new Set(Object.values(CHANNELS))) {
    const through = Object.keys(CHANNELS).filter((f) => CHANNELS[f] === channel);
    if (!scenarios.some((s) => SENTINEL_SCENARIOS.includes(s.id) && s.pending === undefined && exercises(s, channel))) {
      problems.push(`no values-stay-out scenario hands an SDK a sentinel through its ${channel} (${through.join(', ')})`);
    }
    // A runner has the API for a channel when it plays a scenario that uses it: not pending for its SDK.
    for (const runner of runners) {
      const playing = scenarios.filter((s) => s.pending === undefined && plays(runner, s, 'direct') && runner.pending?.[s.id] === undefined);
      const uses = playing.find((s) => through.some((f) => used.get(s.id)!.has(f)));
      if (uses !== undefined && !playing.some((s) => SENTINEL_SCENARIOS.includes(s.id) && exercises(s, channel))) {
        problems.push(`${runner.name} plays ${uses.id}, which hands its SDK a value through its ${channel}, but no values-stay-out scenario it plays hands it a sentinel there`);
      }
    }
  }
  return problems;
}

test('conformance: the values-stay-out scenarios hand a sentinel through every channel of the format, to every runner that has its API', async () => {
  const read = (): JsonObject => parseJson(readFileSync(join(CONFORMANCE, 'schema', 'scenario.schema.json'), 'utf8')) as JsonObject;
  const scenarios = loadScenarios();
  const runners = loadRunners();
  expect(channelProblems(read(), scenarios, runners)).toEqual([]);
  // Not vacuous: a field added to the format, whatever its type, fails until it is classified, a
  // channel without its sentinel scenario fails, and so does a runner that has a channel's API but
  // plays no sentinel for it.
  const grown = read();
  const branches = ((grown.$defs as JsonObject).instruction as JsonObject).allOf as JsonObject[];
  const send = branches.find((b) => (((b.if as JsonObject).properties as JsonObject).op as JsonObject).const === 'send')!;
  ((send.then as JsonObject).properties as JsonObject).headers = { type: 'object' };
  expect(channelProblems(grown, scenarios, runners).join('\n')).toMatch(/the format's send\.headers may hand an SDK a value, but coverage\.e2e\.ts names no channel for it/);
  const noTransactions = channelProblems(read(), scenarios.filter((s) => s.id !== 'transactions/values-stay-out-of-logs'), runners).join('\n');
  expect(noTransactions).toMatch(/no values-stay-out scenario hands an SDK a sentinel through its transaction returns \(transaction\.returns\)/);
  expect(noTransactions).toMatch(/python plays transactions\/[a-z-]+, which hands its SDK a value through its transaction writes/);
  expect(noTransactions).not.toMatch(/typescript plays .* transaction (writes|returns)/); // no ctx.transaction: pending for its SDK
  // Python's sentinel sleeps are in both values-stay-out scenarios now that it plays E06's waits
  // (Python rounds 10 to 14), so only without both does the check see its sleep channel uncovered.
  const noSleeps = channelProblems(read(), scenarios.filter((s) => s.id !== 'transactions/values-stay-out-of-logs' && s.id !== 'waits/values-stay-out-of-logs'), runners).join('\n');
  expect(noSleeps).toMatch(/python plays [a-z-]+\/[a-z-]+, which hands its SDK a value through its sleep duration/);
  const noWaits = channelProblems(read(), scenarios.filter((s) => s.id !== 'waits/values-stay-out-of-logs'), runners).join('\n');
  expect(noWaits).toMatch(/typescript plays [a-z-]+\/[a-z-]+, which hands its SDK a value through its sleep duration/);
  expect(noWaits).not.toMatch(/(python|sql) plays [a-z-]+\/[a-z-]+, which hands its SDK a value through its sleep duration/);
});

test('conformance: coverage.md numbers the guarantees as the specification does', async () => {
  // Each row of the specification's traceability table: its number and its status cell.
  const spec = new Map<string, string>();
  for (const line of readFileSync(join(ROOT, 'docs', 'spec', 'traceability.md'), 'utf8').split('\n')) {
    const m = /^\| (T[0-9]+) \| [^|]+ \| ([^|]+) \|/.exec(line);
    if (m !== null) spec.set(m[1]!, m[2]!.trim());
  }
  expect(spec.size).toBeGreaterThan(20);
  const table = coverageTable();
  const problems: string[] = [];
  for (const [g, status] of spec) {
    const row = table.get(g);
    if (row === undefined) {
      problems.push(`coverage.md has no row for the specification's ${g}`);
      continue;
    }
    // A row the specification keeps provisional for a later epic waits for that epic here; every
    // other row is in scope, unless it has no runner behaviour or waits for this suite's next
    // round (E06's rows did until round 6, which wrote their scenarios for the SQL runner).
    const later = /^\*\*provisional, (E[0-9]+)\*\*$/.exec(status)?.[1];
    if (later !== undefined && !row.cell.startsWith(`waits for ${later}`)) problems.push(`the specification's ${g} is provisional for ${later}, but coverage.md doesn't say it waits for ${later}`);
    // A row without one says why, in the decided words (scenarioCellProblems checks where each may stand).
    if (later === undefined && !IN_SCOPE.includes(g) && !/^(no runner behaviour|waits for E14's next round)/.test(row.cell) && !decidedMarker(g, row.cell)) {
      problems.push(`the specification's ${g} is core, but coverage.md leaves it out of scope`);
    }
    if (later !== undefined && IN_SCOPE.includes(g)) problems.push(`the specification's ${g} is provisional for ${later}, but coverage.md has it in scope`);
  }
  for (const g of table.keys()) if (/^T[0-9]+$/.test(g) && !spec.has(g)) problems.push(`coverage.md has ${g}, which the specification's traceability table doesn't`);
  for (const g of [...IN_SCOPE, ...LATER]) if (/^T[0-9]+$/.test(g) && !spec.has(g)) problems.push(`${g} is listed in coverage.e2e.ts, but the specification has no such row`);
  expect(problems).toEqual([]);
});

test('conformance: every guarantee names a scenario, or says why it has none where the decision allows it', async () => {
  const traceability = readFileSync(join(ROOT, 'docs', 'spec', 'traceability.md'), 'utf8');
  const coverage = coverageTable();
  const scenarios = loadScenarios();
  // Not vacuous: a row whose cell names nothing fails, and so does the engine-only marker on a
  // guarantee an SDK observes (T38, patches: scenarios declare it) or on one the decision doesn't name
  // (T29, rate limits: an SDK sees them through its claims), and a 1.1 marker outside E22's rows.
  const cell = (g: string, text: string, to: string): string => {
    const line = text.split('\n').find((l) => l.startsWith(`| ${g} |`))!;
    return text.replace(line, `${line.slice(0, line.lastIndexOf(' | ') + 3)}${to} |`);
  };
  const broken = (g: string, to: string): string[] => scenarioColumnProblems(cell(g, traceability, to), coverage, scenarios);
  expect(broken('T38', ' ').join('\n')).toMatch(/traceability\.md: T38's scenario cell names nothing/);
  expect(broken('T38', ENGINE_ONLY_MARK).join('\n')).toMatch(/T38 says "engine only: no SDK behaviour", but an SDK can observe it[^\n]*\n[^\n]*T38 says "engine only: no SDK behaviour", but a scenario plays it: patch\//);
  expect(broken('T29', `${ENGINE_ONLY_MARK} (a rate limit)`).join('\n')).toMatch(/T29 says "engine only: no SDK behaviour", but an SDK can observe it/);
  expect(broken('T31', '**Pending**').join('\n')).toMatch(/T31 has no SDK behaviour \(the decision of 2026-11-17\), but its cell doesn't say/);
  expect(broken('T38', `${SDK_LATER_MARK}: later`).join('\n')).toMatch(/T38 puts its SDK half in 1\.1/);
  expect(broken('T5', '`cancel/no-such-scenario`').join('\n')).toMatch(/T5 names cancel\/no-such-scenario, but there is no such scenario/);
  for (const ref of ['codec/integers-out-of-range', 'codec/*']) {
    expect(broken('T29', `\`${ref}\``)).toContain(`traceability.md: T29 names ${ref}, but no matching scenario declares T29`);
  }
  const uncovered = new Map(coverage);
  uncovered.set('T39', { running: [], pending: [], cell: '' });
  expect(scenarioColumnProblems(traceability, uncovered, scenarios).join('\n')).toMatch(/coverage\.md: T39's scenario cell names nothing/);

  expect(scenarioColumnProblems(traceability, coverage, scenarios)).toEqual([]);
});

test('traceability: every workbench cell names e2e tests that exist, by file and literal title', async () => {
  const traceability = readFileSync(join(ROOT, 'docs', 'spec', 'traceability.md'), 'utf8');
  // Not vacuous: a missing file, a title no test has, and a new row quoting no title each fail.
  const t29 = traceability.split('\n').find((l) => l.startsWith('| T29 |'))!;
  const wrong = traceability.replace('`flow/rates-model.e2e.ts`', '`flow/rates-models.e2e.ts`').replace('"hot key: 8 claimers', '"hot key: 9 claimers');
  expect(workbenchProblems(wrong).join('\n')).toMatch(/T29 names e2e\/tests\/flow\/rates-models\.e2e\.ts, which doesn't exist/);
  expect(workbenchProblems(wrong).join('\n')).toMatch(/T29 quotes "hot key: 9 claimers on an 8-shard bucket never exceed the bound", which is no test's title/);
  expect(workbenchProblems(traceability.replace(t29, t29.replace(/"[^"]+"/g, 'a test'))).join('\n')).toMatch(/T29's workbench cell quotes no test title/);

  expect(workbenchProblems(traceability)).toEqual([]);
});

/** The version an SDK's package file declares: package.json's `version`, pyproject.toml's `version = "..."`. */
function sdkVersion(file: string): string {
  const text = readFileSync(join(ROOT, file), 'utf8');
  const version = file.endsWith('.json') ? (JSON.parse(text) as { version?: unknown }).version : /^version\s*=\s*"([^"]+)"/m.exec(text)?.[1];
  if (typeof version !== 'string') throw new Error(`${file} declares no version`);
  return version;
}

/** A runner's scenarios outside its suite, by API: those needing an API its SDK doesn't ship. */
function outsideSuite(runner: RunnerSpec, scenarios: readonly Scenario[]): Map<string, string[]> {
  const out = new Map<string, string[]>();
  for (const s of scenarios) for (const api of missingApis(runner, s)) out.set(api, [...(out.get(api) ?? []), s.id]);
  return out;
}

/** coverage.md's "Outside a runner's suite" table: `<runner> <api>` → the version it names and the scenarios. */
function outsideTable(coverage: string): Map<string, { version: string; ids: string[] }> {
  const rows = new Map<string, { version: string; ids: string[] }>();
  const section = coverage.split("\n## Outside a runner's suite\n")[1]?.split('\n## ')[0] ?? '';
  for (const line of section.split('\n')) {
    const m = /^\| `([a-z0-9_-]+)` \| `([a-z0-9_-]+)` \| ([^|]+) \| (.*) \|$/.exec(line);
    if (m !== null) rows.set(`${m[1]!} ${m[2]!}`, { version: m[3]!.trim(), ids: [...m[4]!.matchAll(/`([a-z0-9-]+\/[a-z0-9-]+)`/g)].map((x) => x[1]!).sort() });
  }
  return rows;
}

/**
 * runners.json against the scenarios and coverage.md. E14's Done-when: both SDKs pass every scenario
 * with the reference runner's goldens. Until then runners.json lists, per SDK, the discrepancies
 * reported against it (known) and the scenarios it has no API for yet (pending); neither list may
 * outlive the SDK's 0.x versions. Release gate 4 counts the APIs an SDK ships (STATUS, 2026-11-13):
 * a scenario needing an API the SDK doesn't ship (`needs`, runners.json `ships`) is outside its
 * suite, so it is neither pending nor known, and runners.json and coverage.md name the version that
 * brings the API, so the next version's work stays visible.
 */
function runnerProblems(runners: readonly RunnerSpec[], scenarios: readonly Scenario[], versionOf: (runner: RunnerSpec) => string, coverage: string): string[] {
  const byId = new Map(scenarios.map((s) => [s.id, s]));
  const table = outsideTable(coverage);
  const problems: string[] = [];
  const listed = new Set<string>();
  for (const runner of runners) {
    const entries = [...new Set([...(runner.known ?? []).map((k) => k.scenario), ...Object.keys(runner.pending ?? {})])];
    if (runner.reference && entries.length > 0) problems.push(`the reference runner ${runner.name} lists known or pending scenarios: the goldens are its own`);
    for (const id of entries) {
      const s = byId.get(id);
      const missing = s === undefined ? [] : missingApis(runner, s);
      if (s === undefined) problems.push(`runners.json: ${runner.name} lists ${id}, but there is no such scenario`);
      else if (s.pending !== undefined) problems.push(`runners.json: ${runner.name} lists ${id}, which is pending for every runner (${s.pending.waits_for})`);
      else if (missing.length > 0) problems.push(`runners.json: ${runner.name} lists ${id}, which needs the ${missing.join(', ')} API its SDK doesn't ship: outside its suite, neither pending nor known (ships_later names the version that brings it)`);
      else if (!plays(runner, s, 'direct')) problems.push(`runners.json: ${runner.name} lists ${id}, which is for a ${String(s.durationUnit)} API, and it doesn't play it (its duration_unit is ${runner.duration_unit ?? 'ms'})`);
    }
    // Round 9, item 4: every runner declares the unit its SDK's duration API takes.
    if (runner.duration_unit !== 'ms' && runner.duration_unit !== 's') problems.push(`runners.json: ${runner.name} declares no duration_unit (ms or s)`);
    // Each known entry is structural (harness/known.ts; review B2): one task, the paths it differs at, both values.
    for (const k of runner.known ?? []) problems.push(...entryProblems(k).map((p) => `runners.json: ${runner.name}'s known ${p}`));
    for (const id of Object.keys(runner.pending ?? {})) if ((runner.known ?? []).some((k) => k.scenario === id)) problems.push(`runners.json: ${runner.name} lists ${id} as both known and pending`);
    for (const [id, why] of Object.entries(runner.pending ?? {})) if (why === '') problems.push(`runners.json: ${runner.name}'s pending ${id} needs its reason`);
    // The APIs: each one the scenario format names, shipped or due in a named version, never both.
    for (const api of [...(runner.ships ?? []), ...Object.keys(runner.ships_later ?? {})]) {
      if (!API_NAMES.includes(api)) problems.push(`runners.json: ${runner.name} names the ${api} API, which the scenario format doesn't (needs: ${API_NAMES.join(', ')})`);
    }
    for (const api of Object.keys(runner.ships_later ?? {})) if ((runner.ships ?? []).includes(api)) problems.push(`runners.json: ${runner.name} both ships ${api} and names a later version for it`);
    const outside = outsideSuite(runner, scenarios);
    if (runner.reference) {
      if (outside.size > 0) problems.push(`the reference runner ${runner.name} doesn't ship the ${[...outside.keys()].join(', ')} API: the goldens need every scenario played`);
      continue;
    }
    for (const [api, ids] of outside) {
      const later = runner.ships_later?.[api];
      if (later === undefined || later.trim() === '') {
        problems.push(`${runner.name} leaves ${ids.join(', ')} outside its suite (the ${api} API), but runners.json's ships_later doesn't name the version that brings it`);
        continue;
      }
      const version = later.split(':')[0]!.trim();
      const row = table.get(`${runner.name} ${api}`);
      listed.add(`${runner.name} ${api}`);
      if (row === undefined || row.version !== version || canonical(row.ids) !== canonical([...ids].sort())) {
        problems.push(`coverage.md's "Outside a runner's suite" must list \`${runner.name}\`, \`${api}\`, ${version}: ${ids.map((id) => `\`${id}\``).join(', ')}`);
      }
    }
    if (runner.sdk === undefined) {
      problems.push(`runners.json: ${runner.name} names no sdk package file, so its version can't be checked`);
      continue;
    }
    const version = versionOf(runner);
    if (Number(version.split('.')[0]) >= 1 && entries.length > 0) problems.push(`${runner.name}'s SDK is ${version}, yet runners.json still lists ${entries.join(', ')} as known or pending for it`);
  }
  const names = new Set(runners.map((r) => r.name));
  for (const key of table.keys()) {
    if (names.has(key.split(' ')[0]!) && !listed.has(key)) problems.push(`coverage.md lists ${key} outside a runner's suite, but that runner's SDK ships it, or no scenario needs it`);
  }
  return problems;
}

const coverageText = (): string => readFileSync(join(CONFORMANCE, 'coverage.md'), 'utf8');
const packageVersion = (runner: RunnerSpec): string => sdkVersion(runner.sdk!);

test("conformance: an SDK runner's known discrepancies and pending scenarios name scenarios that run, and are gone by the SDK's 1.0", async () => {
  const scenarios = loadScenarios();
  expect(runnerProblems(loadRunners(), scenarios, packageVersion, coverageText())).toEqual([]);
  // Each runner's scenarios outside its suite, by API and the version that brings it: the next version's work.
  const report = loadRunners().map((r) => `${r.name}: ${[...outsideSuite(r, scenarios)].map(([api, ids]) => `${api} (${String(r.ships_later?.[api]).split(':')[0]!}): ${ids.join(', ')}`).join('; ') || 'every scenario in its suite'}`);
  console.log(`conformance: outside each runner's suite (release gate 4):\n  ${report.join('\n  ')}`);
});

test("conformance: release gate 4 counts the APIs an SDK ships: a 1.x SDK without E22's agent API lists nothing pending or known (STATUS, 2026-11-13)", async () => {
  const scenarios = loadScenarios();
  const runners = loadRunners();
  const python = runners.find((r) => r.name === 'python')!;
  const sql = runners.find((r) => r.reference)!;
  const agents = scenarios.find((s) => s.id === 'agents/budget-crash-charged')!;
  expect(agents.needs).toEqual(['agents']);
  // Outside Python's suite (its SDK doesn't ship the agent API until 1.1), in the reference runner's.
  expect([plays(python, agents), missingApis(python, agents)]).toEqual([false, ['agents']]);
  expect([plays(sql, agents), missingApis(sql, agents)]).toEqual([true, []]);
  // Python at 1.0.0: main's check refused it, as E22's scenario was listed pending; it is outside the suite now.
  const at1 = (): string => '1.0.0';
  expect(runnerProblems([python], scenarios, at1, coverageText())).toEqual([]);
  // Not vacuous: the 1.x rule stays (a pending entry for a scenario it plays), a scenario outside the
  // suite can't be listed pending, the version that brings an API must be named, coverage.md must show
  // it, and the reference runner ships every API.
  const pendingPlayed = runnerProblems([{ ...python, pending: { 'lifecycle/two-steps': 'an API it lacks' } }], scenarios, at1, coverageText()).join('\n');
  expect(pendingPlayed).toMatch(/python's SDK is 1\.0\.0, yet runners\.json still lists lifecycle\/two-steps as known or pending for it/);
  const pendingOutside = runnerProblems([{ ...python, pending: { 'agents/budget-crash-charged': 'no agent API' } }], scenarios, at1, coverageText()).join('\n');
  expect(pendingOutside).toMatch(/python lists agents\/budget-crash-charged, which needs the agents API its SDK doesn't ship: outside its suite, neither pending nor known/);
  expect(runnerProblems([{ ...python, ships_later: {} }], scenarios, at1, coverageText()).join('\n')).toMatch(/python leaves agents\/budget-crash-charged outside its suite \(the agents API\), but runners\.json's ships_later doesn't name the version that brings it/);
  expect(runnerProblems([python], scenarios, at1, coverageText().replace("\n## Outside a runner's suite\n", '\n## Elsewhere\n')).join('\n')).toMatch(/coverage\.md's "Outside a runner's suite" must list `python`, `agents`, 1\.1: `agents\/budget-crash-charged`/);
  // An SDK that ships the API plays its scenarios: coverage.md may no longer list it outside.
  expect(runnerProblems([{ ...python, ships: ['agents'], ships_later: {} }], scenarios, at1, coverageText()).join('\n')).toMatch(/coverage\.md lists python agents outside a runner's suite, but that runner's SDK ships it/);
  expect(runnerProblems([{ ...sql, ships: [] }], scenarios, at1, coverageText()).join('\n')).toMatch(/the reference runner sql doesn't ship the agents(, [a-z_]+)* API/);
  expect(runnerProblems([{ ...python, ships: ['telepathy'] }], scenarios, at1, coverageText()).join('\n')).toMatch(/python names the telepathy API, which the scenario format doesn't/);
});

test('conformance: goldens exist exactly for the scenarios that run', async () => {
  const scenarios = loadScenarios();
  const problems: string[] = [];
  for (const s of scenarios) {
    const has = existsSync(goldenPath(s.id));
    if (s.pending === undefined && !has) problems.push(`${s.id} runs but has no golden`);
    if (s.pending !== undefined && has) problems.push(`${s.id} is pending (waits for ${s.pending.waits_for}) but has a golden`);
  }
  const dir = join(CONFORMANCE, 'goldens');
  const ids = new Set(scenarios.map((s) => s.id));
  for (const file of readdirSync(dir, { recursive: true, encoding: 'utf8' }).filter((f) => f.endsWith('.json'))) {
    const id = relative(dir, join(dir, file)).replace(/\\/g, '/').replace(/\.json$/, '');
    if (!ids.has(id)) problems.push(`conformance/goldens/${file} belongs to no scenario`);
  }
  expect(problems).toEqual([]);
});
