// Known discrepancies (conformance/runners.json, a runner's `known`; review B2): what an SDK is
// reported to do differently from the reference runner, each described by where it shows in the
// normalized history, so that it forgives that difference and nothing else. A run passes when:
//
// - the safety audits found nothing (no entry may forgive a safety finding or a failed script step);
// - every difference an entry lists is in the run as described (`actual` at `path` in its task's
//   history), so an entry whose discrepancy is gone fails until it is removed;
// - with each such value put back as the golden has it (`expected`), the history meets the
//   scenario's expectations and equals the golden exactly: any other difference fails.

import { compareGolden } from './golden.ts';
import { canonical, fromPlain, isObject, type Json, type JsonObject, Num } from './json.ts';
import { checkExpectations, type PlayResult, settledLine } from './play.ts';
import type { Scenario } from './scenario.ts';

/** One place a run differs from the golden: a path into one task's history, the golden's value and the run's. */
export interface KnownDifference {
  /** Keys and indexes from the task's history object: `state`, `attempts[0].error.type`, `worker_calls[3].args.error`. */
  path: string;
  expected: unknown;
  actual: unknown;
}

/** A discrepancy reported against an SDK: its id (`TS-2`), where it shows, why it is the SDK's, and every difference it makes. */
export interface KnownEntry {
  id: string;
  scenario: string;
  task: string;
  why: string;
  differences: KnownDifference[];
}

/** `attempts[0].error.type` as `['attempts', 0, 'error', 'type']`; throws on anything else. */
export function parsePath(path: string): Array<string | number> {
  if (!/^[^.[\]]+(\[\d+\]|\.[^.[\]]+)*$/.test(path)) throw new Error(`path ${JSON.stringify(path)} is not keys and [indexes]`);
  return [...path.matchAll(/([^.[\]]+)|\[(\d+)\]/g)].map((m) => (m[2] !== undefined ? Number(m[2]) : m[1]!));
}

function at(value: Json | undefined, path: ReadonlyArray<string | number>): Json | undefined {
  let node = value;
  for (const part of path) {
    if (typeof part === 'number') node = Array.isArray(node) ? node[part] : undefined;
    else node = isObject(node) && Object.hasOwn(node, part) ? node[part] : undefined;
    if (node === undefined) return undefined;
  }
  return node;
}

function put(value: Json, path: ReadonlyArray<string | number>, v: Json): void {
  const parent = at(value, path.slice(0, -1));
  const last = path.at(-1)!;
  if (typeof last === 'number' && Array.isArray(parent)) parent[last] = v;
  else if (typeof last === 'string' && isObject(parent ?? null)) (parent as JsonObject)[last] = v;
}

function clone(value: Json): Json {
  if (Array.isArray(value)) return value.map(clone);
  if (value instanceof Num || !isObject(value)) return value;
  const out = Object.create(null) as JsonObject;
  for (const [k, v] of Object.entries(value)) out[k] = clone(v);
  return out;
}

/** What is wrong with an entry itself, before any run: empty fields, a path that isn't one. */
export function entryProblems(entry: KnownEntry): string[] {
  const out: string[] = [];
  const name = `${entry.id || '(no id)'} (${entry.scenario}, ${entry.task})`;
  for (const k of ['id', 'scenario', 'task', 'why'] as const) if (typeof entry[k] !== 'string' || entry[k] === '') out.push(`${name}: needs ${k}`);
  if (!Array.isArray(entry.differences) || entry.differences.length === 0) out.push(`${name}: lists no differences`);
  for (const d of entry.differences ?? []) {
    try {
      parsePath(d.path);
    } catch (error) {
      out.push(`${name}: ${(error as Error).message}`);
    }
    if (!Object.hasOwn(d, 'expected') || !Object.hasOwn(d, 'actual')) out.push(`${name}: ${String(d.path)} needs both expected and actual`);
    else if (canonical(fromPlain(d.expected)) === canonical(fromPlain(d.actual))) out.push(`${name}: ${d.path} expects what it says the run has`);
  }
  return out;
}

/**
 * Every problem of one run of a scenario, with the runner's known entries for it applied as the
 * header says (none: everything the run found). `update` writes the golden instead (the reference
 * runner, which has no entries).
 */
export function judge(scenario: Scenario, result: PlayResult, entries: readonly KnownEntry[], options: { update: boolean }): string[] {
  if (entries.length === 0) {
    return [...result.safety, ...result.settled.map(settledLine), ...result.expectations, ...compareGolden(scenario.id, result.actual, options)];
  }
  const problems = [...result.safety];
  const corrected = clone(result.actual) as JsonObject;
  const tasks = corrected.tasks as JsonObject;
  for (const entry of entries) {
    for (const d of entry.differences) {
      if (d.path === 'rejected') {
        // Not in the history: the error an enqueue the scenario expects refused was refused with.
        if (!result.settled.some((s) => s.what === 'rejected' && s.task === entry.task && s.got === d.actual && s.want === d.expected)) {
          problems.push(`${entry.id} doesn't show as conformance/runners.json describes it: enqueue ${entry.task} wasn't refused as ${String(d.actual)}. Once the SDK is fixed, remove the entry`);
        }
        continue;
      }
      const path = parsePath(d.path);
      const got = at(tasks[entry.task], path);
      const said = fromPlain(d.actual);
      if (got === undefined || canonical(got) !== canonical(said)) {
        problems.push(`${entry.id} doesn't show as conformance/runners.json describes it: ${entry.task}'s ${d.path} is ${got === undefined ? 'missing' : canonical(got)}, `
          + `not ${canonical(said)}. Once the SDK is fixed, remove the entry; if the discrepancy changed, describe it again`);
        continue;
      }
      put(tasks[entry.task]!, path, fromPlain(d.expected));
    }
  }
  // A script's wait that found its task settled elsewhere is the entry's own `state` difference, or a problem.
  for (const s of result.settled) {
    const covered = entries.some((e) => e.task === s.task && e.differences.some((d) => d.path === (s.what ?? 'state') && d.actual === s.got && d.expected === s.want));
    if (!covered) problems.push(settledLine(s));
  }
  problems.push(...checkExpectations(scenario, corrected), ...compareGolden(scenario.id, corrected, { update: false }));
  return problems;
}
