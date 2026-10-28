// The conformance suite's bookkeeping: scenarios match the schema, conformance/coverage.md agrees
// with what the scenarios declare, every guarantee in scope has a scenario that runs, and goldens
// exist exactly for the scenarios that run.

import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { join, relative } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { goldenPath } from './harness/golden.ts';
import { parseJson } from './harness/json.ts';
import { CONFORMANCE, loadScenarios, validate } from './harness/scenario.ts';

/** Guarantees this slice covers: the engine core's rows of the traceability table, and E14's topics. */
const IN_SCOPE = ['T1', 'T2', 'T3', 'T8', 'T9', 'T10', 'T11', 'T12', 'T13', 'T17', 'T18', 'T19', 'T21', 'T23',
  'codec', 'timeouts', 'retries', 'cancellation', 'shutdown', 'recovery'];
/** Rows that wait for another epic, or have no runner behaviour at all. */
const LATER = ['T4', 'T5', 'T6', 'T7', 'T14', 'T15', 'T16', 'T20', 'T22'];

interface Row {
  running: string[];
  pending: string[];
  cell: string;
}

function coverageTable(): Map<string, Row> {
  const rows = new Map<string, Row>();
  const text = readFileSync(join(CONFORMANCE, 'coverage.md'), 'utf8');
  for (const line of text.split('\n')) {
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
    "script": [{"do": "await_kill_point", "point": "somewhere"}], "surprise": true, "error_types": ["card_declined", "value_profile"]}`));
  expect(broken.join('\n')).toMatch(/expect is required/);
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
