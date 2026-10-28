// Golden files: conformance/goldens/<scenario id>.json, one per scenario, shared by every runner.
// They are written only with RIPRESA_CONFORMANCE_UPDATE=1, only from the reference runner, and
// only when the run met the scenario's own expectations; a reviewer reads the diff (one line per
// transition, attempt, checkpoint, effect or call) before it is committed.

import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

import { formatGolden, type JsonObject, parseJson } from './json.ts';
import { CONFORMANCE } from './scenario.ts';

export const UPDATE = process.env.RIPRESA_CONFORMANCE_UPDATE === '1';

export function goldenPath(id: string): string {
  return join(CONFORMANCE, 'goldens', `${id}.json`);
}

/** A unified diff of two texts by lines, with two lines of context, at most `limit` lines long. */
export function lineDiff(before: string, after: string, limit = 80): string {
  const a = before.split('\n');
  const b = after.split('\n');
  const lcs: number[][] = Array.from({ length: a.length + 1 }, () => new Array<number>(b.length + 1).fill(0));
  for (let i = a.length - 1; i >= 0; i--) {
    for (let j = b.length - 1; j >= 0; j--) {
      lcs[i]![j] = a[i] === b[j] ? lcs[i + 1]![j + 1]! + 1 : Math.max(lcs[i + 1]![j]!, lcs[i]![j + 1]!);
    }
  }
  const ops: Array<[' ' | '-' | '+', string]> = [];
  let i = 0;
  let j = 0;
  while (i < a.length || j < b.length) {
    if (i < a.length && j < b.length && a[i] === b[j]) ops.push([' ', a[i++]!]), j++;
    else if (j < b.length && (i === a.length || lcs[i]![j + 1]! >= lcs[i + 1]![j]!)) ops.push(['+', b[j++]!]);
    else ops.push(['-', a[i++]!]);
  }
  const keep = ops.map((op, k) => ops.slice(Math.max(0, k - 2), k + 3).some(([t]) => t !== ' '));
  const out: string[] = [];
  ops.forEach(([t, line], k) => {
    if (keep[k]) out.push(`${t} ${line}`);
    else if (keep[k - 1]) out.push('  …');
  });
  return (out.length > limit ? [...out.slice(0, limit), `  … ${out.length - limit} more line(s)`] : out).join('\n');
}

/** Compares a run with its golden (or writes it, when updating). Returns the problems found. */
export function compareGolden(id: string, actual: JsonObject, options: { update: boolean }): string[] {
  const text = `${formatGolden(actual)}\n`;
  const path = goldenPath(id);
  if (options.update) {
    mkdirSync(dirname(path), { recursive: true });
    writeFileSync(path, text);
    return [];
  }
  if (!existsSync(path)) {
    return [`no golden conformance/goldens/${id}.json: generate it with RIPRESA_CONFORMANCE_UPDATE=1 scripts/e2e.sh --grep "${id}" and review it. This run:\n${text}`];
  }
  const expected = `${formatGolden(parseJson(readFileSync(path, 'utf8'), path) as JsonObject)}\n`;
  if (expected === text) return [];
  return [`differs from conformance/goldens/${id}.json (- golden, + this run):\n${lineDiff(expected, text)}`];
}
