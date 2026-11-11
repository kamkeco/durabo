// docs/spec/research-faults.md (E15, Done-when 3) lists every fault the research reproduced in
// pgtask and Absurd, each with the Ripresa tests that show Ripresa doesn't have it. Every row links
// at least one test, and every link names a file under e2e/tests that holds a test of that title
// (or, for a title built from a template, the template as written), so a renamed or deleted test
// fails here, as the failure-model page's links do (failure-model.e2e.ts).

import { existsSync, readFileSync } from 'node:fs';
import { dirname, join, relative, resolve } from 'node:path';

import { REPO_ROOT } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';

const PAGE = join(REPO_ROOT, 'docs', 'spec', 'research-faults.md');
const TESTS = join(REPO_ROOT, 'e2e', 'tests');

/** A test file's titles: literal ones, and templates as written in the source. */
function titles(file: string): Set<string> {
  const source = readFileSync(file, 'utf8');
  const out = new Set<string>();
  for (const m of source.matchAll(/\btest\(\s*(['"`])((?:\\.|(?!\1)[\s\S])*?)\1/g)) {
    out.add((m[2] as string).replace(/\\(['"`\\])/g, '$1'));
  }
  return out;
}

interface Row {
  readonly id: string;
  readonly line: number;
  readonly cells: string[];
}

function rows(markdown: string): Row[] {
  const out: Row[] = [];
  markdown.split('\n').forEach((text, i) => {
    const m = text.match(/^\| ([PA]\d+) \|/);
    if (m === null) return;
    out.push({ id: m[1] as string, line: i + 1, cells: text.split(' | ').map((c) => c.replace(/^\| |\s*\|$/g, '')) });
  });
  return out;
}

/** The links of a markdown fragment as [title, absolute target]. */
function links(markdown: string): [string, string][] {
  return [...markdown.matchAll(/\[((?:[^[\]]|\[[^\]]*\])+)\]\(([^()\s#]+)(#[^)]*)?\)/g)].map((m) => [m[1] as string, resolve(dirname(PAGE), m[2] as string)]);
}

test.describe('docs: the research faults', () => {
  test('every fault the research reproduced names a Ripresa test, and every test it names exists with that title', () => {
    const page = readFileSync(PAGE, 'utf8');
    const table = rows(page);
    const problems: string[] = [];
    const ids = table.map((r) => r.id);
    expect(new Set(ids).size, 'row ids are unique').toBe(ids.length);
    let tests = 0;
    for (const row of table) {
      const where = `research-faults.md:${row.line} (${row.id})`;
      if (row.cells.length !== 4) problems.push(`${where}: ${row.cells.length} cells, not 4`);
      if (!(row.cells[1] ?? '').trim()) problems.push(`${where}: no fault`);
      if (!(row.cells[2] ?? '').trim()) problems.push(`${where}: no source in the research`);
      const named = links(row.cells[3] ?? '').filter(([, target]) => !relative(TESTS, target).startsWith('..'));
      if (named.length === 0) problems.push(`${where}: names no test`);
      for (const [title, target] of named) {
        tests += 1;
        const file = relative(REPO_ROOT, target);
        if (!existsSync(target)) problems.push(`${where}: ${file} doesn't exist`);
        else if (!titles(target).has(title)) problems.push(`${where}: ${file} has no test titled "${title}"`);
      }
    }
    // Every link elsewhere on the page resolves too (the research reports, the new tests' file).
    for (const [, target] of links(page)) if (!existsSync(target)) problems.push(`research-faults.md: ${relative(REPO_ROOT, target)} doesn't exist`);
    expect(problems).toEqual([]);

    // Both projects are covered, and the counts the page gives are its own.
    const pgtask = ids.filter((id) => id.startsWith('P')).length;
    const absurd = ids.filter((id) => id.startsWith('A')).length;
    expect(pgtask).toBeGreaterThan(0);
    expect(absurd).toBeGreaterThan(0);
    expect(page).toContain(`${table.length} rows (${pgtask} pgtask, ${absurd} Absurd)`);
    console.log(`research faults: ${table.length} rows (${pgtask} pgtask, ${absurd} Absurd), ${tests} test links`);
  });

  test('a row that names a test missing from its file fails the check', () => {
    // The check's own control: a title no file holds, and a file that doesn't exist.
    const file = join(TESTS, 'waits', 'cascade.e2e.ts');
    expect(titles(file).has('cancelling the root of a 10,000-level chain cancels every level, iteratively')).toBe(true);
    expect(titles(file).has('cancelling the root of a 10,000-level chain cancels every level, recursively')).toBe(false);
    expect(titles(join(TESTS, 'claims', 'backlog-shapes.ts')).has('a claim costs the same over ${sizes} tasks ${shape.name}')).toBe(true);
    expect(existsSync(join(TESTS, 'waits', 'no-such.e2e.ts'))).toBe(false);
    const [row] = rows('| P1 | a fault | p1 | [a title](../../e2e/tests/waits/no-such.e2e.ts) |');
    expect(row?.cells.length).toBe(4);
    expect(links(row?.cells[3] ?? '')).toEqual([['a title', join(TESTS, 'waits', 'no-such.e2e.ts')]]);
  });
});
