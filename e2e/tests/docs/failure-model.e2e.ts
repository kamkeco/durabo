// The failure-model page (site/docs/failure-model.md) covers every guarantee of the specification
// (docs/spec/failure-model.md), and each guarantee links to the test that proves it. A link from any
// page of the site to a test is written [test title](path/to/file.e2e.ts): the file must exist and
// hold a test of that title, so a renamed or deleted test fails here, not on a reader.

import { existsSync, readFileSync } from 'node:fs';
import { dirname, join, relative, resolve } from 'node:path';

import { REPO_ROOT } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { PAGES_DIR, sitePages } from './support.ts';

const TESTS = join(REPO_ROOT, 'e2e', 'tests');

/** The literal titles of a test file's tests (titles built from templates aren't linkable). */
function titles(file: string): Set<string> {
  const source = readFileSync(file, 'utf8');
  const out = new Set<string>();
  for (const m of source.matchAll(/\btest\(\s*(['"`])((?:\\.|(?!\1)[\s\S])*?)\1/g)) {
    const raw = m[2] as string;
    if (m[1] === '`' && raw.includes('${')) continue;
    out.add(raw.replace(/\\(['"`\\])/g, '$1'));
  }
  return out;
}

interface TestLink {
  readonly line: number;
  readonly title: string;
  readonly target: string;
}

/** The links of a page that point into e2e/tests, outside code. */
function testLinks(markdown: string, pageFile: string): TestLink[] {
  const out: TestLink[] = [];
  let fenced = false;
  markdown.split('\n').forEach((line, i) => {
    if (/^ *(```|~~~)/.test(line)) fenced = !fenced;
    if (fenced) return;
    for (const m of line.matchAll(/\[((?:[^[\]]|\[[^\]]*\])+)\]\(([^()\s#]+)(#[^)]*)?\)/g)) {
      const target = resolve(dirname(pageFile), m[2] as string);
      if (relative(TESTS, target).startsWith('..')) continue;
      out.push({ line: i + 1, title: m[1] as string, target });
    }
  });
  return out;
}

function linkProblems(markdown: string, pageFile: string): string[] {
  const problems: string[] = [];
  const where = relative(REPO_ROOT, pageFile);
  for (const link of testLinks(markdown, pageFile)) {
    const file = relative(REPO_ROOT, link.target);
    if (!existsSync(link.target)) problems.push(`${where}:${link.line}: ${file} doesn't exist`);
    else if (!titles(link.target).has(link.title)) problems.push(`${where}:${link.line}: ${file} has no test titled "${link.title}"`);
  }
  return problems;
}

/** The guarantees of the specification's failure model: G1, G2, ... from its table. */
function specGuarantees(): string[] {
  const spec = readFileSync(join(REPO_ROOT, 'docs', 'spec', 'failure-model.md'), 'utf8');
  const section = spec.slice(spec.indexOf('## Guarantees'), spec.indexOf('## Summary matrix'));
  return [...section.matchAll(/^\| (G\d+) \|/gm)].map((m) => m[1] as string);
}

test.describe('docs: the failure model', () => {
  test('every guarantee of the specification is on the page, each with a link to a test that exists', () => {
    const file = join(PAGES_DIR, 'failure-model.md');
    const page = readFileSync(file, 'utf8');
    const guarantees = specGuarantees();
    expect(guarantees).toEqual(['G1', 'G2', 'G3', 'G4', 'G5', 'G6', 'G7', 'G8']);
    const sections = page.split(/^### /m).slice(1);
    for (const g of guarantees) {
      const section = sections.find((s) => s.startsWith(`${g} `));
      expect(section, `a section for ${g}`).toBeDefined();
      expect(testLinks(section as string, file).length, `${g} links to a test`).toBeGreaterThan(0);
    }
    expect(linkProblems(page, file)).toEqual([]);
  });

  test('every link to a test, on every page of the site, names a file and a title that exist', () => {
    const problems: string[] = [];
    let links = 0;
    for (const path of sitePages()) {
      const file = join(PAGES_DIR, path);
      const markdown = readFileSync(file, 'utf8');
      links += testLinks(markdown, file).length;
      problems.push(...linkProblems(markdown, file));
    }
    expect(problems).toEqual([]);
    expect(links).toBeGreaterThan(20);
  });

  test('a link to a missing test file, or to a title its file lacks, is caught', () => {
    const file = join(PAGES_DIR, 'failure-model.md');
    const probe = [
      '- [an expired lease that tick has not reaped can neither renew nor complete](../../e2e/tests/engine/fencing.e2e.ts)',
      '- [a title nobody wrote](../../e2e/tests/engine/fencing.e2e.ts)',
      '- [a stale checkpoint changes nothing](../../e2e/tests/engine/no-such-file.e2e.ts)',
      '```',
      '[in code](../../e2e/tests/engine/no-such-file.e2e.ts)',
      '```',
    ].join('\n');
    expect(linkProblems(probe, file)).toEqual([
      'site/docs/failure-model.md:2: e2e/tests/engine/fencing.e2e.ts has no test titled "a title nobody wrote"',
      "site/docs/failure-model.md:3: e2e/tests/engine/no-such-file.e2e.ts doesn't exist",
    ]);
  });

  // Review B4: the page promised that the first maintenance pass after a lease expires reaps the task.
  // The specification promises it to the first pass that can lock the task's row (failure-model.md,
  // "Lost leases"): a pass skips a locked row, so a long, finite transaction delays the recovery.
  test('G3 promises recovery on the first pass that can lock the task, under the progress conditions', () => {
    const page = readFileSync(join(PAGES_DIR, 'failure-model.md'), 'utf8');
    const flat = (s: string): string => s.replace(/\s+/g, ' ');
    const g3 = flat(page.split(/^### /m).find((s) => s.startsWith('G3 ')) ?? '');
    expect(g3).toContain('the first maintenance pass after its lease expires that can lock the task');
    expect(g3).toContain('A pass that finds the task\'s row locked skips it');
    expect(g3).not.toMatch(/first maintenance pass after its lease expires, and/);
    expect(g3).toContain('[an expired lease on a locked task is skipped by every pass while the lock is held, and reaped by the first pass that can lock it](../../e2e/tests/docs/failure-model.e2e.ts)');
    // A6, the specification's progress conditions, are among the page's assumptions.
    const assumptions = flat(page.slice(page.indexOf('## What Ripresa assumes'), page.indexOf('## The guarantees')));
    expect(assumptions).toContain('a transaction that holds a task\'s row lock ends eventually');
    expect(assumptions).toContain('after finitely many sleeps, waits, releases and renewals, unless it\'s cancelled');
  });

  test('an expired lease on a locked task is skipped by every pass while the lock is held, and reaped by the first pass that can lock it', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {}, { retry: { kind: 'fixed', delay_ms: 0 } });
    await e.claimOne('q', { leaseMs: 1000 });
    const holder = await db.session();
    await holder.query('begin');
    await holder.query('select id from ripresa.tasks where id = $1 for update', [id]);
    try {
      // The lease is long expired, and pass after pass skips the task: the lock delays the recovery
      // for as long as it's held, though every assumption holds.
      await e.advance(1001);
      for (let pass = 0; pass < 5; pass += 1) {
        await e.tick();
        expect((await e.task(id)).state, `pass ${pass + 1} with the row locked`).toBe('running');
        await e.advance(60_000);
      }
    } finally {
      await holder.query('rollback');
    }
    // The first pass that can lock the row reaps it.
    await e.tick();
    expect((await e.task(id)).state).toBe('ready');
  });
});
