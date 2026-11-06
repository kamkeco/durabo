// Every sample on the site is tested or illustrative (E21: "every code sample runs in CI"). A sample
// is a fenced code block a page of the site renders as code, found by the site's own Markdown;
// support.ts gives the rules, site/README.md the form.

import { expect, test } from '../../fixtures/index.ts';
import { claimedSamples, DocPage, parseSamples, sampleProblems, scanPages, sitePages } from './support.ts';

const fence = '```';

test.describe('docs: samples', () => {
  test('every sample on every page is tested by a docs test, or illustrative for a reason that holds', async () => {
    const claims = claimedSamples();
    const problems: string[] = [];
    const pages = DocPage.all(sitePages());
    for (const page of pages) {
      problems.push(...page.problems, ...sampleProblems(page.samples, claims.get(page.path) ?? new Set()));
    }
    expect(problems).toEqual([]);
    // A test that takes a sample from a page that doesn't exist, or an id the page doesn't have,
    // fails when it runs; this catches the same thing before.
    for (const page of DocPage.all([...claims.keys()])) {
      for (const id of claims.get(page.path) ?? []) expect(page.samples.some((s) => s.attrs['data-test'] === id), `${page.path} has data-test="${id}"`).toBe(true);
    }
  });

  test('the rules catch an unmarked sample, an unclaimed one, and runnable code marked illustrative', () => {
    const page = [
      `${fence}python`,
      'print("unmarked")',
      fence,
      `${fence}{.python data-test="claimed"}`,
      'print("tested")',
      fence,
      `${fence}{.python data-test="unclaimed"}`,
      'print("nobody runs me")',
      fence,
      `${fence}{.python data-test="both" data-illustrative="fragment: x"}`,
      'def f(:',
      fence,
      `${fence}{.sh data-illustrative="needs-docker: no docker here"}`,
      'echo hello',
      fence,
      `${fence}{.sh data-illustrative="placeholder: nothing to replace"}`,
      'echo hello',
      fence,
      `${fence}{.python data-illustrative="fragment: but it compiles"}`,
      'print(1)',
      fence,
      `${fence}{.python data-illustrative="excerpt: not in a tested sample"}`,
      'print("elsewhere")',
      fence,
      `${fence}{.python data-illustrative="because"}`,
      'def f(:',
      fence,
      `${fence}{.text data-test="claimed-out" data-output="nothing"}`,
      'tested',
      fence,
      // Each of these holds.
      `${fence}{.sh data-illustrative="needs-docker: the tests have their own server"}`,
      'docker run -d postgres:17',
      fence,
      `${fence}{.sh data-illustrative="placeholder: the reader's URL"}`,
      'git clone <repository> ripresa',
      fence,
      `${fence}{.python data-illustrative="excerpt: a line of the tested sample"}`,
      'print("tested")',
      fence,
      `    ${fence}{.python data-illustrative="fragment: a signature"}`,
      '    def step(name, fn) -> T',
      `    ${fence}`,
    ].join('\n');
    const samples = parseSamples(page, 'probe.md');
    expect(samples).toHaveLength(14);
    const problems = sampleProblems(samples, new Set(['claimed', 'claimed-out']));
    const lines = problems.map((p) => Number(/^probe\.md:(\d+):/.exec(p)?.[1]));
    // One problem per bad sample, at its fence, and none for the four that hold.
    expect(problems.join('\n')).toMatch(/probe\.md:1: a sample's info string is in braces/);
    expect(problems.join('\n')).toMatch(/probe\.md:7: no test in e2e\/tests\/docs runs data-test="unclaimed"/);
    expect(problems.join('\n')).toMatch(/probe\.md:10: a sample is either tested/);
    expect(problems.join('\n')).toMatch(/probe\.md:13: "needs-docker", but the sample uses neither/);
    expect(problems.join('\n')).toMatch(/probe\.md:16: "placeholder", but the sample holds no <placeholder>/);
    expect(problems.join('\n')).toMatch(/probe\.md:19: "fragment", but the Python compiles/);
    expect(problems.join('\n')).toMatch(/probe\.md:22: "excerpt", but its lines aren't all in a tested sample/);
    expect(problems.join('\n')).toMatch(/probe\.md:25: an illustrative sample says why/);
    expect(problems.join('\n')).toMatch(/probe\.md:25: unknown reason "because"/);
    expect(problems.join('\n')).toMatch(/probe\.md:28: data-output="nothing" names no tested sample/);
    expect([...new Set(lines)].sort((a, b) => a - b)).toEqual([1, 7, 10, 13, 16, 19, 22, 25, 28]);
  });

  // Review B2: the old scanner saw only fences at the start of a line, behind spaces, so a sample in a
  // blockquote escaped every rule while the site showed it as code.
  test('a sample is found wherever the site renders it: a blockquote, a list item, an admonition, a tab, a details block', () => {
    const containers: Record<string, string[]> = {
      blockquote: ['> Note:', '>', `> ${fence}python`, '> print("untested")', `> ${fence}`],
      'nested blockquote': ['> > ' + fence + 'python', '> > print("untested")', '> > ' + fence],
      'list item': ['- a step', '', `    ${fence}python`, '    print("untested")', `    ${fence}`],
      'numbered list item': ['1. a step', '', `   ${fence}python`, '   print("untested")', `   ${fence}`],
      admonition: ['!!! note', '', `    ${fence}python`, '    print("untested")', `    ${fence}`],
      tab: ['=== "Python"', '', `    ${fence}python`, '    print("untested")', `    ${fence}`],
      details: ['??? "More"', '', `    ${fence}python`, '    print("untested")', `    ${fence}`],
      'list in an admonition': ['!!! tip', '', '    - a step', '', `        ${fence}python`, '        print("untested")', `        ${fence}`],
    };
    const names = Object.keys(containers);
    const scans = scanPages(names.map((name) => ({ page: `${name}.md`, markdown: ['# Probe', '', ...(containers[name] as string[]), ''].join('\n') })));
    names.forEach((name, i) => {
      const { samples, problems } = scans[i] as (typeof scans)[number];
      expect(problems, name).toEqual([]);
      expect(samples.map((s) => ({ lang: s.lang, code: s.code })), `${name}: one sample, as rendered`).toEqual([{ lang: 'python', code: 'print("untested")\n' }]);
      const opening = (containers[name] as string[]).findIndex((l) => l.includes(fence)) + 3;
      expect(sampleProblems(samples, new Set()), name).toEqual([`${name}.md:${opening}: a sample's info string is in braces, with data-test or data-illustrative (found "python")`]);
    });

    // A fence the site shows as text is caught too: an info string SuperFences rejects (attributes
    // outside braces), and a fence that never closes.
    const text = scanPages([{ page: 'text.md', markdown: [`${fence}python data-test="x"`, 'print(1)', fence, '', 'end'].join('\n') }])[0];
    expect(text?.samples).toEqual([]);
    expect(text?.problems).toEqual([
      'text.md:1: the site renders this fence as text, not code (SuperFences rejects its info string)',
      'text.md:3: the site renders this fence as text, not code (it never closes)',
    ]);
  });
});
