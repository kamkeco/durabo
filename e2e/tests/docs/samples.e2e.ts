// Every sample on the site is tested or illustrative (E21: "every code sample runs in CI"). A sample
// is a fenced code block on a page of site/docs; support.ts gives the rules, site/README.md the form.

import { expect, test } from '../../fixtures/index.ts';
import { claimedSamples, DocPage, parseSamples, sampleProblems, sitePages } from './support.ts';

const fence = '```';

test.describe('docs: samples', () => {
  test('every sample on every page is tested by a docs test, or illustrative for a reason that holds', async () => {
    const claims = claimedSamples();
    const problems: string[] = [];
    for (const path of sitePages()) {
      const page = new DocPage(path);
      problems.push(...sampleProblems(page.samples, claims.get(path) ?? new Set()));
    }
    expect(problems).toEqual([]);
    // A test that takes a sample from a page that doesn't exist, or an id the page doesn't have,
    // fails when it runs; this catches the same thing before.
    for (const [path, ids] of claims) {
      const page = new DocPage(path);
      for (const id of ids) expect(page.samples.some((s) => s.attrs['data-test'] === id), `${path} has data-test="${id}"`).toBe(true);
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
});
