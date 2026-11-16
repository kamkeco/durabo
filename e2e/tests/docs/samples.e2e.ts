// Every sample on the site is tested or illustrative (E21: "every code sample runs in CI"). A sample
// is a fenced code block a page of the site renders as code, found by the site's own Markdown;
// support.ts gives the rules, site/README.md the form.

import { expect, test } from '../../fixtures/index.ts';
import { claimedSamples, DocPage, mountedFiles, notOwnChecks, OWN_CHECKS, parseSamples, sampleProblems, scanPages, sitePages } from './support.ts';

const fence = '```';

test.describe('docs: samples', () => {
  test('every sample on every page is tested by a docs test, or illustrative for a reason that holds', async () => {
    const claims = claimedSamples();
    const problems: string[] = [];
    // The site's own pages and every file it mounts, the Python SDK's README included.
    const mounted = [...mountedFiles().values()];
    expect(mounted).toContain('reference/python-sdk.md');
    expect(mounted.length).toBeGreaterThanOrEqual(10);
    const pages = DocPage.all([...sitePages(), ...mounted]);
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
      // Another library's code (a migration guide's "before"): only code that uses one, and never Ripresa.
      `${fence}{.python data-illustrative="other-library: but it's plain Python"}`,
      'print("mine")',
      fence,
      `${fence}{.python data-illustrative="other-library: but it's Ripresa too"}`,
      'from dbos import DBOS',
      'import ripresa',
      fence,
      `${fence}{.python data-illustrative="other-library: Absurd's worker"}`,
      'from absurd_sdk import Absurd',
      fence,
      `${fence}{.sh data-illustrative="other-library: DBOS's CLI"}`,
      'dbos migrate',
      fence,
    ].join('\n');
    const samples = parseSamples(page, 'probe.md');
    expect(samples).toHaveLength(18);
    const problems = sampleProblems(samples, new Set(['claimed', 'claimed-out']));
    const lines = problems.map((p) => Number(/^probe\.md:(\d+):/.exec(p)?.[1]));
    // One problem per bad sample, at its fence, and none for the six that hold.
    expect(problems.join('\n')).toMatch(/probe\.md:1: a sample's info string is in braces/);
    expect(problems.join('\n')).toMatch(/probe\.md:7: no test in e2e\/tests\/docs runs data-test="unclaimed"/);
    expect(problems.join('\n')).toMatch(/probe\.md:10: a sample is either tested/);
    expect(problems.join('\n')).toMatch(/probe\.md:13: "needs-docker", but the sample uses neither/);
    expect(problems.join('\n')).toMatch(/probe\.md:16: "placeholder", but the sample holds no <placeholder>/);
    expect(problems.join('\n')).toMatch(/probe\.md:19: "fragment", but the Python compiles/);
    expect(problems.join('\n')).toMatch(/probe\.md:22: "excerpt", but its lines aren't a run of a tested sample's lines/);
    expect(problems.join('\n')).toMatch(/probe\.md:25: an illustrative sample says why/);
    expect(problems.join('\n')).toMatch(/probe\.md:25: unknown reason "because"/);
    expect(problems.join('\n')).toMatch(/probe\.md:28: data-output="nothing" names no tested sample/);
    expect(problems.join('\n')).toMatch(/probe\.md:43: "other-library", but the sample uses none of Absurd, DBOS/);
    expect(problems.join('\n')).toMatch(/probe\.md:46: "other-library", but the sample names Ripresa beside DBOS/);
    expect([...new Set(lines)].sort((a, b) => a - b)).toEqual([1, 7, 10, 13, 16, 19, 22, 25, 28, 43, 46]);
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

  test('the language may precede the braces; a JSON fragment must not parse, and a diagram is Mermaid', () => {
    const page = [
      `${fence}sql {data-test="claimed"}`,
      'select 1;',
      fence,
      `${fence}json {data-illustrative="fragment: but it parses"}`,
      '{"format": 1}',
      fence,
      `${fence}sql {data-illustrative="diagram: but it is SQL"}`,
      'select 1;',
      fence,
      // These hold.
      `${fence}json {data-illustrative="fragment: a shape with ..."}`,
      '{"format": 1, ...}',
      fence,
      `${fence}mermaid {data-illustrative="diagram: the states"}`,
      'stateDiagram-v2',
      fence,
    ].join('\n');
    const samples = parseSamples(page, 'forms.md');
    expect(samples.map((s) => [s.braced, s.lang])).toEqual([
      [true, 'sql'],
      [true, 'json'],
      [true, 'sql'],
      [true, 'json'],
      [true, 'mermaid'],
    ]);
    expect(samples[0]?.attrs).toEqual({ 'data-test': 'claimed' });
    expect(sampleProblems(samples, new Set(['claimed']))).toEqual([
      'forms.md:4: "fragment", but the JSON parses: a test can check it',
      'forms.md:7: "diagram" is for a Mermaid diagram; this sample is sql',
    ]);
  });

  test('"own-checks" holds only for shell commands that are the repository\'s own checks and suites', () => {
    const page = [
      `${fence}sh {data-illustrative="own-checks: the SDK's checks"}`,
      'uv sync                      # Python 3.13',
      'uv run mypy && uv run pyright   # strict',
      'uv run ruff check && uv run ruff format --check',
      'RIPRESA_PYTHON=3.14 scripts/e2e.sh tests/sdk-python  # another CPython',
      fence,
      // Each of these is a command a test can run.
      `${fence}sh {data-illustrative="own-checks: but it runs a program"}`,
      'uv sync',
      'uv run python -m ripresa migrate',
      fence,
      `${fence}sh {data-illustrative="own-checks: but it pipes"}`,
      'scripts/e2e.sh tests/docs | tee log',
      fence,
      `${fence}python {data-illustrative="own-checks: but it is Python"}`,
      'print(1)',
      fence,
    ].join('\n');
    const problems = sampleProblems(parseSamples(page, 'checks.md'), new Set());
    expect(problems).toEqual([
      `checks.md:7: "own-checks", but "uv run python -m ripresa migrate" isn't one of the repository's own checks (${OWN_CHECKS.join(', ')}): a test can run it`,
      `checks.md:11: "own-checks", but "scripts/e2e.sh tests/docs | tee log" isn't one of the repository's own checks (${OWN_CHECKS.join(', ')}): a test can run it`,
      `checks.md:14: "own-checks", but "a python sample" isn't one of the repository's own checks (${OWN_CHECKS.join(', ')}): a test can run it`,
    ]);
  });

  // Review B2, slice 3: a single `&` neither split a line nor was refused, so an own check could
  // hide a second command the shell runs (`uv sync & printf X`).
  test('"own-checks" refuses every shell operator it doesn\'t read: a background command, quotes, comments', () => {
    const page = [`${fence}sh {data-illustrative="own-checks: probe"}`, 'uv sync & printf UNTESTED', fence].join('\n');
    expect(sampleProblems(parseSamples(page, 'probe.md'), new Set())).toEqual([
      `probe.md:1: "own-checks", but "uv sync & printf UNTESTED" isn't one of the repository's own checks (${OWN_CHECKS.join(', ')}): a test can run it`,
    ]);
    const refused: [string, string[]][] = [
      // Each runs a command that isn't an own check, or could.
      ['uv sync & printf X', ['uv sync & printf X']],
      ['uv sync&printf X', ['uv sync&printf X']],
      ['uv sync &', ['uv sync &']],
      ['scripts/e2e.sh tests/docs > log', ['scripts/e2e.sh tests/docs > log']],
      ['scripts/e2e.sh < input', ['scripts/e2e.sh < input']],
      ['scripts/lint.sh `printf X`', ['scripts/lint.sh `printf X`']],
      ['scripts/lint.sh $(printf X)', ['scripts/lint.sh $(printf X)']],
      ['scripts/e2e.sh --grep "$(printf X)"', ['scripts/e2e.sh --grep "$(printf X)"']],
      ['(uv sync)', ['(uv sync)']],
      ['uv sync \\', ['uv sync \\']],
      ['scripts/e2e.sh tests/*', ['scripts/e2e.sh tests/*']],
      // A comment starts only where the shell's does: not inside quotes, not inside a word.
      ["scripts/e2e.sh --grep 'a # b' && printf X", ['printf X']],
      ['scripts/e2e.sh --grep "a # b" ; printf X', ['printf X']],
      ['uv sync#; printf X', ['uv sync#; printf X']],
      // A quote left open runs on into the next line, which the shell then reads as its text.
      ["scripts/e2e.sh --grep 'a\nb' & printf X", ["scripts/e2e.sh --grep 'a", "b' & printf X"]],
      // Only the suite's own settings go before a command.
      ['PATH=/tmp/elsewhere scripts/e2e.sh', ['PATH=/tmp/elsewhere scripts/e2e.sh']],
      ['RIPRESA_PYTHON=3.14', ['RIPRESA_PYTHON=3.14']],
      ['uv sync && && uv sync', ['uv sync && && uv sync']],
    ];
    for (const [code, problems] of refused) expect(notOwnChecks(code), code).toEqual(problems);
    // Quotes hold their operators as text, and a comment holds anything.
    for (const code of ["scripts/e2e.sh --grep 'a; b && c | d & e'", 'scripts/e2e.sh --grep "x || y"', 'uv sync  # & printf X; `x` $(y) | z', 'uv sync &&', 'RIPRESA_PYTHON=3.14 scripts/e2e.sh tests/sdk-python']) {
      expect(notOwnChecks(code), code).toEqual([]);
    }
  });

  // Review B3: excerpts were compared with trailing whitespace trimmed and blank lines dropped, which
  // matter inside a Python multiline string: 'hello  \nworld' isn't 'hello\nworld'.
  test('an excerpt matches its tested sample byte for byte, after only its container\'s indentation', () => {
    const tested = [`${fence}{.python data-test="tested"}`, 'value = """hello  ', '', 'world"""', 'print(repr(value))', fence, ''];
    const excerpt = (name: string, lines: string[], prefix = ''): string[] => [
      `${prefix}${fence}{.python data-illustrative="excerpt: ${name}"}`,
      ...lines.map((l) => (l === '' ? prefix.trimEnd() : prefix + l)),
      `${prefix}${fence}`,
      '',
    ];
    const page = [
      ...tested,
      ...excerpt('trailing spaces dropped', ['value = """hello', '', 'world"""']),
      ...excerpt('blank line dropped', ['value = """hello  ', 'world"""']),
      ...excerpt('a line skipped', ['value = """hello  ', '', 'print(repr(value))']),
      ...excerpt('spaces added', ['value = """hello  ', '', 'world""" ']),
      // These hold: the same bytes, at the top level, in an admonition and in a blockquote.
      ...excerpt('exact', ['value = """hello  ', '', 'world"""']),
      '!!! note',
      '',
      ...excerpt('exact, indented', ['value = """hello  ', '', 'world"""', 'print(repr(value))'], '    '),
      ...excerpt('exact, quoted', ['', 'world"""'], '> '),
    ].join('\n');
    const samples = parseSamples(page, 'excerpt.md');
    expect(samples.map((s) => s.attrs['data-illustrative'] ?? s.attrs['data-test'])).toEqual([
      'tested',
      'excerpt: trailing spaces dropped',
      'excerpt: blank line dropped',
      'excerpt: a line skipped',
      'excerpt: spaces added',
      'excerpt: exact',
      'excerpt: exact, indented',
      'excerpt: exact, quoted',
    ]);
    const bad = new Set(samples.slice(1, 5).map((s) => s.line));
    const problems = sampleProblems(samples, new Set(['tested']));
    expect(problems.map((p) => Number(/^excerpt\.md:(\d+):/.exec(p)?.[1]))).toEqual([...bad]);
    for (const p of problems) expect(p).toMatch(/"excerpt", but its lines aren't a run of a tested sample's lines of the page, byte for byte/);
  });
});
