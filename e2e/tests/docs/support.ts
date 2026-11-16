// What the documentation tests share: the site's pages and their samples, the rules every sample
// follows, the site's build, and a terminal that runs a page's shell samples the way a reader does.
//
// A sample is a fenced code block that a page of the site renders as code, wherever it is: at the top
// level, in a blockquote, a list item, an admonition, a tab, a details block. The site's own Markdown
// finds them (site/samples.py runs mkdocs.yml's extensions, pymdownx.superfences among them), so a
// sample is exactly what the site shows. Its attributes are in braces, the form SuperFences renders
// them from (the language may come first, outside them: GitHub highlights that form too), and carry
// exactly one of these (site/README.md has the details):
//
//   ```{.python title="workflow.py" data-test="workflow"}   tested: a test in this directory takes
//                                                           it from the page by its id and runs it
//   ```{.text data-test="effects-output" data-output="effects"}
//                                                           tested: what sample "effects" printed
//   ```{.sh data-illustrative="needs-docker: ..."}          not run, for the reason given
//   ```sql {data-test="i1"}                                 the same, the language first
//
// Reasons for an illustrative sample, each checked, so runnable code can't hide behind one:
//   needs-docker   the commands use Docker or Podman, which a test doesn't (it has its own server)
//   placeholder    the code holds a <placeholder> the reader replaces
//   excerpt        its lines are a run of consecutive lines of a tested sample of the same page,
//                  byte for byte: blank lines and trailing spaces included
//   fragment       Python that doesn't compile on its own, or JSON that doesn't parse
//   diagram        a Mermaid diagram (lang mermaid): a picture, not code
//   own-checks     shell commands that are only the repository's own checks and test suites
//                  (OWN_CHECKS), which scripts/lint.sh and CI run: a docs test is part of the suite
//   other-library  the code of a library a migration guide moves from (OTHER_LIBRARIES: Absurd,
//                  DBOS), shown beside its Ripresa version: it uses that library and never Ripresa

import { execFile, execFileSync } from 'node:child_process';
import { mkdtempSync, readdirSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, relative } from 'node:path';
import { promisify } from 'node:util';

import { REPO_ROOT } from '../../fixtures/db.ts';
import type { ManagedProcess, Processes } from '../../fixtures/index.ts';

export const SITE_DIR = join(REPO_ROOT, 'site');
export const PAGES_DIR = join(SITE_DIR, 'docs');
export const DOCS_TESTS_DIR = join(REPO_ROOT, 'e2e', 'tests', 'docs');

export interface Sample {
  /** The page's file, as the caller names it (DocPage: relative to the repository). */
  readonly page: string;
  /** The line of the opening fence, from 1. */
  readonly line: number;
  readonly info: string;
  /** True when the info string is in braces, the only form attributes render from. */
  readonly braced: boolean;
  readonly lang: string;
  readonly attrs: Readonly<Record<string, string>>;
  /** What precedes the fence on its line: a container's indentation and quote markers. */
  readonly prefix: string;
  /** The text as the site renders it: each line less only the container's prefix. */
  readonly code: string;
}

const ATTR = /\s*(?:\.([\w-]+)|#([\w-]+)|([\w-]+)=(?:"([^"]*)"|'([^']*)'|(\S+)))/y;

function parseInfo(info: string): { braced: boolean; lang: string; attrs: Record<string, string> } {
  const trimmed = info.trim();
  const form = /^(?:\.?([\w#.+-]+)[ \t]*)?\{(.*)\}$/.exec(trimmed);
  if (form === null) {
    return { braced: false, lang: trimmed.split(/\s+/)[0] ?? '', attrs: {} };
  }
  const body = form[2] as string;
  const attrs: Record<string, string> = {};
  let lang = form[1] ?? '';
  ATTR.lastIndex = 0;
  while (ATTR.lastIndex < body.length) {
    const at = ATTR.lastIndex;
    const m = ATTR.exec(body);
    if (m === null) {
      if (body.slice(at).trim() === '') break;
      throw new Error(`can't read the info string {${body}} at "${body.slice(at)}"`);
    }
    if (m[1] !== undefined && lang === '') lang = m[1];
    else if (m[3] !== undefined) attrs[m[3]] = m[4] ?? m[5] ?? m[6] ?? '';
  }
  return { braced: true, lang, attrs };
}

export interface Scan {
  readonly samples: Sample[];
  /** Fences the site shows as text, not code: an info string SuperFences rejects, a fence that never closes. */
  readonly problems: string[];
}

/** The samples of Markdown texts, in page order, found by the site's own Markdown (site/samples.py). */
export function scanPages(pages: readonly { page: string; markdown: string }[]): Scan[] {
  const out = execFileSync('uv', ['run', '--project', SITE_DIR, '--frozen', '--quiet', 'python', join(SITE_DIR, 'samples.py')], {
    input: JSON.stringify(pages),
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024,
    timeout: 240_000,
    stdio: ['pipe', 'pipe', 'inherit'],
  });
  const scans = JSON.parse(out) as { page: string; samples: { line: number; info: string; prefix: string; code: string }[]; problems: string[] }[];
  return scans.map((scan) => ({
    samples: scan.samples.map((s) => ({ page: scan.page, line: s.line, info: s.info, ...parseInfo(s.info), prefix: s.prefix, code: s.code })),
    problems: scan.problems,
  }));
}

/** The samples of a Markdown text, in page order. */
export function parseSamples(markdown: string, page: string): Sample[] {
  return (scanPages([{ page, markdown }])[0] as Scan).samples;
}

/** Repository path -> site path, for the files the site mounts (MOUNTS in site/hooks/repository.py). */
export function mountedFiles(): Map<string, string> {
  const hook = readFileSync(join(SITE_DIR, 'hooks', 'repository.py'), 'utf8');
  const block = /MOUNTS: dict\[str, str\] = \{([^}]*)\}/.exec(hook)?.[1] ?? '';
  return new Map([...block.matchAll(/"([^"]+)": "([^"]+)"/g)].map((m) => [m[1] as string, m[2] as string]));
}

/** A site page's file, relative to the repository: its own (site/docs/...), or the file it mounts. */
export function pageFile(path: string): string {
  for (const [repo, site] of mountedFiles()) if (site === path) return repo;
  return relative(REPO_ROOT, join(PAGES_DIR, path));
}

/** Every page of the site, relative to site/docs. */
export function sitePages(dir = PAGES_DIR): string[] {
  const out: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) out.push(...sitePages(path));
    else if (entry.name.endsWith('.md')) out.push(relative(PAGES_DIR, path));
  }
  return out.sort();
}

/** A page of the site (its path on the site, mounted or not) and its samples. */
export class DocPage {
  readonly path: string;
  /** The page's file, relative to the repository. */
  readonly file: string;
  readonly markdown: string;
  readonly samples: readonly Sample[];
  /** Fences the page shows as text, not code. */
  readonly problems: readonly string[];

  constructor(path: string, scan?: Scan) {
    this.path = path;
    this.file = pageFile(path);
    this.markdown = readFileSync(join(REPO_ROOT, this.file), 'utf8');
    const found = scan ?? (scanPages([{ page: this.file, markdown: this.markdown }])[0] as Scan);
    this.samples = found.samples;
    this.problems = found.problems;
  }

  /** Several pages, scanned in one run of the site's Markdown. */
  static all(paths: readonly string[]): DocPage[] {
    const files = paths.map((p) => pageFile(p));
    const scans = scanPages(files.map((f) => ({ page: f, markdown: readFileSync(join(REPO_ROOT, f), 'utf8') })));
    return paths.map((p, i) => new DocPage(p, scans[i]));
  }

  /** The tested sample with this id, as the page has it now. */
  sample(id: string): Sample {
    const found = this.samples.filter((s) => s.attrs['data-test'] === id);
    if (found.length !== 1) throw new Error(`${this.path}: ${found.length} samples with data-test="${id}"`);
    return found[0] as Sample;
  }
}

export function docPage(path: string): DocPage {
  return new DocPage(path);
}

// --- The rules every sample follows ----------------------------------------------------------------

export const REASONS = ['needs-docker', 'placeholder', 'excerpt', 'fragment', 'diagram', 'own-checks', 'other-library'] as const;

/**
 * The libraries the migration guides move from, each by what marks its code: its Python package
 * imported, its CLI run, or its SQL functions called. An "other-library" sample shows one of them
 * (a test can't run it without that library) and never names Ripresa (code that does is ours to run).
 */
export const OTHER_LIBRARIES: Readonly<Record<string, RegExp>> = {
  Absurd: /^\s*(?:from|import)\s+absurd_sdk\b|^\s*absurdctl\s|\babsurd\.[a-z_]+\s*\(/m,
  DBOS: /^\s*(?:from|import)\s+dbos\b|^\s*dbos\s+[a-z]/m,
};

/** The repository's own checks and suites: the only commands an "own-checks" sample may hold. */
export const OWN_CHECKS = ['uv sync', 'uv run mypy', 'uv run pyright', 'uv run ruff check', 'uv run ruff format --check', 'scripts/e2e.sh', 'scripts/lint.sh', 'scripts/build-docs.sh'] as const;

/** A character of a plain shell word: one the shell gives no meaning to. */
const PLAIN = /^[A-Za-z0-9_./:=,@%+-]$/;

/**
 * One line of a shell sample as its simple commands, each a list of words, or null when the line
 * holds any shell syntax but plain words, quotes, `&&`, `||`, `;` and a comment. Conservative: `&`
 * (a background command), `|`, `<`, `>`, backticks, `$`, parentheses, braces, globs, a backslash
 * and a quote left open (it would run on into the next line) all make it null, so nothing the shell
 * would run can hide in a word. A `#` starts a comment only where the shell's does: at the start of
 * a word, outside quotes.
 */
function simpleCommands(line: string): string[][] | null {
  const commands: string[][] = [[]];
  let word: string | null = null;
  const end = (): void => {
    if (word !== null) (commands[commands.length - 1] as string[]).push(word);
    word = null;
  };
  for (let i = 0; i < line.length; i += 1) {
    const c = line[i] as string;
    if (c === ' ' || c === '\t') {
      end();
    } else if (c === '#' && word === null) {
      break;
    } else if (c === "'" || c === '"') {
      const close = line.indexOf(c, i + 1);
      if (close < 0) return null;
      const quoted = line.slice(i + 1, close);
      // Double quotes still expand $, backticks, backslashes and (interactively) !.
      if (c === '"' && /[$`\\!]/.test(quoted)) return null;
      word = (word ?? '') + quoted;
      i = close;
    } else if (c === ';' || line.startsWith('&&', i) || line.startsWith('||', i)) {
      end();
      if ((commands[commands.length - 1] as string[]).length === 0) return null;
      commands.push([]);
      if (c !== ';') i += 1;
    } else if (PLAIN.test(c)) {
      word = (word ?? '') + c;
    } else {
      return null;
    }
  }
  end();
  return commands.filter((words) => words.length > 0);
}

/**
 * The commands of a shell sample that aren't the repository's own checks (comments and blank lines
 * aside): each simple command that isn't one of OWN_CHECKS's, word for word, with its arguments and
 * the suite's own settings (`RIPRESA_...=` before it); and each line whole that holds shell syntax
 * `simpleCommands` doesn't read.
 */
export function notOwnChecks(code: string): string[] {
  const out: string[] = [];
  for (const line of code.split('\n')) {
    const commands = simpleCommands(line);
    if (commands === null) {
      out.push(line.trim());
      continue;
    }
    for (const words of commands) {
      let at = 0;
      while (at < words.length && /^RIPRESA_[A-Z0-9_]*=/.test(words[at] as string)) at += 1;
      const command = words.slice(at);
      const own = OWN_CHECKS.some((check) => {
        const wanted = check.split(' ');
        return wanted.length <= command.length && wanted.every((w, i) => command[i] === w);
      });
      if (!own) out.push(words.join(' '));
    }
  }
  return out;
}

/** Is this one JSON document? */
export function jsonParses(code: string): boolean {
  try {
    JSON.parse(code);
    return true;
  } catch {
    return false;
  }
}

/** Does this Python compile on its own? */
export function pythonCompiles(code: string): boolean {
  try {
    execFileSync('python3', ['-c', 'import ast, sys; ast.parse(sys.stdin.read())'], { input: code, stdio: ['pipe', 'ignore', 'ignore'] });
    return true;
  } catch {
    return false;
  }
}

/**
 * Is `code` a run of consecutive lines of one of the samples, byte for byte? Both are as the site
 * renders them (less only their containers' prefixes): nothing trimmed, no blank line dropped and
 * none skipped, since any of these can change what Python means (inside a multiline string, say).
 */
function isExcerpt(code: string, of: readonly Sample[]): boolean {
  if (code.trim() === '') return false;
  const wanted = code.replace(/\n$/, '').split('\n');
  return of.some((s) => {
    const lines = s.code.replace(/\n$/, '').split('\n');
    for (let at = 0; at + wanted.length <= lines.length; at += 1) {
      if (wanted.every((line, i) => lines[at + i] === line)) return true;
    }
    return false;
  });
}

/**
 * What's wrong with a page's samples: each problem names the page and line. `claimed` holds the
 * ids of the page's tested samples that a test takes from the page.
 */
export function sampleProblems(samples: readonly Sample[], claimed: ReadonlySet<string>): string[] {
  const problems: string[] = [];
  const tested = samples.filter((s) => s.attrs['data-test'] !== undefined);
  const ids = new Set<string>();
  for (const s of samples) {
    const where = `${s.page}:${s.line}`;
    const test = s.attrs['data-test'];
    const illustrative = s.attrs['data-illustrative'];
    if (!s.braced) {
      problems.push(`${where}: a sample's info string is in braces, with data-test or data-illustrative (found "${s.info}")`);
      continue;
    }
    if ((test === undefined) === (illustrative === undefined)) {
      problems.push(`${where}: a sample is either tested (data-test) or illustrative (data-illustrative), and not both`);
      continue;
    }
    if (test !== undefined) {
      if (ids.has(test)) problems.push(`${where}: data-test="${test}" is used twice on the page`);
      ids.add(test);
      if (!claimed.has(test)) problems.push(`${where}: no test in e2e/tests/docs runs data-test="${test}"`);
      const of = s.attrs['data-output'];
      if (of !== undefined && !tested.some((t) => t.attrs['data-test'] === of)) {
        problems.push(`${where}: data-output="${of}" names no tested sample of the page`);
      }
      continue;
    }
    const [reason = '', ...why] = (illustrative as string).split(':');
    if (why.join(':').trim() === '') problems.push(`${where}: an illustrative sample says why after its reason ("${reason}: why")`);
    const python = s.lang === 'python' || s.lang === 'py';
    switch (reason.trim()) {
      case 'needs-docker':
        if (!/\b(docker|podman)\b/.test(s.code)) problems.push(`${where}: "needs-docker", but the sample uses neither Docker nor Podman: a test can run it`);
        break;
      case 'placeholder':
        if (!/<[^<>\s]+>/.test(s.code)) problems.push(`${where}: "placeholder", but the sample holds no <placeholder>: a test can run it`);
        break;
      case 'excerpt':
        if (!isExcerpt(s.code, tested)) problems.push(`${where}: "excerpt", but its lines aren't a run of a tested sample's lines of the page, byte for byte`);
        break;
      case 'fragment':
        if (s.lang === 'json') {
            if (jsonParses(s.code)) problems.push(`${where}: "fragment", but the JSON parses: a test can check it`);
        } else if (!python) problems.push(`${where}: "fragment" is for Python that doesn't compile or JSON that doesn't parse; this sample is ${s.lang || 'untyped'}`);
        else if (pythonCompiles(s.code)) problems.push(`${where}: "fragment", but the Python compiles: a test can run it, or mark it an excerpt`);
        break;
        case 'diagram':
        if (s.lang !== 'mermaid') problems.push(`${where}: "diagram" is for a Mermaid diagram; this sample is ${s.lang || 'untyped'}`);
        break;
        case 'own-checks': {
        const others = s.lang === 'sh' || s.lang === 'bash' || s.lang === 'shell' ? notOwnChecks(s.code) : [`a ${s.lang || 'untyped'} sample`];
        if (others.length > 0) problems.push(`${where}: "own-checks", but ${others.map((c) => `"${c}"`).join(', ')} isn't one of the repository's own checks (${OWN_CHECKS.join(', ')}): a test can run it`);
        break;
        }
      case 'other-library': {
        const library = Object.keys(OTHER_LIBRARIES).find((name) => (OTHER_LIBRARIES[name] as RegExp).test(s.code));
        if (library === undefined) problems.push(`${where}: "other-library", but the sample uses none of ${Object.keys(OTHER_LIBRARIES).join(', ')}: a test can run it`);
        else if (/ripresa/i.test(s.code)) problems.push(`${where}: "other-library", but the sample names Ripresa beside ${library}: a test can run Ripresa's code`);
        break;
      }
      default:
        problems.push(`${where}: unknown reason "${reason}" (one of ${REASONS.join(', ')})`);
    }
  }
  return problems;
}

/** Which samples of which page the docs tests take, read from their sources: docPage('p') and sample('id'). */
export function claimedSamples(dir = DOCS_TESTS_DIR): Map<string, Set<string>> {
  const claims = new Map<string, Set<string>>();
  for (const name of readdirSync(dir)) {
    if (!name.endsWith('.e2e.ts')) continue;
    const source = readFileSync(join(dir, name), 'utf8');
    const pages = [...source.matchAll(/docPage\('([^']+)'\)/g)].map((m) => m[1] as string);
    const ids = [...source.matchAll(/\.sample\('([^']+)'\)/g)].map((m) => m[1] as string);
    for (const page of pages) {
      const set = claims.get(page) ?? new Set<string>();
      for (const id of ids) set.add(id);
      claims.set(page, set);
    }
  }
  return claims;
}

// --- The site's build ---------------------------------------------------------------------------

export interface BuildResult {
  readonly code: number;
  readonly output: string;
}

/**
 * Installs site/'s locked packages (from uv's cache, or the index when it lacks one), as CI's docs
 * job does before it builds: the build that follows may then fetch nothing.
 */
export async function syncSite(): Promise<void> {
  await promisify(execFile)('uv', ['sync', '--frozen', '--quiet', '--project', SITE_DIR], { timeout: 240_000 });
}

/** Runs scripts/build-docs.sh into `out`, with uv offline and every proxy pointing nowhere. */
export async function buildSite(out: string, env: Readonly<Record<string, string>> = {}): Promise<BuildResult> {
  await syncSite();
  const nowhere = 'http://127.0.0.1:9';
  try {
    const { stdout, stderr } = await promisify(execFile)(join(REPO_ROOT, 'scripts', 'build-docs.sh'), [out], {
      env: { ...process.env, UV_OFFLINE: '1', HTTP_PROXY: nowhere, HTTPS_PROXY: nowhere, ALL_PROXY: nowhere, http_proxy: nowhere, https_proxy: nowhere, ...env },
      maxBuffer: 64 * 1024 * 1024,
      timeout: 240_000,
    });
    return { code: 0, output: stdout + stderr };
  } catch (error) {
    const e = error as { code?: number; stdout?: string; stderr?: string };
    return { code: typeof e.code === 'number' ? e.code : 1, output: (e.stdout ?? '') + (e.stderr ?? '') };
  }
}

// --- A terminal ---------------------------------------------------------------------------------

/** The text between two lines of a process's stdout, by seq. */
function stdoutBetween(proc: ManagedProcess, from: number, to: number): string {
  return proc.lines
    .filter((l) => l.stream === 'out' && l.seq >= from && l.seq < to)
    .map((l) => l.text)
    .join('\n');
}

/**
 * A shell the test types a page's commands into, like a reader's terminal: one bash process whose
 * directory and exported variables carry from one sample to the next. Each sample runs as the page
 * has it; the test substitutes only its own database URL (`withDatabaseUrl`).
 */
export class Terminal {
  readonly proc: ManagedProcess;
  readonly #state: string;
  #runs = 0;

  private constructor(proc: ManagedProcess, state: string) {
    this.proc = proc;
    this.#state = state;
  }

  static async open(procs: Processes, name: string, cwd: string, env: Readonly<Record<string, string | undefined>> = {}): Promise<Terminal> {
    const state = mkdtempSync(join(tmpdir(), 'ripresa-docs-terminal-'));
    const proc = await procs.spawn(name, ['bash', '--noprofile', '--norc'], { cwd, env, stdin: true });
    return new Terminal(proc, state);
  }

  /** Types `code` and waits for it to finish; fails unless every command of it succeeded. Returns its stdout. */
  async run(code: string, options: { timeoutMs?: number } = {}): Promise<string> {
    const { done, from } = this.#type(code);
    const line = await this.proc.waitForLine(new RegExp(`^${done} (\\d+)$`), { after: from, timeoutMs: options.timeoutMs ?? 120_000 });
    const status = Number(line.match[1]);
    const output = stdoutBetween(this.proc, from, line.seq);
    if (status !== 0) throw new Error(`${this.proc.name}: the sample exited with ${status}:\n${code}\n--- output\n${this.proc.tail(40)}`);
    return output;
  }

  /** Types `code` and returns at once: for a command that runs until it's stopped (a worker). */
  start(code: string): { from: number; done: Promise<number> } {
    const { done, from } = this.#type(code);
    const finished = this.proc.waitForLine(new RegExp(`^${done} (\\d+)$`), { after: from, timeoutMs: 290_000 }).then((l) => Number(l.match[1]));
    finished.catch(() => {});
    return { from, done: finished };
  }

  /** The stdout printed since `from`. */
  outputSince(from: number): string {
    return stdoutBetween(this.proc, from, Number.MAX_SAFE_INTEGER);
  }

  #type(code: string): { done: string; from: number } {
    this.#runs += 1;
    const done = `__sample_${this.#runs}_done__`;
    const from = this.proc.cursor;
    // The sample runs in a subshell with `set -e`, so the first command that fails ends it with its
    // status, and its stdin is /dev/null, so nothing in it reads the commands typed after it. Once
    // it succeeds, its directory and exported variables carry over to this shell, as `cd` and
    // `export` typed into a terminal do.
    const state = this.#state;
    const script =
      `(\nset -e\n${code}\npwd > '${state}/cwd'; export -p > '${state}/env'\n) < /dev/null; __status=$?\n` +
      `if [ "$__status" = 0 ]; then cd "$(cat '${state}/cwd')"; . '${state}/env' 2>/dev/null; fi\n` +
      `echo "${done} $__status"\n`;
    this.proc.write(script);
    return { done, from };
  }
}

/** A shell sample with the test's database URL in place of the page's. */
export function withDatabaseUrl(code: string, url: string): string {
  return code.replace(/postgres(?:ql)?:\/\/[^\s'"]+/g, url);
}
