// What the documentation tests share: the site's pages and their samples, the rules every sample
// follows, the site's build, and a terminal that runs a page's shell samples the way a reader does.
//
// A sample is a fenced code block on a page of the site (site/docs). Its info string is in braces,
// the form the site's Markdown (pymdownx.superfences) renders attributes from, and carries exactly
// one of these (site/README.md has the details):
//
//   ```{.python title="workflow.py" data-test="workflow"}   tested: a test in this directory takes
//                                                           it from the page by its id and runs it
//   ```{.text data-test="effects-output" data-output="effects"}
//                                                           tested: what sample "effects" printed
//   ```{.sh data-illustrative="needs-docker: ..."}          not run, for the reason given
//
// Reasons for an illustrative sample, each checked, so runnable code can't hide behind one:
//   needs-docker   the commands use Docker or Podman, which a test doesn't (it has its own server)
//   placeholder    the code holds a <placeholder> the reader replaces
//   excerpt        every line of it appears, in order, in a tested sample of the same page
//   fragment       Python that doesn't compile on its own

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
  /** The page, relative to site/docs. */
  readonly page: string;
  /** The line of the opening fence, from 1. */
  readonly line: number;
  readonly info: string;
  /** True when the info string is in braces, the only form attributes render from. */
  readonly braced: boolean;
  readonly lang: string;
  readonly attrs: Readonly<Record<string, string>>;
  readonly code: string;
}

const FENCE = /^( *)(`{3,}|~{3,})(.*)$/;
const ATTR = /\s*(?:\.([\w-]+)|#([\w-]+)|([\w-]+)=(?:"([^"]*)"|'([^']*)'|(\S+)))/y;

function parseInfo(info: string): { braced: boolean; lang: string; attrs: Record<string, string> } {
  const trimmed = info.trim();
  if (!(trimmed.startsWith('{') && trimmed.endsWith('}'))) {
    return { braced: false, lang: trimmed.split(/\s+/)[0] ?? '', attrs: {} };
  }
  const body = trimmed.slice(1, -1);
  const attrs: Record<string, string> = {};
  let lang = '';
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

/** The samples of a Markdown text, in page order. */
export function parseSamples(markdown: string, page: string): Sample[] {
  const lines = markdown.split('\n');
  const samples: Sample[] = [];
  for (let i = 0; i < lines.length; i += 1) {
    const open = FENCE.exec(lines[i] as string);
    if (open === null) continue;
    const [, indent = '', fence = '', info = ''] = open;
    const body: string[] = [];
    let j = i + 1;
    for (; j < lines.length; j += 1) {
      const close = FENCE.exec(lines[j] as string);
      if (close !== null && close[2]?.[0] === fence[0] && (close[2]?.length ?? 0) >= fence.length && close[3]?.trim() === '') break;
      const text = lines[j] as string;
      body.push(text.startsWith(indent) ? text.slice(indent.length) : text.trimStart());
    }
    samples.push({ page, line: i + 1, info: info.trim(), ...parseInfo(info), code: body.join('\n') + (body.length > 0 ? '\n' : '') });
    i = j;
  }
  return samples;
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

/** A page of the site and its samples. */
export class DocPage {
  readonly path: string;
  readonly markdown: string;
  readonly samples: readonly Sample[];

  constructor(path: string) {
    this.path = path;
    this.markdown = readFileSync(join(PAGES_DIR, path), 'utf8');
    this.samples = parseSamples(this.markdown, path);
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

export const REASONS = ['needs-docker', 'placeholder', 'excerpt', 'fragment'] as const;

/** Does this Python compile on its own? */
export function pythonCompiles(code: string): boolean {
  try {
    execFileSync('python3', ['-c', 'import ast, sys; ast.parse(sys.stdin.read())'], { input: code, stdio: ['pipe', 'ignore', 'ignore'] });
    return true;
  } catch {
    return false;
  }
}

function isExcerpt(code: string, of: readonly Sample[]): boolean {
  const wanted = code.split('\n').map((l) => l.trimEnd()).filter((l) => l.trim() !== '');
  return of.some((s) => {
    const lines = s.code.split('\n').map((l) => l.trimEnd());
    let at = 0;
    for (const line of wanted) {
      while (at < lines.length && lines[at] !== line) at += 1;
      if (at === lines.length) return false;
      at += 1;
    }
    return wanted.length > 0;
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
        if (!isExcerpt(s.code, tested)) problems.push(`${where}: "excerpt", but its lines aren't all in a tested sample of the page`);
        break;
      case 'fragment':
        if (!python) problems.push(`${where}: "fragment" is for Python that doesn't compile; this sample is ${s.lang || 'untyped'}`);
        else if (pythonCompiles(s.code)) problems.push(`${where}: "fragment", but the Python compiles: a test can run it, or mark it an excerpt`);
        break;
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
