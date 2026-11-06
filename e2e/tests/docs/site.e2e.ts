// The documentation site (E21): MkDocs with the Material theme, built offline and strictly by
// scripts/build-docs.sh. The files other epics own are shown from where they live, never copied, and
// the Python API reference is generated from the SDK's docstrings.

import { execFile } from 'node:child_process';
import { cpSync, existsSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { promisify } from 'node:util';

import { REPO_ROOT } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { buildSite, PAGES_DIR, SITE_DIR, syncSite } from './support.ts';

/** The hook's mounts: repository path -> site path. */
function mounts(): [string, string][] {
  const hook = readFileSync(join(SITE_DIR, 'hooks', 'repository.py'), 'utf8');
  const block = /MOUNTS: dict\[str, str\] = \{([^}]*)\}/.exec(hook)?.[1] ?? '';
  return [...block.matchAll(/"([^"]+)": "([^"]+)"/g)].map((m) => [m[1] as string, m[2] as string]);
}

/** The nav's pages, from mkdocs.yml. */
function navPages(): string[] {
  const config = readFileSync(join(SITE_DIR, 'mkdocs.yml'), 'utf8');
  const nav = config.slice(config.indexOf('\nnav:'));
  return [...nav.matchAll(/:\s+([\w/.-]+\.md)\s*$/gm)].map((m) => m[1] as string);
}

function htmlFor(out: string, page: string): string {
  const path = page === 'index.md' ? 'index.html' : join(page.replace(/\.md$/, ''), 'index.html');
  return readFileSync(join(out, path), 'utf8');
}

function files(dir: string): string[] {
  return readdirSync(dir, { recursive: true, encoding: 'utf8' }).map((f) => join(dir, f));
}

/** Markdown headings as text, without the Markdown. */
function headings(markdown: string): string[] {
  const out: string[] = [];
  let fenced = false;
  for (const line of markdown.split('\n')) {
    if (/^ *(```|~~~)/.test(line)) fenced = !fenced;
    const m = /^#{1,3} (.+)$/.exec(line);
    if (!fenced && m) out.push((m[1] as string).replace(/`|\*\*/g, '').replace(/\[([^\]]*)\]\([^)]*\)/g, '$1').trim());
  }
  return out;
}

function decode(html: string): string {
  return html
    .replace(/<[^>]+>/g, '')
    .replace(/&amp;/g, '&')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'")
    .replace(/&para;/g, '');
}

test.describe('docs: the site', () => {
  test('builds offline and strictly, with every nav page, and fetches nothing when read', { timeout: 280_000 }, async () => {
    const out = mkdtempSync(join(tmpdir(), 'ripresa-site-'));
    try {
      const build = await buildSite(out);
      expect(build.output, build.output).not.toMatch(/WARNING|ERROR/);
      expect(build.code, build.output).toBe(0);

      const pages = navPages();
      expect(pages).toEqual(expect.arrayContaining(['index.md', 'reference/python.md', 'reference/cli.md', 'reference/spec/sql-protocol.md', 'versioning.md']));
      for (const page of pages) expect(existsSync(join(out, page === 'index.md' ? 'index.html' : join(page.replace(/\.md$/, ''), 'index.html'))), page).toBe(true);

      // No web fonts, no analytics, no remote scripts, styles or images: a reader's browser fetches
      // only the site's own files.
      const remote: string[] = [];
      for (const file of files(out)) {
        if (!/\.(html|css|js)$/.test(file) || file.includes('/source/')) continue;
        const text = readFileSync(file, 'utf8');
        if (file.endsWith('.html')) {
          for (const m of text.matchAll(/<(?:link|script|img|iframe)\b[^>]*\b(?:href|src)="((?:https?:)?\/\/[^"]+)"/g)) remote.push(`${file}: ${m[1]}`);
        }
        if (file.endsWith('.css')) for (const m of text.matchAll(/@import\s+url\(["']?(https?:[^)"']+)/g)) remote.push(`${file}: ${m[1]}`);
        if (/googletagmanager|google-analytics|fonts\.googleapis/.test(text)) remote.push(`${file}: an analytics or font service`);
      }
      expect(remote).toEqual([]);

      // The Python API reference comes from the SDK's docstrings.
      const api = decode(htmlFor(out, 'reference/python.md'));
      const appDoc = /class App\b[^\n]*\n\s*"""([\s\S]*?)"""/.exec(readFileSync(join(REPO_ROOT, 'sdk', 'python', 'src', 'ripresa', '_app.py'), 'utf8'))?.[1] ?? '';
      const firstSentence = (appDoc.trim().split(/\n\s*\n/)[0] ?? '').replace(/``/g, '').replace(/\s+/g, ' ').trim();
      expect(firstSentence.length).toBeGreaterThan(10);
      expect(api.replace(/\s+/g, ' ')).toContain(firstSentence);
      for (const name of ['ripresa.App', 'ripresa.Context', 'ripresa.SyncContext', 'ripresa.NonRetryable']) {
        expect(htmlFor(out, 'reference/python.md')).toContain(`id="${name}"`);
      }
    } finally {
      rmSync(out, { recursive: true, force: true });
    }
  });

  test("shows the files other epics own from where they live, never from a copy", { timeout: 280_000 }, async () => {
    const mounted = mounts();
    expect(mounted.map(([repo]) => repo)).toEqual(
      expect.arrayContaining(['docs/cli.md', 'docs/versioning.md', 'docs/design/core-contract.md', 'docs/spec/failure-model.md', 'docs/spec/traceability.md', 'docs/spec/sql-protocol.md', 'docs/spec/state-machine.md', 'sdk/python/README.md']),
    );
    const out = mkdtempSync(join(tmpdir(), 'ripresa-site-'));
    try {
      const build = await buildSite(out);
      expect(build.code, build.output).toBe(0);
      for (const [repo, site] of mounted) {
        // No copy in site/docs: the page is the repository's file, read at every build.
        expect(existsSync(join(PAGES_DIR, site)), `site/docs/${site} would be a copy of ${repo}`).toBe(false);
        const text = decode(htmlFor(out, site)).replace(/\s+/g, ' ');
        for (const heading of headings(readFileSync(join(REPO_ROOT, repo), 'utf8'))) {
          expect(text, `${site} shows ${repo}'s heading "${heading}"`).toContain(heading.replace(/\s+/g, ' '));
        }
      }
      // A link from a mounted file to a test or a model opens that file on the site.
      expect(existsSync(join(out, 'source', 'specs', 'LeaseFencing.tla'))).toBe(true);
      expect(readFileSync(join(out, 'source', 'specs', 'LeaseFencing.tla'), 'utf8')).toBe(readFileSync(join(REPO_ROOT, 'specs', 'LeaseFencing.tla'), 'utf8'));
    } finally {
      rmSync(out, { recursive: true, force: true });
    }
  });

  test('a warning fails the build: a broken link, and a copy of a mounted file', { timeout: 280_000 }, async () => {
    const copy = mkdtempSync(join(tmpdir(), 'ripresa-site-copy-'));
    const run = async (): Promise<{ code: number; output: string }> => {
      try {
        const { stdout, stderr } = await promisify(execFile)(
          'uv',
          ['run', '--project', SITE_DIR, '--frozen', '--offline', '--no-sync', 'mkdocs', 'build', '--strict', '-f', join(copy, 'mkdocs.yml'), '--site-dir', join(copy, 'build')],
          { env: { ...process.env, RIPRESA_REPO: REPO_ROOT, NO_MKDOCS_2_WARNING: '1', UV_OFFLINE: '1' }, maxBuffer: 64 * 1024 * 1024, timeout: 240_000 },
        );
        return { code: 0, output: stdout + stderr };
      } catch (error) {
        const e = error as { code?: number; stdout?: string; stderr?: string };
        return { code: typeof e.code === 'number' ? e.code : 1, output: (e.stdout ?? '') + (e.stderr ?? '') };
      }
    };
    try {
      await syncSite();
      for (const part of ['mkdocs.yml', 'hooks', 'docs']) cpSync(join(SITE_DIR, part), join(copy, part), { recursive: true });
      const config = readFileSync(join(copy, 'mkdocs.yml'), 'utf8').replace('paths: [../sdk/python/src]', `paths: [${JSON.stringify(join(REPO_ROOT, 'sdk', 'python', 'src'))}]`);
      writeFileSync(join(copy, 'mkdocs.yml'), config);
      expect((await run()).code, 'the unchanged copy builds').toBe(0);

      writeFileSync(join(copy, 'docs', 'index.md'), readFileSync(join(copy, 'docs', 'index.md'), 'utf8') + '\nSee [the missing page](no-such-page.md).\n');
      const broken = await run();
      expect(broken.code).not.toBe(0);
      expect(broken.output).toContain('no-such-page.md');

      cpSync(join(SITE_DIR, 'docs', 'index.md'), join(copy, 'docs', 'index.md'));
      cpSync(join(REPO_ROOT, 'docs', 'versioning.md'), join(copy, 'docs', 'versioning.md'));
      const copied = await run();
      expect(copied.code).not.toBe(0);
      expect(copied.output).toContain('mounted files have no copy');
    } finally {
      rmSync(copy, { recursive: true, force: true });
    }
  });
});
