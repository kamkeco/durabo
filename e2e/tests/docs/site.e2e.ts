// The documentation site (E21): MkDocs with the Material theme, built offline and strictly by
// scripts/build-docs.sh. The files other epics own are shown from where they live, never copied, and
// the Python API reference is generated from the SDK's docstrings.

import { execFile } from 'node:child_process';
import { cpSync, existsSync, linkSync, lstatSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, symlinkSync, writeFileSync } from 'node:fs';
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

/** A copy of the site's configuration, hooks and pages in a scratch directory, built against this repository. */
function siteCopy(): { dir: string; build: (strict?: boolean) => Promise<{ code: number; output: string }> } {
  const dir = mkdtempSync(join(tmpdir(), 'ripresa-site-copy-'));
  for (const part of ['mkdocs.yml', 'hooks', 'docs']) cpSync(join(SITE_DIR, part), join(dir, part), { recursive: true });
  const config = readFileSync(join(dir, 'mkdocs.yml'), 'utf8').replace('paths: [../sdk/python/src]', `paths: [${JSON.stringify(join(REPO_ROOT, 'sdk', 'python', 'src'))}]`);
  writeFileSync(join(dir, 'mkdocs.yml'), config);
  writeFileSync(join(dir, 'mkdocs-lax.yml'), config.replace(/^strict: true$/m, 'strict: false'));
  const build = async (strict = true): Promise<{ code: number; output: string }> => {
    try {
      const { stdout, stderr } = await promisify(execFile)(
        'uv',
        ['run', '--project', SITE_DIR, '--frozen', '--offline', '--no-sync', 'mkdocs', 'build', ...(strict ? ['--strict'] : []), '-f', join(dir, strict ? 'mkdocs.yml' : 'mkdocs-lax.yml'), '--site-dir', join(dir, 'build')],
        { env: { ...process.env, RIPRESA_REPO: REPO_ROOT, NO_MKDOCS_2_WARNING: '1', UV_OFFLINE: '1' }, maxBuffer: 64 * 1024 * 1024, timeout: 240_000 },
      );
      return { code: 0, output: stdout + stderr };
    } catch (error) {
      const e = error as { code?: number; stdout?: string; stderr?: string };
      return { code: typeof e.code === 'number' ? e.code : 1, output: (e.stdout ?? '') + (e.stderr ?? '') };
    }
  };
  return { dir, build };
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
    await syncSite();
    const { dir: copy, build: run } = siteCopy();
    try {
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

  // Review B1: a link was enough to publish any file under source/, symlinks followed.
  test('a link publishes only public files: private trees, research, symlinks and the outside world fail the build', { timeout: 280_000 }, async () => {
    await syncSite();
    const id = `ripresa-docs-canary-${process.pid}-${Date.now()}`;
    const outside = mkdtempSync(join(tmpdir(), 'ripresa-outside-'));
    writeFileSync(join(outside, 'secret.txt'), `CANARY outside ${id}\n`);
    const made: string[] = [];
    const dirsMade: string[] = [];
    const canary = (path: string): string => {
      const parent = join(REPO_ROOT, path, '..');
      if (!existsSync(parent)) {
        mkdirSync(parent, { recursive: true });
        dirsMade.push(parent);
      }
      writeFileSync(join(REPO_ROOT, path), `CANARY ${path}\n`);
      made.push(join(REPO_ROOT, path));
      return path;
    };
    const link = (path: string, to: string): string => {
      symlinkSync(to, join(REPO_ROOT, path));
      made.push(join(REPO_ROOT, path));
      return path;
    };
    const { dir: copy, build: run } = siteCopy();
    try {
      const refused = [
        canary(`.empryo/${id}.txt`),
        canary(`research/${id}.txt`),
        canary(`.worktrees/${id}.txt`),
        link(`${id}-escape.txt`, join(outside, 'secret.txt')),
        // A symlink inside a public tree, to a private file.
        link(`e2e/tests/docs/${id}-link.txt`, join(REPO_ROOT, `.empryo/${id}.txt`)),
        // git's own files, and a path that climbs out of the repository.
        '.git/HEAD',
        `../${id}-nowhere.txt`,
      ];

      const index = join(copy, 'docs', 'index.md');
      writeFileSync(index, readFileSync(index, 'utf8') + '\n' + refused.map((p, i) => `[canary ${i}](../../${p})`).join('\n') + '\n');
      const leaked = (): string[] =>
        existsSync(join(copy, 'build')) ? files(join(copy, 'build')).filter((f) => !statSync(f).isDirectory() && readFileSync(f, 'utf8').includes('CANARY')) : [];
      // Even a build that isn't strict publishes nothing of any canary.
      const lax = await run(false);
      expect(lax.code, lax.output).toBe(0);
      expect(leaked()).toEqual([]);
      // The strict build fails, and names each link.
      rmSync(join(copy, 'build'), { recursive: true, force: true });
      const result = await run();
      expect(result.code, result.output).not.toBe(0);
      expect(leaked()).toEqual([]);
      for (const p of refused.filter((r) => !r.startsWith('../'))) {
        expect(result.output, `the build names the link to ${p}`).toContain(`links to '../../${p}', which the site doesn't publish`);
      }
      expect(result.output).toContain(`links to '../../../${id}-nowhere.txt', which the site doesn't publish: it leads outside the repository`);
    } finally {
      for (const path of made) rmSync(path, { force: true });
      for (const path of dirsMade.reverse()) rmSync(path, { recursive: true, force: true });
      rmSync(outside, { recursive: true, force: true });
      rmSync(copy, { recursive: true, force: true });
    }
  });

  // Review B1, second round: macOS's filesystem ignores case, so `NoDe_MoDuLeS` opened
  // node_modules past a case-sensitive check, and a hard link gave a private file a public name.
  test('no alias publishes a private file: a private name in another case, a hard link', { timeout: 280_000 }, async () => {
    await syncSite();
    const id = `ripresa-docs-alias-${process.pid}-${Date.now()}`;
    const docsTests = join(REPO_ROOT, 'e2e', 'tests', 'docs');
    const made: string[] = [];
    const write = (path: string): void => {
      mkdirSync(join(REPO_ROOT, path, '..'), { recursive: true });
      writeFileSync(join(REPO_ROOT, path), `CANARY ${path}\n`);
    };
    const { dir: copy, build: run } = siteCopy();
    try {
      for (const dir of ['node_modules', '__pycache__']) {
        expect(existsSync(join(docsTests, dir)), `e2e/tests/docs/${dir} is the test's own`).toBe(false);
        made.push(join(docsTests, dir));
        write(`e2e/tests/docs/${dir}/${id}.txt`);
      }
      made.push(existsSync(join(REPO_ROOT, '.empryo')) ? join(REPO_ROOT, '.empryo', `${id}.txt`) : join(REPO_ROOT, '.empryo'));
      write(`.empryo/${id}.txt`);
      made.push(join(docsTests, `${id}-hard.txt`));
      linkSync(join(REPO_ROOT, '.empryo', `${id}.txt`), join(docsTests, `${id}-hard.txt`));
      // On a filesystem that ignores case these open the files above; on one that doesn't, they don't exist.
      const refused = [`e2e/tests/docs/NoDe_MoDuLeS/${id}.txt`, `e2e/tests/docs/__PyCache__/${id}.txt`, `e2e/tests/docs/${id}-hard.txt`];

      const index = join(copy, 'docs', 'index.md');
      writeFileSync(index, readFileSync(index, 'utf8') + '\n' + refused.map((p, i) => `[alias ${i}](../../${p})`).join('\n') + '\n');
      const leaked = (): string[] =>
        existsSync(join(copy, 'build')) ? files(join(copy, 'build')).filter((f) => !statSync(f).isDirectory() && readFileSync(f).includes('CANARY')) : [];
      // Even a build that isn't strict publishes no byte of either canary.
      const lax = await run(false);
      expect(lax.code, lax.output).toBe(0);
      expect(leaked(), lax.output).toEqual([]);
      // The strict build fails, and names each link.
      rmSync(join(copy, 'build'), { recursive: true, force: true });
      const strict = await run();
      expect(strict.code, strict.output).not.toBe(0);
      expect(leaked(), strict.output).toEqual([]);
      for (const p of refused) expect(strict.output, `the build names the link to ${p}`).toContain(`links to '../../${p}', which the site doesn't publish`);
      expect(strict.output).toContain(`e2e/tests/docs/${id}-hard.txt has 2 hard links`);
    } finally {
      for (const path of made) rmSync(path, { recursive: true, force: true });
      rmSync(copy, { recursive: true, force: true });
    }
  });

  // Review B1, third round: the hook checked a path and MkDocs opened it again to copy it, so a
  // checked public file replaced by a symlink into .empryo/ in between was published. A test-only
  // hook makes that replacement after every page's links are checked and before MkDocs copies.
  test('the site publishes the bytes it checked: a file swapped for a symlink to a private one after the check', { timeout: 280_000 }, async () => {
    await syncSite();
    const id = `ripresa-docs-race-${process.pid}-${Date.now()}`;
    const publicFile = join(REPO_ROOT, 'e2e', 'tests', 'docs', `${id}.txt`);
    const privateFile = join(REPO_ROOT, '.empryo', `${id}.txt`);
    const made = [publicFile, existsSync(join(REPO_ROOT, '.empryo')) ? privateFile : join(REPO_ROOT, '.empryo')];
    const safe = `SAFE ${id}\n`;
    const { dir: copy, build: run } = siteCopy();
    try {
      mkdirSync(join(REPO_ROOT, '.empryo'), { recursive: true });
      writeFileSync(privateFile, `CANARY ${id}\n`);
      // on_env runs once every page's Markdown (and so every link) has been through the hook, and
      // before MkDocs copies the files it was handed.
      writeFileSync(
        join(copy, 'hooks', 'swap.py'),
        ['import os', '', '', 'def on_env(env, **kwargs):', `    os.unlink(${JSON.stringify(publicFile)})`, `    os.symlink(${JSON.stringify(privateFile)}, ${JSON.stringify(publicFile)})`, '    return env', ''].join('\n'),
      );
      for (const config of ['mkdocs.yml', 'mkdocs-lax.yml']) {
        const text = readFileSync(join(copy, config), 'utf8');
        expect(text).toContain('\n  - hooks/repository.py\n');
        writeFileSync(join(copy, config), text.replace('\n  - hooks/repository.py\n', '\n  - hooks/repository.py\n  - hooks/swap.py\n'));
      }
      const index = join(copy, 'docs', 'index.md');
      writeFileSync(index, readFileSync(index, 'utf8') + `\n[the race](../../e2e/tests/docs/${id}.txt)\n`);
      const published = join(copy, 'build', 'source', 'e2e', 'tests', 'docs', `${id}.txt`);
      for (const strict of [false, true]) {
        rmSync(publicFile, { force: true });
        writeFileSync(publicFile, safe);
        rmSync(join(copy, 'build'), { recursive: true, force: true });
        const result = await run(strict);
        expect(lstatSync(publicFile).isSymbolicLink(), `the swap hook ran (${strict ? 'strict' : 'lax'})`).toBe(true);
        expect(result.code, result.output).toBe(0);
        // What's published is the file as it was checked, byte for byte, and no byte of the private one.
        expect(readFileSync(published, 'utf8'), result.output).toBe(safe);
        const leaked = files(join(copy, 'build')).filter((f) => !statSync(f).isDirectory() && readFileSync(f).includes('CANARY'));
        expect(leaked, result.output).toEqual([]);
      }
    } finally {
      for (const path of made) rmSync(path, { recursive: true, force: true });
      rmSync(copy, { recursive: true, force: true });
    }
  });

  // Review S1 (slice 4), Astra's snapshot probe: a writer overwriting a public file in place after
  // the hook read its first MiB made _snapshot return one MiB of the old version and the rest of the
  // new. The probe drives the hook itself (RIPRESA_REPO is a scratch repository), wrapping os.read to
  // rewrite the whole file, same size, after the first chunk of a read: once, or at every read.
  test('a file rewritten in place while the hook reads it is read again or refused, never mixed; one above 16 MiB is refused', { timeout: 280_000 }, async () => {
    await syncSite();
    const root = mkdtempSync(join(tmpdir(), 'ripresa-docs-snapshot-'));
    const probe = join(root, 'probe.py');
    writeFileSync(
      probe,
      [
        'import importlib.util, json, os, sys, time',
        "spec = importlib.util.spec_from_file_location('repository_hook', sys.argv[1])",
        'hook = importlib.util.module_from_spec(spec)',
        'spec.loader.exec_module(hook)',
        "os.makedirs(os.path.join(os.environ['RIPRESA_REPO'], 'sdk'))",
        "path = os.path.join(os.environ['RIPRESA_REPO'], 'sdk', 'sample.txt')",
        'MIB = 1 << 20',
        'real_read = os.read',
        'def case(size, rewrites):',
        "    with open(path, 'wb') as f: f.write(b'A' * size)",
        '    time.sleep(0.05)  # past the filesystem timestamp granularity',
        "    state = {'left': rewrites, 'letter': ord('A')}",
        '    def rewriting_read(fd, n):',
        '        out = real_read(fd, n)',
        "        if out and state['left'] > 0 and os.lseek(fd, 0, os.SEEK_CUR) == len(out):",
        "            state['left'] -= 1",
        "            state['letter'] += 1",
        '            time.sleep(0.05)',
        "            with open(path, 'r+b') as f: f.write(bytes([state['letter']]) * size)",
        '        return out',
        '    os.read = rewriting_read',
        '    try:',
        "        got = hook._snapshot('sdk/sample.txt')",
        '    finally:',
        '        os.read = real_read',
        "    return {'refused': got} if isinstance(got, str) else {'bytes': len(got), 'letters': sorted({chr(b) for b in set(got)})}",
        "print(json.dumps({'steady': case(4 * MIB, 0), 'once': case(4 * MIB, 1), 'always': case(4 * MIB, 100),",
        "                  'at_limit': case(16 * MIB, 0), 'above': case(16 * MIB + 1, 0)}))",
        '',
      ].join('\n'),
    );
    const repo = join(root, 'repo');
    mkdirSync(repo);
    try {
      const { stdout } = await promisify(execFile)(
        'uv',
        ['run', '--project', SITE_DIR, '--frozen', '--offline', '--no-sync', 'python', probe, join(SITE_DIR, 'hooks', 'repository.py')],
        { env: { ...process.env, RIPRESA_REPO: repo, UV_OFFLINE: '1' }, maxBuffer: 16 * 1024 * 1024, timeout: 240_000 },
      );
      const r = JSON.parse(stdout.trim().split('\n').at(-1) ?? '{}') as Record<string, { bytes?: number; letters?: string[]; refused?: string }>;
      expect(r.steady).toEqual({ bytes: 4 << 20, letters: ['A'] });
      // Rewritten once: the read that saw the change is done again, and returns the new version whole.
      expect(r.once).toEqual({ bytes: 4 << 20, letters: ['B'] });
      // Rewritten at every read: refused, named, after the bounded retries.
      expect(r.always?.refused).toBe('sdk/sample.txt changed while it was read, 3 times (its size, mtime or ctime); publish it once nothing writes it');
      expect(r.at_limit).toEqual({ bytes: 16 << 20, letters: ['A'] });
      expect(r.above?.refused).toBe(`sdk/sample.txt is ${(16 << 20) + 1} bytes, more than the site publishes (16777216 bytes, 16 MiB)`);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  test('a strict build fails on a link to a file above 16 MiB, naming the file and the limit', { timeout: 280_000 }, async () => {
    await syncSite();
    const id = `ripresa-docs-large-${process.pid}-${Date.now()}`;
    const large = join(REPO_ROOT, 'e2e', 'tests', 'docs', `${id}.txt`);
    const { dir: copy, build: run } = siteCopy();
    try {
      writeFileSync(large, Buffer.alloc((16 << 20) + 1, 0x41));
      const index = join(copy, 'docs', 'index.md');
      writeFileSync(index, readFileSync(index, 'utf8') + `\n[the large file](../../e2e/tests/docs/${id}.txt)\n`);
      const strict = await run();
      expect(strict.code, strict.output).not.toBe(0);
      expect(strict.output).toContain(`links to '../../e2e/tests/docs/${id}.txt', which the site doesn't publish: e2e/tests/docs/${id}.txt is ${(16 << 20) + 1} bytes, more than the site publishes (16777216 bytes, 16 MiB)`);
    } finally {
      rmSync(large, { force: true });
      rmSync(copy, { recursive: true, force: true });
    }
  });
});
