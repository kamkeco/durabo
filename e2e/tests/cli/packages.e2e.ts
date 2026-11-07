// The CLI's packages (CLI slice 7), installed the way a user installs them and run away from the
// repository by cli/packaging/smoke.sh: the npm package from its packed tarball. Nothing here
// publishes anything; the release dry run builds the same packages twice and compares them.

import { execFile } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, dirname, join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { CLI_DIR, cliBundle } from './helpers.ts';

const SMOKE = join(CLI_DIR, 'packaging', 'smoke.sh');

interface Ran {
  code: number;
  stdout: string;
  stderr: string;
}

/** Runs a program to its end, with this Node first on PATH (the npm package's `node`). */
function run(file: string, args: readonly string[], options: { cwd?: string; env?: Record<string, string | undefined> } = {}): Promise<Ran> {
  const env: Record<string, string | undefined> = { ...process.env, PATH: `${dirname(process.execPath)}${delimiter}${process.env.PATH ?? ''}`, RIPRESA_URL: undefined, ...options.env };
  return new Promise((resolve) => {
    execFile(file, [...args], { cwd: options.cwd, env, timeout: 300_000, maxBuffer: 16 << 20 }, (error, stdout, stderr) => {
      const code = error === null ? 0 : typeof error.code === 'number' ? error.code : -1;
      resolve({ code, stdout, stderr });
    });
  });
}

async function withTemp<T>(fn: (dir: string) => Promise<T>): Promise<T> {
  const dir = mkdtempSync(join(tmpdir(), 'ripresa-packages-'));
  try {
    return await fn(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

const sha256 = (path: string): string => createHash('sha256').update(readFileSync(path)).digest('hex');

test('CLI slice 7, item 1: the npm package packs the bundle as its bin with the licence, twice identically, and installed from the tarball it runs version and doctor', { timeout: 300_000 }, async ({ db }) => {
  await cliBundle();
  await withTemp(async (dir) => {
    const packs: string[] = [];
    for (const name of ['one', 'two']) {
      const dest = join(dir, name);
      mkdirSync(dest);
      const packed = await run('npm', ['pack', '--silent', '--json', '--pack-destination', dest], { cwd: CLI_DIR, env: { npm_config_dry_run: undefined } });
      expect(packed.code, packed.stderr).toBe(0);
      const [info] = JSON.parse(packed.stdout) as { filename: string; files: { path: string; mode: number }[] }[];
      expect(info?.files.map((f) => f.path).sort()).toEqual(['LICENSE', 'NOTICE', 'README.md', 'dist/ripresa.cjs', 'package.json']);
      expect(info?.files.find((f) => f.path === 'dist/ripresa.cjs')?.mode).toBe(0o755);
      expect(readdirSync(dest)).toEqual([info?.filename]);
      packs.push(join(dest, info?.filename ?? ''));
    }
    expect(sha256(packs[1] ?? '')).toBe(sha256(packs[0] ?? ''));
    const manifest = JSON.parse(readFileSync(join(CLI_DIR, 'package.json'), 'utf8')) as { bin: Record<string, string>; private?: boolean; dependencies?: object };
    expect(manifest.bin).toEqual({ ripresa: 'dist/ripresa.cjs' });
    // The bundle carries everything it runs: nothing for npm to fetch, and no publishing by accident.
    expect(manifest.dependencies).toBeUndefined();
    expect(manifest.private).toBe(true);

    const smoke = await run(SMOKE, ['npm', packs[0] ?? ''], { env: { RIPRESA_URL: db.directUrl } });
    expect(smoke.code, smoke.stdout + smoke.stderr).toBe(0);
    expect(smoke.stdout).toMatch(/^npm: \{ "cli": "\d+\.\d+\.\d+", "protocol": 1, .*"engine_sources": "[0-9a-f]+"/m);
    expect(smoke.stdout).toContain('npm: migrate and doctor passed');
  });
});
