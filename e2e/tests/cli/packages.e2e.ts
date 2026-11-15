// The CLI's packages (CLI slice 7), installed the way a user installs them and run away from the
// repository by cli/packaging/smoke.sh: the npm package from its packed tarball, the container
// image (heavy: it builds the image), and the wheel in a virtualenv. Nothing here publishes
// anything; the release dry run builds the same packages twice and compares them.

import { execFile } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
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

const DOCKERFILE = join(CLI_DIR, 'Dockerfile');
const HEAVY = process.env.RIPRESA_E2E_HEAVY === '1';

test('CLI slice 7, item 2: the image holds the single executable alone on a distroless base, both bases pinned by digest, no Node or shell at run time', async () => {
  const text = readFileSync(DOCKERFILE, 'utf8');
  const froms = [...text.matchAll(/^FROM\s+(\S+)/gm)].map((m) => m[1] ?? '');
  expect(froms).toHaveLength(2);
  for (const from of froms) expect(from).toMatch(/@sha256:[0-9a-f]{64}$/);
  expect(froms[1]).toMatch(/^gcr\.io\/distroless\/cc-debian\d+:nonroot@/);
  const runtime = text.slice(text.lastIndexOf('\nFROM '));
  expect(runtime).toContain('COPY --from=build /src/cli/dist/ripresa /usr/local/bin/ripresa');
  expect(runtime).toMatch(/^ENTRYPOINT \["\/usr\/local\/bin\/ripresa"\]$/m);
  expect(runtime).not.toMatch(/^(RUN|USER)\b/m);
  expect(runtime).not.toMatch(/node(?!:)|tini/i);
  expect(readFileSync(join(CLI_DIR, 'Dockerfile.dockerignore'), 'utf8')).toMatch(/^!scripts\/build-cli\.sh$/m);
});

/** Whether a Docker daemon answers here. */
async function dockerReady(): Promise<boolean> {
  return (await run('docker', ['info', '--format', '{{.ServerVersion}}'])).code === 0;
}

test('CLI slice 7, item 2 (heavy): the image built from the checkout runs version --json, migrate and doctor against the test database', { timeout: 900_000, skip: HEAVY ? false : 'RIPRESA_E2E_HEAVY=1 builds the image' }, async ({ db }) => {
  if (!(await dockerReady())) {
    expect(process.env.CI, 'CI runs this test where Docker is available').toBeUndefined();
    return;
  }
  const tag = `ripresa-cli:e2e-${process.pid}-${Date.now()}`;
  try {
    const built = await run('docker', ['build', '-q', '-f', DOCKERFILE, '-t', tag, join(CLI_DIR, '..')]);
    expect(built.code, built.stderr).toBe(0);
    // Docker Desktop and Rancher Desktop reach the host's loopback as host.docker.internal; on Linux
    // the container shares the host's network.
    const url = new URL(db.directUrl);
    const desktop = process.platform === 'darwin';
    if (desktop && (url.hostname === '127.0.0.1' || url.hostname === 'localhost')) url.hostname = 'host.docker.internal';
    const smoke = await run(SMOKE, ['image', tag], { env: { RIPRESA_URL: url.toString(), RIPRESA_DOCKER_RUN_ARGS: desktop ? '' : '--network host' } });
    expect(smoke.code, smoke.stdout + smoke.stderr).toBe(0);
    expect(smoke.stdout).toContain('image: migrate and doctor passed');
  } finally {
    await run('docker', ['image', 'rm', '-f', tag]);
  }
});

const WHEEL = join(CLI_DIR, 'packaging', 'wheel.py');

const GITHUB = join(CLI_DIR, '..', '.github');

test('CLI slice 7, item 4: the release dry run builds every CLI package (a wheel for each platform wheel.py knows), smoke-tests them, and lists and signs every artifact\'s checksum', async () => {
  const workflow = readFileSync(join(GITHUB, 'workflows', 'release.yml'), 'utf8');
  const job = (name: string): string => {
    const start = workflow.indexOf(`\n  ${name}:\n`);
    expect(start, name).toBeGreaterThan(0);
    const next = workflow.slice(start + 1).search(/\n {2}[a-z][\w-]*:\n/);
    return workflow.slice(start, next < 0 ? undefined : start + 1 + next);
  };
  const packages = job('packages');
  expect(packages).toContain('cli/packaging/smoke.sh npm dist/npm/ripresa-cli-*.tgz');
  expect(packages).toContain('cli/packaging/smoke.sh wheel dist/wheels/ripresa_cli-*-manylinux_2_28_x86_64.whl');
  expect(packages).toContain('output-file: dist/sbom/ripresa-cli.spdx.json');
  const image = job('cli-image');
  expect(image.match(/file: (build|rebuild)\/cli\/Dockerfile/g)).toHaveLength(3);
  expect(image).toContain('oci-image-digests.sh');
  expect(image).toContain('smoke.sh image ripresa-cli:dry-run');
  expect(image).not.toMatch(/push: true/);
  const wheels = job('cli-wheels');
  // linux x86_64 from the packages job (ubuntu-24.04), the other platforms each on its own runner.
  const tags = [...readFileSync(WHEEL, 'utf8').matchAll(/: "((?:manylinux|macosx)_\w+)"/g)].map((m) => m[1]);
  expect(tags.sort()).toEqual(['macosx_13_0_arm64', 'macosx_13_0_x86_64', 'manylinux_2_28_aarch64', 'manylinux_2_28_x86_64']);
  for (const tag of tags.filter((t) => t !== 'manylinux_2_28_x86_64')) expect(wheels).toContain(`- platform: ${tag}\n`);
  expect(wheels).toContain('cli/packaging/build.sh --wheel-only dist');
  expect(wheels).toContain('smoke.sh wheel');
  // Every build, and the suites CI runs on the release's commit first (E15; harness/workflows.e2e.ts).
  for (const name of ['checksums', 'sign']) expect(job(name)).toContain('needs: [suites, packages, image, cli-image, cli-wheels]');
  expect(job('sign')).toContain('if: inputs.sign');
  const code = workflow.split('\n').filter((line) => !line.trimStart().startsWith('#')).join('\n');
  expect(code).not.toMatch(/npm publish|twine upload|gh-action-pypi-publish|push: true/);

  // CLI slice 8, item 2 (CLI Astra review 5, S1): the SBOMs are written after the packages' list,
  // so both jobs add them to their artifact's list.
  expect(packages.indexOf("Add the SBOMs to the artifact's checksums")).toBeGreaterThan(packages.lastIndexOf('output-file: dist/sbom/'));
  expect(wheels.indexOf("Add the SBOM to the artifact's checksums")).toBeGreaterThan(wheels.lastIndexOf('output-file: dist/sbom/'));
});

const COLLECT = join(GITHUB, 'scripts', 'collect-checksums.sh');
const sha = (text: string): string => createHash('sha256').update(text).digest('hex');

/** As the packages job leaves its artifact after the SBOMs' step, and an image artifact whose list marks its file binary. */
const ARTIFACTS: Record<string, string> = {
  'release-dry-run/wheels/x.whl': 'wheel', 'release-dry-run/npm/y.tgz': 'tarball', 'release-dry-run/sbom/ripresa-cli.spdx.json': '{"spdxVersion": "SPDX-2.3"}',
  'release-dry-run-cli-image/ripresa-cli.oci.tar': 'image',
};
const LISTS: Record<string, string> = {
  'release-dry-run/SHA256SUMS': `${sha('wheel')}  wheels/x.whl\n${sha('tarball')}  npm/y.tgz\n${sha(ARTIFACTS['release-dry-run/sbom/ripresa-cli.spdx.json'] ?? '')}  sbom/ripresa-cli.spdx.json\n`,
  'release-dry-run-cli-image/SHA256SUMS': `${sha('image')} *ripresa-cli.oci.tar\n`,
};

/** Runs collect-checksums.sh on the artifacts above, changed by `change` in their directory first. */
async function collect(change: (dir: string) => void = () => {}): Promise<Ran> {
  return withTemp(async (dir) => {
    for (const [name, text] of Object.entries({ ...ARTIFACTS, ...LISTS })) {
      mkdirSync(dirname(join(dir, name)), { recursive: true });
      writeFileSync(join(dir, name), text);
    }
    change(dir);
    return run(COLLECT, [dir]);
  });
}

test('CLI slice 8b, item 1 (CLI Astra review 6, B1): the inventory holds exactly the files each artifact\'s SHA256SUMS lists, and anything else fails it before it prints a line', async () => {
  const collected = await collect();
  expect(collected.code, collected.stderr).toBe(0);
  expect(collected.stdout).toBe([
    'release-dry-run/npm/y.tgz', 'release-dry-run/sbom/ripresa-cli.spdx.json', 'release-dry-run/wheels/x.whl', 'release-dry-run-cli-image/ripresa-cli.oci.tar',
  ].map((name) => `${sha(ARTIFACTS[name] ?? '')}  ${name}\n`).join(''));
  // A leading "./" in the list names the same file.
  const dotted = await collect((dir) => writeFileSync(join(dir, 'release-dry-run-cli-image', 'SHA256SUMS'), `${sha('image')}  ./ripresa-cli.oci.tar\n`));
  expect(dotted.stdout, dotted.stderr).toBe(collected.stdout);

  const list = 'release-dry-run/SHA256SUMS';
  const append = (dir: string, line: string): void => writeFileSync(join(dir, list), `${LISTS[list]}${line}\n`);
  const cases: Record<string, (dir: string) => void> = {
    // Astra's reproduction: a file the job didn't list, which used to be hashed and signed.
    "release-dry-run/extra.bin isn't listed in its job's SHA256SUMS": (dir) => writeFileSync(join(dir, 'release-dry-run', 'extra.bin'), 'unlisted\n'),
    "release-dry-run/npm/y.tgz doesn't match its job's SHA256SUMS": (dir) => writeFileSync(join(dir, 'release-dry-run', 'npm', 'y.tgz'), 'changed'),
    "release-dry-run/wheels/x.whl is listed in its job's SHA256SUMS but isn't there": (dir) => rmSync(join(dir, 'release-dry-run', 'wheels', 'x.whl')),
    "release-dry-run/npm/y.tgz is listed twice in its job's SHA256SUMS": (dir) => append(dir, `${sha('tarball')} *npm/y.tgz`),
    'release-dry-run/SHA256SUMS lists an unsafe name, /etc/passwd': (dir) => append(dir, `${sha('x')}  /etc/passwd`),
    'release-dry-run/SHA256SUMS lists an unsafe name, ../release-dry-run-cli-image/ripresa-cli.oci.tar': (dir) => append(dir, `${sha('image')}  ../release-dry-run-cli-image/ripresa-cli.oci.tar`),
    'release-dry-run/SHA256SUMS lists an unsafe name, npm/../npm/y.tgz': (dir) => append(dir, `${sha('tarball')}  npm/../npm/y.tgz`),
    "release-dry-run/link.tgz isn't a regular file (a symlink, say)": (dir) => symlinkSync('npm/y.tgz', join(dir, 'release-dry-run', 'link.tgz')),
    "release-dry-run-elsewhere isn't an artifact's directory": (dir) => symlinkSync('release-dry-run', join(dir, 'release-dry-run-elsewhere')),
    'release-dry-run-cli-image has no SHA256SUMS to say what its job built': (dir) => rmSync(join(dir, 'release-dry-run-cli-image', 'SHA256SUMS')),
    'release-dry-run/SHA256SUMS lists itself': (dir) => append(dir, `${sha('x')}  SHA256SUMS`),
  };
  for (const [message, change] of Object.entries(cases)) {
    const failed = await collect(change);
    expect({ code: failed.code, stdout: failed.stdout, stderr: failed.stderr }, message).toEqual({ code: 1, stdout: '', stderr: `collect-checksums.sh: ${message}\n` });
  }
});

test('CLI slice 7, item 5: docs/cli.md\'s Installing section gives the three ways, each not yet published, and building from a checkout, every sample marked', async () => {
  const page = readFileSync(join(CLI_DIR, '..', 'docs', 'cli.md'), 'utf8');
  const start = page.indexOf('\n## Installing\n');
  expect(start).toBeGreaterThan(0);
  const section = page.slice(start, page.indexOf('\n## ', start + 1));
  for (const way of ['**npm** (not yet published)', '**Container image** (not yet published)', '**PyPI** (not yet published)', '**From a checkout, today.**']) expect(section).toContain(way);
  // CLI slice 8, item 2 (CLI Astra review 5, S2): Node 24's macOS floor, 13.5, which the wheel's tag can't say.
  expect(section.replace(/\s+/g, ' ')).toContain('macOS 13.5 or later on arm64 and x86_64');
  expect(readFileSync(WHEEL, 'utf8')).toContain('its macOS builds macOS 13.5');
  for (const command of ['npm install --global ripresa-cli@<version>', 'pip install ripresa-cli==<version>', 'cli/packaging/build.sh <out>', 'docker build -f cli/Dockerfile -t ripresa-cli .']) expect(section).toContain(command);
  const fences = [...section.matchAll(/^ *```(.*)$/gm)].map((m) => m[1] ?? '');
  const openings = fences.filter((_, i) => i % 2 === 0);
  expect(openings.length).toBeGreaterThanOrEqual(5);
  for (const fence of openings) expect(fence).toMatch(/^\w+ \{data-(test="[\w-]+"|illustrative="(placeholder|needs-docker): [^"]+")\}$/);
});



test('CLI slice 7, item 3: the wheel carries the executable as its ripresa script, twice identically, beside the SDK\'s ripresa package, and installed into a virtualenv it runs version, migrate and doctor', { timeout: 300_000 }, async ({ db }) => {
  const bundle = await cliBundle();
  await withTemp(async (dir) => {
    // The single executable when the run has one (CI's CLI job), else a stand-in that runs the
    // bundle with this Node: the wheel carries whichever it's given, byte for byte.
    let exe = process.env.RIPRESA_CLI_BIN ?? '';
    if (exe === '') {
      exe = join(dir, 'ripresa');
      writeFileSync(exe, `#!/bin/sh\nexec '${process.execPath}' '${bundle}' "$@"\n`, { mode: 0o755 });
    }
    const wheels: string[] = [];
    for (const name of ['one', 'two']) {
      const built = await run('python3', [WHEEL, '--exe', exe, '--out', join(dir, name)], { env: { SOURCE_DATE_EPOCH: '1794017180' } });
      expect(built.code, built.stderr).toBe(0);
      wheels.push(built.stdout.trim());
    }
    expect(wheels[0]).toMatch(/\/ripresa_cli-\d+\.\d+\.\d+-py3-none-(manylinux_2_28_(x86_64|aarch64)|macosx_13_0_(arm64|x86_64))\.whl$/);
    expect(sha256(wheels[1] ?? '')).toBe(sha256(wheels[0] ?? ''));

    const listed = await run('python3', ['-c', 'import sys, zipfile; z = zipfile.ZipFile(sys.argv[1]); [print(i.filename, oct(i.external_attr >> 16)) for i in z.infolist()]', wheels[0] ?? '']);
    expect(listed.code, listed.stderr).toBe(0);
    const entries = listed.stdout.trim().split('\n').map((line) => line.split(' '));
    const names = entries.map(([name]) => name);
    // Nothing of the SDK's import package: the two distributions share no file.
    expect(names.filter((n) => n?.startsWith('ripresa/'))).toEqual([]);
    expect(entries.filter(([n]) => /^ripresa_cli-[^/]+\.data\/scripts\/ripresa$/.test(n ?? '')).map(([, mode]) => mode)).toEqual(['0o100755']);
    expect(names).toEqual(expect.arrayContaining(['ripresa_cli/__init__.py', 'ripresa_cli/__main__.py']));
    expect(names.at(-1)).toMatch(/\.dist-info\/RECORD$/);
    // The SDK installs no script of its own, so the CLI's `ripresa` script is the only one.
    expect(readFileSync(join(CLI_DIR, '..', 'sdk', 'python', 'pyproject.toml'), 'utf8')).not.toMatch(/^\[project\.(scripts|gui-scripts)\]/m);

    const smoke = await run(SMOKE, ['wheel', wheels[0] ?? ''], { env: { RIPRESA_URL: db.directUrl } });
    expect(smoke.code, smoke.stdout + smoke.stderr).toBe(0);
    expect(smoke.stdout).toMatch(/^wheel: \{ "cli": "\d+\.\d+\.\d+", "protocol": 1, .*"engine_sources": "[0-9a-f]+"/m);
    expect(smoke.stdout).toContain('wheel: migrate and doctor passed');
  });
});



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
