// scripts/e2e.sh finds its server: whatever answers at the default endpoint, wherever it runs, and
// the ripresa-dev-pg container only when nothing answers there and Docker is available. Each test
// runs the launcher with a stand-in `docker` first in PATH that logs its calls.

import { chmodSync, existsSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { createServer, type AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { ADMIN_URL, REPO_ROOT } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';

const LAUNCHER = join(REPO_ROOT, 'scripts', 'e2e.sh');

/** A `docker` that logs its calls; an unavailable one fails every call, as a stopped daemon does. */
function dockerStub(available: boolean): { readonly dir: string; calls(): string[] } {
  const dir = mkdtempSync(join(tmpdir(), 'ripresa-e2e-docker-'));
  const log = join(dir, 'calls.log');
  const body = available
    ? // No container yet (inspect fails); everything else works, pg_isready included.
      'case "$1" in inspect) exit 1;; esac\nexit 0'
    : "echo 'docker stub: Docker is not available' >&2\nexit 1";
  writeFileSync(join(dir, 'docker'), `#!/bin/sh\nprintf '%s\\n' "$*" >> '${log}'\n${body}\n`);
  chmodSync(join(dir, 'docker'), 0o755);
  return { dir, calls: () => (existsSync(log) ? readFileSync(log, 'utf8').trim().split('\n') : []) };
}

/** A local port nothing listens on. */
async function closedPort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;
  await new Promise((resolve) => server.close(resolve));
  return port;
}

/** The launcher's environment: no configured server, the default one on `port`, `docker` first in PATH. */
function launcherEnv(docker: { dir: string }, port: number): Record<string, string | undefined> {
  return {
    PATH: `${docker.dir}:${process.env.PATH ?? ''}`,
    RIPRESA_TEST_ADMIN_URL: undefined,
    RIPRESA_TEST_POOLER_URL: undefined,
    RIPRESA_DEV_PG_PORT: String(port),
  };
}

test('the launcher runs on whatever server answers at the default endpoint, and never asks Docker', async ({ network, procs }) => {
  const admin = new URL(ADMIN_URL);
  test.skip(admin.username !== 'ripresa' || admin.password !== 'ripresa', 'the test server does not take the default credentials');
  // The default endpoint, played by a proxy in front of the test server: a server not in Docker.
  const server = await network.proxy({ name: 'default-endpoint', url: ADMIN_URL });
  const docker = dockerStub(false);
  // --help: the launcher does everything up to running the tests, preflight included.
  const run = await procs.spawn('launcher', ['bash', LAUNCHER, '--help'], { env: launcherEnv(docker, server.port) });
  expect(await run.waitForExit({ timeoutMs: 60_000 }), run.tail()).toEqual({ code: 0, signal: null });
  expect(run.output('out')).toMatch(new RegExp(`^e2e: PostgreSQL .* at postgresql://ripresa:\\*\\*\\*@127\\.0\\.0\\.1:${server.port}/postgres`, 'm'));
  expect(server.stats.accepted).toBeGreaterThan(0);
  expect(docker.calls()).toEqual([]);
});

test('with nothing at the default endpoint and no Docker, the launcher stops and says so', async ({ procs }) => {
  const port = await closedPort();
  const docker = dockerStub(false);
  const run = await procs.spawn('launcher', ['bash', LAUNCHER, '--help'], { env: launcherEnv(docker, port) });
  expect(await run.waitForExit({ timeoutMs: 30_000 }), run.tail()).toEqual({ code: 2, signal: null });
  expect(run.output('err')).toContain(`dev-postgres: nothing answers at 127.0.0.1:${port}, and Docker isn't available to start ripresa-dev-pg there.`);
  expect(run.output('err')).toContain(`e2e: no PostgreSQL to run on at 127.0.0.1:${port}`);
  expect(docker.calls().filter((call) => /^(run|start) /.test(call))).toEqual([]);
});

test('with nothing at the default endpoint, the launcher starts the container when Docker is available', async ({ procs }) => {
  const port = await closedPort();
  const docker = dockerStub(true);
  const run = await procs.spawn('launcher', ['bash', LAUNCHER, '--help'], { env: launcherEnv(docker, port) });
  // The stand-in starts nothing, so the preflight then finds no server.
  expect(await run.waitForExit({ timeoutMs: 30_000 }), run.tail()).toEqual({ code: 2, signal: null });
  const started = docker.calls().filter((call) => call.startsWith('run '));
  expect(started).toHaveLength(1);
  expect(started[0]).toContain(`-d --name ripresa-dev-pg`);
  expect(started[0]).toContain(`-p 127.0.0.1:${port}:5432`);
  expect(run.output('err')).toContain(`e2e: cannot reach the test PostgreSQL at postgresql://ripresa:***@127.0.0.1:${port}/postgres`);
});
