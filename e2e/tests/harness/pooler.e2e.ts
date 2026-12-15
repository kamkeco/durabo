// A run whose processes go through a pooler (DURABO_TEST_POOLER_URL): the harness's own tests must
// pass there too, not only in a run without one. This one runs the pooler test of suite.e2e.ts in
// a nested e2e run, with a pass-through proxy standing in for the pooler.

import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { stripVTControlCharacters } from 'node:util';

import { ADMIN_URL } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { E2E_DIR } from '../../support/paths.ts';

/** The e2e CLI, run on this Node (scripts/e2e.sh picked a version the framework supports). */
const E2E_CLI = join(E2E_DIR, 'node_modules', 'e2e', 'dist', 'cli', 'bin.js');

test('the pooler test passes in a run whose processes go through a pooler', async ({ network, procs }) => {
  // Like PgBouncer's `* = host=...`, the proxy takes any database name to the server.
  const pooler = await network.proxy({ name: 'run-pooler', url: ADMIN_URL });
  // Its own output directory (the framework wants it inside the project), so the nested run leaves
  // this run's report alone.
  mkdirSync(join(E2E_DIR, '.e2e'), { recursive: true });
  const output = mkdtempSync(join(E2E_DIR, '.e2e', 'pooled-run-'));
  try {
    const run = await procs.spawn(
      'pooled-run',
      [process.execPath, E2E_CLI, 'run', 'tests/harness/suite.e2e.ts', '--grep', '^with DURABO_TEST_POOLER_URL, ', '--output', output, '--reporter', 'list', '--workers', '1'],
      { cwd: E2E_DIR, env: { DURABO_TEST_POOLER_URL: pooler.url, E2E_TELEMETRY_DISABLED: '1' } },
    );
    const exit = await run.waitForExit({ timeoutMs: 120_000 });
    expect(exit, run.output()).toEqual({ code: 0, signal: null });
    expect(stripVTControlCharacters(run.output())).toMatch(/Tests\s+1 passed \(1\)/);
    // The nested test reached its database through the stand-in pooler.
    expect(pooler.stats.accepted).toBeGreaterThanOrEqual(1);
  } finally {
    rmSync(output, { recursive: true, force: true });
  }
});
