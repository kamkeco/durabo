// The scratch servers' lifecycle (e2e/support/scratch-postgres.ts, E11 engine round 1f): nothing
// a scratch primary or its standby made is left behind, when its start fails partway.

import { existsSync, rmSync } from 'node:fs';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { E2E_DIR } from '../../support/paths.ts';
import { pgBin, skipWithoutPg } from '../../support/scratch-postgres.ts';

/** The binaries for scratch servers of the tests' own. */
const BIN = pgBin();
/** The process that owns the scratch servers in these tests. */
const OWNER = join(E2E_DIR, 'tests', 'versioning', 'scratch-owner.ts');

test("E11 engine round 1f, B2: a port startScratchPrimary can't have (listen fails with EMFILE) rejects the start and leaves no directory behind", { timeout: 60_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const run = await procs.node('scratch-owner', OWNER, ['freeport-fails'], { env: { RIPRESA_E2E_PG_BIN: BIN } });
  expect(await run.waitForExit({ timeoutMs: 30_000 })).toEqual({ code: 0, signal: null });
  const out = run.output('out');
  const made = [...out.matchAll(/^made (\S+)$/gm)].map((m) => m[1] as string);
  try {
    expect(out).toMatch(/^rejected injected listen EMFILE$/m);
    expect(made).toHaveLength(1);
    expect(made.filter((dir) => existsSync(dir))).toEqual([]);
  } finally {
    for (const dir of made) rmSync(dir, { recursive: true, force: true });
  }
});
