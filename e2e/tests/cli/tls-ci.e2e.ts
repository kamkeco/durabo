// CLI slice 5, item 7: CI's CLI job runs the TLS tests (tls.e2e.ts, tls-crl.e2e.ts,
// channel-binding.e2e.ts), which start their own PostgreSQL: the job provides initdb and pg_ctl
// through RIPRESA_E2E_PG_BIN (.github/workflows/ci.yml), and with CI set a TLS test that can't find
// them fails instead of skipping (tls-server.ts, skipWithoutPg). Here the launcher runs tls.e2e.ts's
// first test with CI set and RIPRESA_E2E_PG_BIN naming a directory without them: the run fails,
// saying why. At 7a19862 the binaries were looked for elsewhere too, and a TLS test without them
// skipped, so CI could pass without running one; this same run passed.
//
// The nested run writes under an output directory of its own (the framework wants it inside the
// project), as tests/conformance/catalog.e2e.ts's does: with the default `.e2e`, it cleared the
// outer run's `.e2e/results` as it started, and failed with ENOTEMPTY whenever another test of the
// outer run was writing there at that moment (int/round24, PostgreSQL 16 and 18).

import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { REPO_ROOT } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { E2E_DIR } from '../../support/paths.ts';

test('CLI slice 5, item 7: with CI set, a TLS test whose initdb and pg_ctl RIPRESA_E2E_PG_BIN doesn\'t have fails instead of skipping or looking elsewhere', { timeout: 300_000 }, async ({ procs }) => {
  const empty = mkdtempSync(join(tmpdir(), 'ripresa-no-pg-bin-'));
  mkdirSync(join(E2E_DIR, '.e2e'), { recursive: true });
  const output = mkdtempSync(join(E2E_DIR, '.e2e', 'tls-ci-run-'));
  try {
    const run = await procs.spawn('launcher', ['bash', join(REPO_ROOT, 'scripts', 'e2e.sh'), '--workers', '1', '--output', output, '--grep', 'TLS has libpq', 'tests/cli/tls.e2e.ts'],
      { env: { CI: 'true', RIPRESA_E2E_PG_BIN: empty } });
    const exit = await run.waitForExit({ timeoutMs: 280_000 });
    const said = `no initdb and pg_ctl in RIPRESA_E2E_PG_BIN (${empty}), and CI is set, so this TLS test must run, not skip`;
    expect({ code: exit.code, said: `${run.output('out')}${run.output('err')}`.includes(said) }, run.tail()).toEqual({ code: 1, said: true });
  } finally {
    rmSync(empty, { recursive: true, force: true });
    rmSync(output, { recursive: true, force: true });
  }
});
