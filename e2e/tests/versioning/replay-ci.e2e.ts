// E11's CI job (S7; epics/E11-changing-workflow-code.md, Done-when 3; docs/design/versioning.md,
// section 2.9, row 3): a workload records histories (a Python worker of deploy "old",
// e2e/workers/python/versioning.py, each task waiting for a message after its steps), `ripresa export`
// writes them, and `python -m ripresa replay` passes a compatible change (deploy "new": the step
// changed behind ctx.patched) and flags a diverging one (deploy "diverge": the step renamed in place),
// with no engine connection. 200 histories by default, 10,000 with RIPRESA_E2E_HEAVY=1 (the CI job,
// .github/workflows/ci.yml's "replay"), the replay then dealt over four processes.

import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { cli } from '../cli/helpers.ts';

const HEAVY = process.env.RIPRESA_E2E_HEAVY === '1';
const N = HEAVY ? 10_000 : 200;
const NOWHERE = 'postgresql://replay@127.0.0.1:9/nowhere';

test.describe('E11 CI job: export and the offline replay', () => {
  test(`${N} recorded histories: a compatible change passes, a diverging one is flagged`, { timeout: HEAVY ? 1_800_000 : 300_000 }, async ({ db, procs, python }) => {
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-replay-ci-'));
    try {
      const worker = await python.spawn('versioning.py', ['worker', 'old'], { name: 'workload', ready: /ripresa\.worker: worker \S+ started/ });
      await db.query(`select ripresa_v1.enqueue('versioning', 'checkout', jsonb_build_object('n', i), '{}'::jsonb) from generate_series(1, $1::int) as i`, [N]);
      await expect.poll(async () => (await db.one<{ n: number }>(
        "select count(*)::int as n from ripresa.tasks where task = 'checkout' and state = 'waiting'")).n, { timeout: HEAVY ? 1_200_000 : 240_000, interval: 1000 }).toBe(N);
      expect((await worker.terminate({ timeoutMs: 30_000 })).forced).toBe(false);

      const file = join(dir, 'histories.jsonl');
      const exported = await cli(procs, db, ['export', '--queue', 'versioning', '--task', 'checkout', '--limit', String(N), '--out', file, '--json'], { timeoutMs: HEAVY ? 600_000 : 120_000 });
      expect(exported.code, exported.stderr).toBe(0);
      expect(JSON.parse(exported.stdout)).toMatchObject({ tasks: N, incomplete: 0 });
      expect(readFileSync(file, 'utf8').split('\n').filter((l) => l.includes('"type": "end"') || l.includes('"type":"end"'))).toHaveLength(N);

      const workers = HEAVY ? ['--workers', '4'] : [];
      const replay = async (deploy: string): Promise<{ code: number | null; summary: { tasks: number; statuses: Record<string, number> } }> => {
        const done = await python.run('replay_cli.py', ['--app', 'versioning:app', '--histories', file, '--json', ...workers], {
          name: `replay-${deploy}`, env: { RIPRESA_DSN: NOWHERE, FX_URL: NOWHERE, RIPRESA_E2E_DEPLOY: deploy }, timeoutMs: HEAVY ? 900_000 : 120_000,
        });
        const lines = done.stdout.trim().split('\n');
        return { code: done.code, summary: JSON.parse(lines.at(-1) ?? '{}') as { tasks: number; statuses: Record<string, number> } };
      };
      const compatible = await replay('new');
      expect(compatible.code).toBe(0);
      expect(compatible.summary).toMatchObject({ tasks: N, statuses: { compatible: N, diverged: 0, undecodable: 0, raised: 0, unserved: 0, skipped: 0 } });
      const diverging = await replay('diverge');
      expect(diverging.code).toBe(1);
      expect(diverging.summary).toMatchObject({ tasks: N, statuses: { compatible: 0, diverged: N } });
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
