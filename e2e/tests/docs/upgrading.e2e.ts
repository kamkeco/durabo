// The upgrade guide (docs/upgrading.md, mounted at operations/upgrades.md; E17 Done-when 4): its plan is
// generated from `ripresa migrate --dry-run --json` by scripts/upgrade-guide.mjs. The dry run is made
// here the way a reader makes it, with this tree's CLI and bundle, against an install of the version
// ci/upgrade-from names (HEAD until the first release candidate), and the page must be what the
// generator writes from it. The generator itself is shown on a bundle with steps, DEMO's.

import { spawnSync } from 'node:child_process';
import { copyFileSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { REPO_ROOT, installEngine } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { cli } from '../cli/helpers.ts';
import { bundleFile, bundleWith, DEMO } from '../migrations/helpers.ts';
import { fromTree, treeSql, upgradeFrom, upgradeRefusal } from '../migrations/upgrade.ts';
import { withScratch } from '../security/helpers.ts';

const GENERATOR = join(REPO_ROOT, 'scripts', 'upgrade-guide.mjs');
const PAGE = join(REPO_ROOT, 'docs', 'upgrading.md');

const generate = (args: readonly string[]) => spawnSync(process.execPath, [GENERATOR, ...args], { cwd: REPO_ROOT, encoding: 'utf8' });

test.describe('docs: the upgrade guide', () => {
  test("the page's plan is what the generator writes from the dry run against an install of ci/upgrade-from's version", { timeout: 300_000 }, async ({ procs }) => {
    const from = upgradeFrom();
    expect(upgradeRefusal(from), `no guide from ${from}: the job can't upgrade from it`).toBeUndefined();
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-guide-'));
    try {
      await withScratch(async (install) => {
        await installEngine(install.directUrl, treeSql(fromTree(from)));
        const dry = await cli(procs, install, ['migrate', '--dry-run', '--json'], { timeoutMs: 120_000 });
        expect(dry.code, dry.stderr).toBe(0);
        writeFileSync(join(dir, 'dry-run.json'), dry.stdout);
      });
      const check = generate(['--check', '--dry-run', join(dir, 'dry-run.json'), '--from', from]);
      expect(check.stderr).toBe('');
      expect(check.status).toBe(0);
      if (from === 'HEAD') expect(readFileSync(PAGE, 'utf8')).toMatch(/^An install of `HEAD` is at schema version \d+, this release's: `ripresa migrate` has no step to run on it\.$/m);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('the generator lists every step a dry run lists, in its order, with its kind, locks, budget and timeouts, and --check fails on a page that differs', { timeout: 120_000 }, async ({ db, procs }) => {
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-guide-'));
    const bundle = bundleFile(await bundleWith(db, [{ name: 'e17 demo', steps: DEMO }]));
    try {
      const dry = await cli(procs, db, ['migrate', '--dry-run', '--json'], { env: { RIPRESA_BUNDLE: bundle.path }, timeoutMs: 120_000 });
      expect(dry.code, dry.stderr).toBe(0);
      const input = join(dir, 'dry-run.json');
      writeFileSync(input, dry.stdout);
      const page = join(dir, 'upgrading.md');
      copyFileSync(PAGE, page);

      // The page as it is (HEAD's plan, no step) isn't this dry run's: --check fails and changes nothing.
      const before = readFileSync(page, 'utf8');
      const check = generate(['--check', '--dry-run', input, '--from', 'HEAD', '--page', page]);
      expect(check.status).toBe(1);
      expect(check.stderr).toContain("plan is not what `ripresa migrate --dry-run` says for HEAD");
      expect(readFileSync(page, 'utf8')).toBe(before);

      // Written, the section has a row per step of the dry run, and --check then passes.
      const write = generate(['--dry-run', input, '--from', 'HEAD', '--page', page]);
      expect(write.status, write.stderr).toBe(0);
      const text = readFileSync(page, 'utf8');
      const rows = text.split('\n').filter((l) => /^\| \d+\.\d+ \|/.test(l));
      expect(rows.map((r) => r.split(' | ')[2])).toEqual(DEMO.map((s) => `\`${String(s.kind)}\``));
      expect(rows[0]).toMatch(/^\| 2\.1 \| e17 demo \| `tx` \| AccessExclusiveLock \| 300 ms \| \d+ (ms|s) \| 5 s \| `alter table ripresa\.tasks add column e17_bucket int` \|$/);
      expect(rows[1]).toMatch(/^\| 2\.2 \| e17 demo \| `nontx` \| ShareUpdateExclusiveLock \| - \| .* \| 600 s \| `create index concurrently e17_tasks_bucket/);
      expect(rows[4]).toMatch(/^\| 2\.5 \| .*`create function ripresa_v1\.e17_ping\(\).{60,}…` \|$/);
      expect(text).toContain(`From \`HEAD\` (schema version 1) to this release (schema version 2): 1 migration(s), ${DEMO.length} step(s)`);
      // Everything outside the markers is the page's own.
      expect(text.slice(0, text.indexOf('<!-- upgrade-guide: generated'))).toBe(before.slice(0, before.indexOf('<!-- upgrade-guide: generated')));
      expect(generate(['--check', '--dry-run', input, '--from', 'HEAD', '--page', page]).status).toBe(0);

      // The dry run of an empty database (an install, not an upgrade) has no plan to write.
      writeFileSync(input, JSON.stringify({ dry_run: true, plan: { summary: 'install the engine' }, result: null }));
      const empty = generate(['--check', '--dry-run', input, '--from', 'HEAD', '--page', page]);
      expect(empty.status).toBe(2);
      expect(empty.stderr).toContain("the dry run found no engine to upgrade (install the engine): install HEAD's engine first");
    } finally {
      bundle.cleanup();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
