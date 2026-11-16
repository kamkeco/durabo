// The stable interfaces' inventories (S10, release gate 2; docs/versioning.md, "What it covers"):
// docs/stable/<surface>.md, generated from the code by scripts/stable-inventory.sh, must match what
// the code has now. A change that removes or renames anything a 1.x release promises (a ripresa_v1
// function or argument, a Python name or parameter, a CLI flag or --json key, a metric, attribute,
// reason or action) therefore fails here until the file is regenerated, and the regenerated file
// shows the removal in review. The generator's own consistency checks (the contract against the
// catalog, observability.md against the scrape, the SDK and explain) fail it too.

import { execFile } from 'node:child_process';
import { cpSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { promisify } from 'node:util';

import { ADMIN_URL, REPO_ROOT } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { cliBundle } from '../cli/helpers.ts';

const run = promisify(execFile);
const SCRIPT = join(REPO_ROOT, 'scripts', 'stable-inventory.sh');
const STABLE = join(REPO_ROOT, 'docs', 'stable');

async function inventory(args: string[], dir?: string, extra: Record<string, string> = {}): Promise<{ code: number; out: string }> {
  await cliBundle(); // built under the CLI tests' lock, so no two workers build it at once
  const env = { ...process.env, RIPRESA_TEST_ADMIN_URL: ADMIN_URL, RIPRESA_INVENTORY_CLI_BUILT: '1', ...(dir ? { RIPRESA_INVENTORY_DIR: dir } : {}), ...extra };
  try {
    const { stdout, stderr } = await run('bash', [SCRIPT, ...args], { env, timeout: 240_000, maxBuffer: 64 << 20 });
    return { code: 0, out: `${stdout}${stderr}` };
  } catch (error) {
    const e = error as { code?: number | string; stdout?: string; stderr?: string };
    return { code: typeof e.code === 'number' ? e.code : -1, out: `${e.stdout ?? ''}${e.stderr ?? ''}` };
  }
}

test.describe('stable interfaces: the inventories', () => {
  test('docs/stable/ matches the code: the SQL API, the Python package, the CLI, metrics, spans and explain', { timeout: 300_000 }, async () => {
    const r = await inventory(['--check']);
    expect(r.out).toContain('stable-inventory: sql, python, cli, observability: match the code');
    expect(r.code, r.out).toBe(0);
  });

  // R0's open item 1: the SQL inventory doesn't depend on who connects. A role named like the schema
  // (our clusters' ripresa) puts it on "$user"'s search_path, and regtype then printed SETOF
  // ripresa.schedule_info as SETOF schedule_info; another role's run (CI's) printed it qualified.
  // The generator pins its own session's search_path, so both paths give the same file.
  test("the SQL inventory is the same whether or not the session's search_path holds the ripresa schema", { timeout: 300_000 }, async () => {
    for (const path of ['ripresa, public', 'public']) {
      const r = await inventory(['--check', '--only', 'sql'], undefined, { PGOPTIONS: `-c search_path=${path.replace(/ /g, '')}` });
      expect(r.out, `search_path ${path}`).toContain('match the code');
      expect(r.code, `search_path ${path}: ${r.out}`).toBe(0);
    }
  });

  test('a removed function, Python name, flag or reason fails the check, as a removed line', { timeout: 300_000 }, async () => {
    // A copy of the files with one line of each surface gone: what a rename or a removal in the code
    // looks like to the check (the code has a line the file doesn't).
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-stable-'));
    try {
      cpSync(STABLE, dir, { recursive: true });
      const drop = (file: string, line: RegExp): string => {
        const text = readFileSync(join(dir, file), 'utf8').split('\n');
        const found = text.find((l) => line.test(l));
        expect(found, `${file} has a line matching ${line}`).toBeDefined();
        writeFileSync(join(dir, file), text.filter((l) => l !== found).join('\n'));
        return found as string;
      };
      const removed = [
        drop('sql.md', /^\| `enqueue` \|/),
        drop('python.md', /^\| `step` \| method \|/),
        drop('cli.md', /^\| `ripresa tasks cancel` \|/),
        drop('observability.md', /^\| `ready\.no_worker` \|/),
      ];
      const r = await inventory(['--check'], dir);
      expect(r.code, r.out).toBe(1);
      for (const line of removed) expect(r.out).toContain(`+ ${line}`);
      for (const surface of ['sql', 'python', 'cli', 'observability']) expect(r.out).toContain(`docs/stable/${surface}.md differs from the code`);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
