// Run by scripts/e2e.sh before the suite: fail in one clear line when the test PostgreSQL can't be
// reached, instead of every test failing on its own, and drop stale test databases; and remove the
// scratch servers' directories whose guardian is gone (sweepScratch, support/scratch-guardian.ts).
//
//   node support/preflight.ts [--no-cleanup]
//
// Exits 2 when the server is unreachable.

import { readdirSync, rmSync, statSync } from 'node:fs';
import { join } from 'node:path';

import { checkServer, cleanupStaleDatabases } from '../fixtures/db.ts';
import { LOG_DIR } from './paths.ts';
import { sweepScratch } from './scratch-guardian.ts';

const LOGS_KEPT_MS = 3 * 24 * 60 * 60 * 1000;

/** Removes failure logs (e2e/.e2e/logs/*) older than three days. */
function pruneLogs(): void {
  let entries: string[];
  try {
    entries = readdirSync(LOG_DIR);
  } catch {
    return;
  }
  for (const entry of entries) {
    const path = join(LOG_DIR, entry);
    if (Date.now() - statSync(path).mtimeMs > LOGS_KEPT_MS) rmSync(path, { recursive: true, force: true });
  }
}

try {
  const { version, url, pooler } = await checkServer();
  const cleanup = !process.argv.includes('--no-cleanup');
  if (cleanup) pruneLogs();
  const dropped = cleanup ? await cleanupStaleDatabases() : [];
  // Only directories whose guardian is gone: never a live run's, nor one it can't tell.
  const unknown: string[] = [];
  const swept = cleanup ? await sweepScratch({ unknown: (dir, why) => unknown.push(`${dir} (${why})`) }) : [];
    const cleaned =
    (dropped.length === 0 ? '' : `; dropped ${dropped.length} stale test database(s)`) +
    (swept.length === 0 ? '' : `; removed ${swept.length} orphaned scratch server directory(ies)`) +
    (unknown.length === 0 ? '' : `; left ${unknown.length} scratch directory(ies) whose guardian isn't known to be gone: ${unknown.slice(0, 3).join(', ')}${unknown.length > 3 ? ', ...' : ''}`);
  const through = pooler === undefined ? '' : `; processes under test connect through ${pooler}`;
  console.log(`e2e: PostgreSQL ${version} at ${url}${through}${cleaned}`);
} catch (error) {
  console.error(`e2e: ${(error as Error).message}`);
  process.exit(2);
}
