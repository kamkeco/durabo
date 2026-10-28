// Run by scripts/e2e.sh before the suite: fail in one clear line when the test PostgreSQL can't be
// reached, instead of every test failing on its own, and drop stale test databases.
//
//   node support/preflight.ts [--no-cleanup]
//
// Exits 2 when the server is unreachable.

import { checkServer, cleanupStaleDatabases } from '../fixtures/db.ts';

try {
  const { version, url } = await checkServer();
  const dropped = process.argv.includes('--no-cleanup') ? [] : await cleanupStaleDatabases();
  const cleaned = dropped.length === 0 ? '' : `; dropped ${dropped.length} stale test database(s)`;
  console.log(`e2e: PostgreSQL ${version} at ${url}${cleaned}`);
} catch (error) {
  console.error(`e2e: ${(error as Error).message}`);
  process.exit(2);
}
