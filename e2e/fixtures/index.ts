// Import `test` and `expect` from here in every test file, not from 'e2e' directly, so every test
// gets the Ripresa fixtures.

import { test as base } from 'e2e';

import { createTestDb, type TestDb } from './db.ts';
import { pythonFixture, type PythonProcesses } from './python.ts';

export { expect } from 'e2e';
export type { TestDb } from './db.ts';

export interface RipresaFixtures {
  /** A fresh database with the engine installed, dropped after the test. */
  db: TestDb;
}

export const test = base.extend<RipresaFixtures>({
  db: async ({}, use) => {
    const db = await createTestDb();
    try {
      await use(db);
    } finally {
      await db.drop();
    }
  },
}).extend<{ python: PythonProcesses }>({ python: pythonFixture });
