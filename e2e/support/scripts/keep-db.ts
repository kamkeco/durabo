// Creates and "drops" one test database the way the db fixture does, so the harness test can check
// what RIPRESA_E2E_KEEP_DB=1 does.

import { createTestDb } from '../../fixtures/db.ts';

const db = await createTestDb();
await db.drop();
