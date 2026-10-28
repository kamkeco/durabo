// The `invariants` fixture: registered SQL invariants (support/invariant-catalog.ts) plus the
// test's own, checked on demand or in the background. A watch still running at teardown is
// stopped there, and fails the test if it saw a violation.

import type { FixtureDefinitions, TestFixtures } from 'e2e';

import { InvariantChecks } from '../support/invariants.ts';
import type { DbFixture } from './db.ts';

export type { Invariant, InvariantChecks, InvariantReport, InvariantResult, InvariantWatch } from '../support/invariants.ts';

export interface InvariantFixture {
  /** Evaluates SQL invariants against the test database, during or after a scenario. */
  invariants: InvariantChecks;
}

export const invariantFixture: FixtureDefinitions<TestFixtures & DbFixture, InvariantFixture> = {
  invariants: async ({ db }, use) => {
    const invariants = new InvariantChecks(db);
    try {
      await use(invariants);
    } finally {
      await invariants.dispose();
    }
  },
};
