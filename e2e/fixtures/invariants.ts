// The `invariants` fixture: registered SQL invariants (support/invariant-catalog.ts, the
// specification's catalog) plus the test's own, checked on demand or in the background. At
// teardown a watch still running is stopped, and fails the test if it saw a violation; then the
// test's database is checked against the catalog, less what the test opted out of, saying why
// (invariants.optOut), and a violation fails the test. The fixture comes right after `db` in
// fixtures/index.ts, so that check runs once every other fixture has been torn down.

import type { FixtureDefinitions, TestFixtures } from 'e2e';

import { InvariantChecks } from '../support/invariants.ts';
import type { DbFixture } from './db.ts';

export type { Invariant, InvariantChecks, InvariantReport, InvariantResult, InvariantWatch, OptOut } from '../support/invariants.ts';

export interface InvariantFixture {
  /** Evaluates SQL invariants against the test database, during or after a scenario, and the catalog at teardown. */
  invariants: InvariantChecks;
}

export const invariantFixture: FixtureDefinitions<TestFixtures & DbFixture, InvariantFixture> = {
  invariants: async ({ db }, use) => {
    const invariants = new InvariantChecks(db);
    await use(invariants);
    await invariants.teardown();
  },
};
