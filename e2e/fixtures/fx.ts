// The `fx` fixture: the side-effect ledger, an fx table created in the test database before the
// test starts.

import type { FixtureDefinitions, TestFixtures } from 'e2e';

import { Ledger } from '../support/ledger.ts';
import type { DbFixture } from './db.ts';

export type { FxEntry, FxFilter, Ledger, RecordOptions } from '../support/ledger.ts';

export interface LedgerFixture {
  /** Records external side effects from any process and asserts exactly-once or at-least-once. */
  fx: Ledger;
}

export const ledgerFixture: FixtureDefinitions<TestFixtures & DbFixture, LedgerFixture> = {
  fx: async ({ db }, use) => {
    const fx = new Ledger(db);
    await fx.install();
    await use(fx);
  },
};
