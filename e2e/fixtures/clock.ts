// The `clock` fixture: virtual time through ripresa.fake_now. Nothing happens until the test sets it.

import type { FixtureDefinitions, TestFixtures } from 'e2e';

import { VirtualClock } from '../support/clock.ts';
import type { DbFixture } from './db.ts';

export type { Instant, VirtualClock } from '../support/clock.ts';

export interface ClockFixture {
  /** One virtual instant for the test, applied to attached sessions, processes and the database default. */
  clock: VirtualClock;
}

export const clockFixture: FixtureDefinitions<TestFixtures & DbFixture, ClockFixture> = {
  clock: async ({ db }, use) => {
    await use(new VirtualClock(db));
  },
};
