// The `sessions` fixture: labelled sessions and advisory-lock gates for forced interleavings. Their
// connections come from db.session(), so the db fixture closes them.

import type { FixtureDefinitions, TestFixtures } from 'e2e';

import { Sessions } from '../support/sessions.ts';
import type { DbFixture } from './db.ts';

export type { BackendState, Gate, Pending, Session, Sessions } from '../support/sessions.ts';

export interface SessionsFixture {
  /** Step-by-step sessions, lock-wait assertions and gates on the test database. */
  sessions: Sessions;
}

export const sessionsFixture: FixtureDefinitions<TestFixtures & DbFixture, SessionsFixture> = {
  sessions: async ({ db }, use) => {
    await use(new Sessions(db));
  },
};
