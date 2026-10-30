// Import `test` and `expect` from here in every test file, not from 'e2e' directly, so every test
// gets the Ripresa fixtures. e2e/README.md shows how to use each one.
//
// Every fixture is set up for every test (the framework's fixtures aren't lazy), so each one is
// cheap until used. A fixture sees only the fixtures above it; teardown runs bottom-up, so
// processes are killed first and the database is dropped last. To add a fixture, write
// fixtures/<name>.ts exporting its definitions and its type, and add one line to the chain.

import { test as base } from 'e2e';

import { withFailureEvidence } from '../support/evidence.ts';
import { type ClockFixture, clockFixture } from './clock.ts';
import { type DbFixture, dbFixture } from './db.ts';
import { type LedgerFixture, ledgerFixture } from './fx.ts';
import { type InvariantFixture, invariantFixture } from './invariants.ts';
import { type NetworkFixture, networkFixture } from './network.ts';
import { type ProcessFixture, processFixture } from './processes.ts';
import { type PythonFixture, pythonFixture } from './python.ts';
import { type SessionsFixture, sessionsFixture } from './sessions.ts';
import { type TypeScriptFixture, typescriptFixture } from './typescript.ts';

export { expect } from 'e2e';
export type { QueryOptions, TestDb } from './db.ts';
export type { Instant, VirtualClock } from './clock.ts';
export type { FxEntry, Ledger } from './fx.ts';
export type { Invariant, InvariantChecks, InvariantReport, OptOut } from './invariants.ts';
export type { FaultProxy, Network, ProxyMode } from './network.ts';
export type { ExitStatus, ManagedProcess, Processes } from './processes.ts';
export type { BackendState, Gate, Pending, Session, Sessions } from './sessions.ts';

const fixtures = base
  .extend<DbFixture>(dbFixture) // db: a fresh database with the engine installed
  // invariants: SQL invariants, now or in the background, and the spec's catalog at teardown, which
  // runs once every fixture below is torn down: processes stopped, sessions closed
  .extend<InvariantFixture>(invariantFixture)
  .extend<NetworkFixture>(networkFixture) // network: fault proxies in front of PostgreSQL
  .extend<ClockFixture>(clockFixture) // clock: virtual time through ripresa.fake_now
  .extend<SessionsFixture>(sessionsFixture) // sessions: step-by-step sessions, lock waits, gates
  .extend<LedgerFixture>(ledgerFixture) // fx: the side-effect ledger
  .extend<ProcessFixture>(processFixture) // procs: managed process groups
  .extend<PythonFixture>(pythonFixture) // python: Python SDK workers and scripts, run through procs
  .extend<TypeScriptFixture>(typescriptFixture); // typescript: TypeScript SDK workers and scripts

export type RipresaFixtures = DbFixture &
  NetworkFixture &
  ClockFixture &
  SessionsFixture &
  LedgerFixture &
  InvariantFixture &
  ProcessFixture &
  PythonFixture &
  TypeScriptFixture;

/** A failing test's error carries what the fixtures saw: process logs, proxy modes, lock waits. */
export const test = withFailureEvidence(fixtures);
