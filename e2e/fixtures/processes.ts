// The `procs` fixture: launch and control processes; every process group is killed at teardown.

import type { FixtureDefinitions, TestFixtures } from 'e2e';

import { Processes } from '../support/processes.ts';

export type { ExitStatus, LineMatch, LogLine, ManagedProcess, Processes, SpawnOptions } from '../support/processes.ts';

export interface ProcessFixture {
  /** Starts commands as managed process groups, with their output kept for the failure message. */
  procs: Processes;
}

export const processFixture: FixtureDefinitions<TestFixtures, ProcessFixture> = {
  procs: async ({}, use) => {
    const procs = new Processes();
    try {
      await use(procs);
    } finally {
      await procs.killAll();
    }
  },
};
