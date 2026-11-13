// Release gate 4 counts the APIs an SDK ships (epics/STATUS.md, Decisions, 2026-11-13): a scenario
// that needs an API beyond the core (`needs`) is outside the suite of a runner whose SDK doesn't ship
// it (runners.json `ships`), so the suite never asks that runner to play it; a runner that ships it
// reports it in its ready event's `supports`, plays the scenario, and must pass it.

import { expect, test } from '../../fixtures/index.ts';
import { play } from './harness/play.ts';
import { loadRunners, loadScenarios } from './harness/scenario.ts';
import { rejection } from "../../support/wait.ts";

const AGENTS = 'agents/budget-crash-charged';

test("conformance: a runner whose SDK doesn't ship a scenario's API isn't asked to play it", async ({ db, procs, network, clock }) => {
  const scenario = loadScenarios().find((s) => s.id === AGENTS)!;
  for (const name of ['python', 'typescript']) {
    const runner = loadRunners().find((r) => r.name === name)!;
    const before = procs.list().length;
    const error = await rejection(play(scenario, { db, procs, network, clock }, { runner }), `playing ${AGENTS} on ${name}`);
    expect(error.message).toBe(`${AGENTS} needs the agents API, which runner ${name}'s SDK doesn't ship (runners.json): outside its suite, not played`);
    expect(procs.list().length).toBe(before); // no runner process was started
  }
});

test('conformance: a runner that declares an API it ships plays its scenarios, and fails one its SDK can\'t pass', { timeout: 150_000 }, async ({ db, procs, network, clock }) => {
  const scenario = loadScenarios().find((s) => s.id === AGENTS)!;
  // The reference runner ships the agent API and passes the scenario.
  const sql = loadRunners().find((r) => r.reference)!;
  expect((await play(scenario, { db, procs, network, clock }, { runner: sql })).problems).toEqual([]);
  // Python's SDK, declared as shipping it (it doesn't until 1.1): the suite plays the scenario, and its
  // runner, which reports no agents in supports, fails it at the start.
  const python = loadRunners().find((r) => r.name === 'python')!;
  const claimed = { ...python, name: 'python-claims-agents', ships: ['agents'], ships_later: {} };
  const problems = (await play(scenario, { db, procs, network, clock }, { runner: claimed })).problems.join('\n\n');
  expect(problems).toMatch(/runner python-claims-agents ships the agents API \(runners\.json\), but its ready event doesn't report it in supports/);
});
