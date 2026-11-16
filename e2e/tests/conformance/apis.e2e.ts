// Release gate 4 counts the APIs an SDK ships (epics/STATUS.md, Decisions, 2026-11-13): a scenario
// that needs an API beyond the core (`needs`) is outside the suite of a runner whose SDK doesn't ship
// it (runners.json `ships`), so the suite never asks that runner to play it; a runner that ships it
// reports it in its ready event's `supports`, plays the scenario, and must pass it.

import { expect, test } from '../../fixtures/index.ts';
import { play } from './harness/play.ts';
import { API_NAMES, loadRunners, loadScenarios, plays, SESSION_APIS, unroutedApis } from './harness/scenario.ts';
import { rejection } from "../../support/wait.ts";

const AGENTS = 'agents/budget-crash-charged';
const WAKE_UPS = 'notify/lost-wake-up';

// The same rule for the route (S5's pooled run, CI's pgbouncer job): E07's listener needs a session of
// its own, which a transaction pooler doesn't keep (core contract, "Poll-only mode"), so behind one
// the scenario needing it is outside every runner's suite, the reference runner's too, and no runner
// is asked to play it; directly, every runner whose SDK ships the listener plays it.
test('conformance: behind a transaction pooler, a scenario needing a session of its own is outside every runner\'s suite', async ({ db, procs, network, clock }) => {
  const scenario = loadScenarios().find((s) => s.id === WAKE_UPS)!;
  expect(scenario.needs).toEqual(['wake_ups']);
  expect(SESSION_APIS.filter((api) => !API_NAMES.includes(api))).toEqual([]);
  expect([unroutedApis(scenario, 'transaction_pooler'), unroutedApis(scenario, 'direct')]).toEqual([['wake_ups'], []]);
  const runners = loadRunners();
  expect(runners.filter((r) => plays(r, scenario, 'direct')).map((r) => r.name).sort()).toEqual(['python', 'sql']);
  expect(runners.filter((r) => plays(r, scenario, 'transaction_pooler')).map((r) => r.name)).toEqual([]);
  // A scenario needing no session API is played on either route (the agents one, by the reference runner).
  const agents = loadScenarios().find((s) => s.id === AGENTS)!;
  const sql = runners.find((r) => r.reference)!;
  expect([plays(sql, agents, 'direct'), plays(sql, agents, 'transaction_pooler')]).toEqual([true, true]);
  for (const runner of runners.filter((r) => r.name !== 'typescript')) {
    const before = procs.list().length;
    const error = await rejection(play(scenario, { db, procs, network, clock }, { runner, route: 'transaction_pooler' }), `playing ${WAKE_UPS} on ${runner.name} behind a pooler`);
    expect(error.message).toBe(`${WAKE_UPS} needs the wake_ups API, which needs a session of its own, and this run reaches the server through a transaction pooler (core contract, "Poll-only mode"): outside runner ${runner.name}'s suite here, not played`);
    expect(procs.list().length).toBe(before); // no runner process was started
  }
});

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
