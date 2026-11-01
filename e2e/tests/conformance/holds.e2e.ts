// Round 10, item 2: a kill point's hold ends as the SDK testing observer's does (runner-protocol.md,
// "Kill points"): once the cancellation reaches the worker, a runner held at after_checkpoint goes on
// with its stop handling, the reference runner and the stand-ins included. Round 8's
// cancel/forced-one-lease-after-request relied on the hold outliving the cancellation: tick forced a
// cancellation the held runner had heard of but never acknowledged, which Python's boundary() showed
// wrong in round 9. Every runner passed it at 37ff8b0; scenarios now hold the renewal instead.

import { existsSync } from 'node:fs';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { type JsonObject, parseJson } from './harness/json.ts';
import { play } from './harness/play.ts';
import { CATALOG_OPT_OUTS, loadRunners, loadScenarios, ROOT } from './harness/scenario.ts';

/**
 * A scenario that relies on the hold outliving the cancellation, as round 8's did: the runner held at
 * after_checkpoint, the cancellation requested, and cancel/forced-one-lease-after-request's
 * expectations (tick forcing it, cancel_enforced). The suite waits for the attempt's end instead of
 * moving the clock, so nothing races: a runner whose hold ends with the cancellation acknowledges it
 * once its next renewal tells it (within a third of the lease), and nothing is left to force; a
 * runner whose hold outlives it (every runner at 37ff8b0) never ends the attempt, and the wait fails.
 */
const HELD_THROUGH_THE_CANCELLATION = parseJson(JSON.stringify([
  { do: 'start', runner: 'A' },
  { do: 'enqueue', task: 't1' },
  { do: 'await_kill_point', runner: 'A', task: 't1', point: 'after_checkpoint', op: 0 },
  { do: 'cancel', task: 't1', via: 'suite', expect: 'cancel_requested' },
  { do: 'await_handler', runner: 'A', task: 't1', attempt: 1, outcome: 'cancelled', timeout_ms: 30000 },
  { do: 'await_state', task: 't1', state: 'cancelled' },
])) as JsonObject[];

for (const runner of loadRunners().filter((r) => r.requires === undefined || existsSync(join(ROOT, r.requires)))) {
  test(`conformance: a scenario that relies on a kill point's hold outliving the cancellation fails on the ${runner.name} runner (round 10, item 2)`, { timeout: 150_000 }, async ({ db, procs, network, clock, invariants }) => {
    const scenario = loadScenarios().find((s) => s.id === 'cancel/forced-one-lease-after-request')!;
    const out = CATALOG_OPT_OUTS[scenario.id];
    if (out !== undefined) invariants.optOut(out.why, out.ids);
    const result = await play({ ...scenario, script: HELD_THROUGH_THE_CANCELLATION }, { db, procs, network, clock }, { runner });
    // The runner acknowledged the cancellation while the suite held its kill point: nothing was
    // forced, and that is all that differs from what the scenario relies on.
    expect(result.problems).toEqual(['t1: error.type is missing, expected "cancel_enforced"']);
  });
}
