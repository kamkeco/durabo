// The suite isn't vacuous: deliberately broken runners (runners/broken.ts, the SQL reference runner
// with one defect each) fail the scenarios that the reference runner passes. Each case names the
// scenario that catches the defect and how the failure must read.

import { expect, test } from '../../fixtures/index.ts';
import { compareGolden } from './harness/golden.ts';
import { play } from './harness/play.ts';
import { loadScenarios, type RunnerSpec } from './harness/scenario.ts';

const BROKEN: RunnerSpec = {
  name: 'broken',
  description: 'the SQL reference runner with one defect, named by its argument',
  command: ['node', 'e2e/tests/conformance/runners/broken.ts'],
  reference: false,
};

const cases = [
  { defect: 'no-lease-token', what: 'writes checkpoints without its lease token', scenario: 'lifecycle/two-steps', reads: /with a token no claim returned/ },
  { defect: 'rerun-step', what: 'runs a step again after its checkpoint', scenario: 'recovery/kill-after-checkpoint', reads: /step reserve ran 2 time\(s\), expected 1/ },
  { defect: 'reorder-steps', what: 'reorders steps', scenario: 'lifecycle/two-steps', reads: /t1: checkpoints is/ },
  { defect: 'always-retryable', what: 'reports non-retryable errors as retryable', scenario: 'retries/non-retryable', reads: /is scheduled, not failed/ },
  { defect: 'no-release', what: 'keeps running tasks claimed on shutdown', scenario: 'shutdown/release-running-task', reads: /is running, not ready/ },
  { defect: 'double-body', what: 'invokes a step body twice for one checkpoint', scenario: 'lifecycle/two-steps', reads: /step reserve ran 2 time\(s\), expected 1/ },
  { defect: 'wrong-rejection-type', what: 'refuses values under the wrong error type', scenario: 'codec/integers-out-of-range', reads: /expected a value_profile rejection, got .*authentication_failed/ },
  { defect: 'accept-refused-sleep', what: 'accepts an operation it must refuse', scenario: 'timeouts/sleep-durations', reads: /accepted op 0 of t1 attempt 1, which the scenario says must be refused/ },
  { defect: 'nonzero-stop', what: 'exits with a failure code after a graceful stop', scenario: 'shutdown/idle-worker', reads: /not code 0/ },
  {
    defect: 'sleep-always-over', what: 'replays a stored sleep as over before its wake time', scenario: 'sleep/resumed-before-wake-time',
    reads: /t1: attempts is \["suspended","succeeded"\], expected \["suspended","suspended","succeeded"\]/,
  },
];

for (const c of cases) {
  test(`conformance: the suite fails a runner that ${c.what}`, { timeout: 120_000 }, async ({ db, procs, network, clock }) => {
    const scenario = loadScenarios().find((s) => s.id === c.scenario);
    if (scenario === undefined) throw new Error(`no scenario ${c.scenario}`);
    const result = await play(scenario, { db, procs, network, clock }, { runner: BROKEN, args: [c.defect], awaitTimeoutMs: 10_000 });
    const problems = [...result.problems, ...compareGolden(scenario.id, result.actual, { update: false })].join('\n\n');
    expect(problems).toMatch(c.reads);
  });
}
