// Mutation controls (review B1 to B4): an SDK runner with one defect patched into its process, never
// into the SDK's files, must fail the scenario that exists to catch it, judged exactly as
// scenarios.e2e.ts judges the unpatched runner (its known entries applied). Each control first
// checks that its mutation was applied: a missing anchor fails the control instead of passing it.
//
// TypeScript: a Node load hook (mutants/typescript.mjs). Python: monkeypatching in the runner's own
// process (e2e/workers/python/conformance_mutants.py). Both are switched on by
// RIPRESA_CONFORMANCE_MUTANT.

import { existsSync } from 'node:fs';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { judge } from './harness/known.ts';
import { play } from './harness/play.ts';
import { CATALOG_OPT_OUTS, loadRunners, loadScenarios, ROOT, type RunnerSpec } from './harness/scenario.ts';

interface Control {
  runner: string;
  mode: string;
  review: string;
  what: string;
  scenario: string;
  reads: RegExp;
  /** The SDK has no API for the defect yet: the control is listed, and skipped with this reason. */
  pending?: string;
}

const CONTROLS: Control[] = [
  {
    runner: 'typescript', mode: 'known-double', review: 'B2', scenario: 'codec/size-bound',
    what: 'completes a task a second time, in a scenario with a known discrepancy',
    // The runner is told the attempt ended either by its own first complete or by its renewer's next
    // renew, whichever answer comes first; both catch the second complete (int/round s2-e11 on 16:
    // renew first).
    reads: /complete sent for t-at@1 after the runner was told the attempt had ended \((complete answered "ok"|renew answered lost)\)/,
  },
  // B1: the SDK logs each payload, in the message and as a structured field. Astra's scenario, whose
  // payload carries no marker (the field equals it), and the one that seeds every value.
  ...['lifecycle/two-steps', 'codec/values-stay-out-of-logs'].map((scenario) => ({
    runner: 'typescript', mode: 'sdk-log', review: 'B1', scenario, what: `logs every payload, in ${scenario}`,
    reads: /runner A's SDK logged .*(the value \{"order":42\} as a field|the leak marker \(.*s3cr3t-4242).*contract section 6, item 18/,
  })),
  // B3: the SDK's lost-lease guard no longer throws. The adversarial handlers' late calls then reach
  // the body and the wire more than 1 s after the SDK was told, which the audit fails (TS-4).
  {
    runner: 'typescript', mode: 'sdk-fence', review: 'B3', scenario: 'fencing/keeps-going-after-lost-lease', what: 'goes on with operations after it was told its lease is lost',
    reads: /(put_checkpoint|sleep|complete|fail) sent for t-(return|raise)@1 after the runner was told the attempt had ended \(renew answered lost\), \d+ ms after it was told, past the 1000 ms grace/,
  },
  {
    runner: 'typescript', mode: 'sdk-fence', review: 'B3', scenario: 'fencing/keeps-going-with-e06-calls', what: "goes on with E06's operations after it was told its lease is lost",
    reads: /(spawn|send|receive|wait_tasks|continue_as_new) sent for t1@1 after the runner was told the attempt had ended \(renew answered lost\)/,
  },
  // B4: a replayed step failure raised as another error than the one recorded. Astra's scenario,
  // and the one with both a retryable and a non-retryable class.
  {
    runner: 'typescript', mode: 'sdk-error-replay', review: 'B4', scenario: 'retries/caught-step-failure', what: 'replays a caught step failure as another error',
    reads: /t1: attempt 2's catch at op 0 \(lookup\) received \{"message":"wrong replayed error","retryable":true,"type":"Error"\}, expected \{"message":"no such customer","retryable":true,"type":"NotFound"\}/,
  },
  {
    runner: 'typescript', mode: 'sdk-error-replay', review: 'B4', scenario: 'replay/caught-error-rebuilt', what: 'replays a caught step failure as another error, retryable or not',
    reads: /t1: attempt 2's catch at op 1 \(charge\) received \{"message":"wrong replayed error","retryable":true,"type":"Error"\}, expected \{"message":"card declined","retryable":false,"type":"Declined"\}/,
  },
  // The replay's kind and name check gone: a renamed step replays another's checkpoint and completes.
  { runner: 'typescript', mode: 'sdk-replay', review: 'B1-B4 audit', scenario: 'replay/renamed-step-quarantines', what: "replays a renamed step from another step's checkpoint", reads: /t1: state is "succeeded", expected "quarantined"/ },
  // Item 7: the same controls on the Python SDK, patched by monkeypatching in the runner's process
  // (e2e/workers/python/conformance_mutants.py).
  {
    runner: 'python', mode: 'sdk-fence', review: 'B3', scenario: 'fencing/keeps-going-after-lost-lease', what: 'goes on with operations after it was told its lease is lost',
    reads: /(put_checkpoint|sleep|complete|fail) sent for t-(return|raise)@1 after the runner was told the attempt had ended \(renew answered lost\), \d+ ms after it was told, past the 1000 ms grace|t-(return|raise): step late ran 1 time\(s\), expected 0/,
  },
  { runner: 'python', mode: 'sdk-replay', review: 'B1-B4 audit', scenario: 'replay/renamed-step-quarantines', what: "replays a renamed step from another step's checkpoint", reads: /t1: state is "succeeded", expected "quarantined"/ },
  {
    runner: 'python', mode: 'sdk-error-replay', review: 'B4', scenario: 'retries/caught-step-failure', what: 'replays a caught step failure as another exception',
    reads: /t1: attempt 2's catch at op 0 \(lookup\) received \{"message":"wrong replayed error","retryable":true,"type":"Exception"\}, expected \{"message":"no such customer","retryable":true,"type":"NotFound"\}/,
  },
  {
    runner: 'python', mode: 'sdk-error-replay', review: 'B4', scenario: 'replay/caught-error-rebuilt', what: 'replays a caught step failure as another exception, retryable or not',
    reads: /t1: attempt 2's catch at op 1 \(charge\) received \{"message":"wrong replayed error","retryable":true,"type":"Exception"\}, expected \{"message":"card declined","retryable":false,"type":"Declined"\}/,
  },
  ...['lifecycle/two-steps', 'codec/values-stay-out-of-logs'].map((scenario) => ({
    runner: 'python', mode: 'sdk-log', review: 'B1', scenario, what: `logs every payload, in ${scenario}`,
    reads: /runner A's SDK logged .*(the value \{"order":42\} as a field|the leak marker \(.*s3cr3t-4242).*contract section 6, item 18/,
  })),
  // Round 9, item 5: a run-blind idempotency key (contract section 6, item 20), in run 2.
  {
    runner: 'typescript', mode: 'sdk-key-run', review: 'round 9 item 5', scenario: 'replay/idempotency-keys', what: 'hands out idempotency keys without the run',
    reads: /t1: checkpoints is \[.*"\{task\}:0:charge".*\], expected \[.*"\{task\}:r2:0:charge"/,
  },
  // Round 8's B1: scalars alone, in both SDKs. Astra's mutant (the payload's order, 42, in the
  // message's text and as the field payload_order), a short string a step returns ("12A", as the
  // field seat), and a sentinel number in a message's plain text, nameless and with no field.
  ...['typescript', 'python'].flatMap((runner) => [
    {
      runner, mode: 'sdk-log-scalar', review: 'round 8 B1', scenario: 'lifecycle/two-steps', what: "logs the payload's number alone, in the message and as a field of another name",
      reads: /runner A's SDK logged the value order=42 as the field payload_order, the value payload=42 in its message \(warn(ing)? "RV numeric payload 42"\).*contract section 6, item 18/,
    },
    {
      runner, mode: 'sdk-log-leaf', review: 'round 8 B1', scenario: 'lifecycle/two-steps', what: 'logs a short string a step returned, as a field',
      reads: /runner A's SDK logged the value seat="12A" as the field seat \(info "step stored"\).*contract section 6, item 18/,
    },
    {
      runner, mode: 'sdk-log-number', review: 'round 8 B1', scenario: 'codec/values-stay-out-of-logs', what: "logs the payload's number in a message's plain text",
      reads: /runner A's SDK logged the value 4242424242 in its message \(warn(ing)? "started with 4242424242"\).*contract section 6, item 18/,
    },
  ]),
  // Round 10's B1: a transactional step's value, each scalar leaf under an unrelated name (Astra's
  // round 9 wrapper), and the durations a handler hands its durable calls, each failing a
  // values-stay-out scenario by its sentinels alone. TypeScript has no transactional step yet.
  {
    runner: 'python', mode: 'sdk-log-transaction', review: 'round 10 B1', scenario: 'transactions/values-stay-out-of-logs', what: "logs each scalar of a transactional step's value under an unrelated name",
    reads: /runner A's SDK logged the value 4242420090 as the field unrelated, (the value 4242420090 as the field args, )?the value 4242420090 in its message \(warning "RV transaction scalar 4242420090"\).*contract section 6, item 18/,
  },
  {
    runner: 'typescript', mode: 'sdk-log-transaction', review: 'round 10 B1', scenario: 'transactions/values-stay-out-of-logs', what: "logs each scalar of a transactional step's value under an unrelated name",
    reads: /SDK logged/, pending: "main's TypeScript SDK has no ctx.transaction (E08, TypeScript round 10's, paused until 1.1)",
  },
  {
    runner: 'python', mode: 'sdk-log-duration', review: 'round 10 B1', scenario: 'transactions/values-stay-out-of-logs', what: "logs a sleep's duration under an unrelated name",
    reads: /runner A's SDK logged the value 424242000 in its message, the value 424242000 in the field unrelated.*\(warning "RV duration sleep 4 days, 21:50:42"\).*contract section 6, item 18/,
  },
  {
    runner: 'typescript', mode: 'sdk-log-duration', review: 'round 10 B1', scenario: 'waits/values-stay-out-of-logs', what: "logs a sleep's duration, a receive's and a wait's timeout and a new run's delay under an unrelated name",
    reads: new RegExp(['sleep 424242000', 'receive 4242420000', 'wait 4242420000', 'continue_as_new 1424242000']
      .map((d) => `(?=[\\s\\S]*runner A's SDK logged the value ${d.split(' ')[1]} as the field unrelated, the value ${d.split(' ')[1]} in its message \\(warn "RV duration ${d}"\\))`).join('')),
  },
];

/** The runner with its mutation switched on: TypeScript's through the load hook, Python's through its own switch. */
function mutated(spec: RunnerSpec, mode: string): RunnerSpec {
  const env = { ...spec.env, RIPRESA_CONFORMANCE_MUTANT: mode };
  if (spec.name !== 'typescript') return { ...spec, name: `${spec.name}-mutant`, env };
  const [node, ...rest] = spec.command;
  return { ...spec, name: 'typescript-mutant', env, command: [node!, '--import=./e2e/tests/conformance/mutants/typescript.mjs', ...rest] };
}

const runners = new Map(loadRunners().filter((r) => r.requires === undefined || existsSync(join(ROOT, r.requires))).map((r) => [r.name, r]));

// The other half of B2: an entry whose discrepancy is gone fails. The reference runner, which has
// none, judged with the TypeScript runner's entries for codec/size-bound, as a fixed SDK would be.
const sizeBound = (runners.get('typescript')?.known ?? []).filter((k) => k.scenario === 'codec/size-bound');
if (sizeBound.length > 0) {
  test('conformance: a known entry fails once its discrepancy is gone (B2, the reference runner under TS-2)', { timeout: 150_000 }, async ({ db, procs, network, clock }) => {
    const scenario = loadScenarios().find((s) => s.id === 'codec/size-bound')!;
    const result = await play(scenario, { db, procs, network, clock }, { runner: runners.get('sql')! });
    expect(result.problems).toEqual([]);
    const problems = judge(scenario, result, sizeBound, { update: false }).join('\n\n');
    expect(problems).toMatch(/TS-2 doesn't show as conformance\/runners.json describes it: t-step-over's error is \{"type":"value_profile"\}, not \{"type":"NonRetryableError"\}/);
  });
}

for (const c of CONTROLS) {
  const spec = runners.get(c.runner);
  if (spec === undefined) continue; // the SDK isn't installed here
  test(`conformance: the suite fails the ${c.runner} SDK mutated so it ${c.what} (${c.review}, ${c.mode})`, { timeout: 150_000 }, async ({ db, procs, network, clock, invariants }) => {
    test.skip(c.pending !== undefined, `pending: ${String(c.pending)}`);
    const scenario = loadScenarios().find((s) => s.id === c.scenario);
    if (scenario === undefined) throw new Error(`no scenario ${c.scenario}`);
    const out = CATALOG_OPT_OUTS[scenario.id];
    if (out !== undefined) invariants.optOut(out.why, out.ids);
    const result = await play(scenario, { db, procs, network, clock }, { runner: mutated(spec, c.mode) });
    const output = [...result.output.values()].join('\n');
    expect(output, `the ${c.mode} mutation must be applied, or the control proves nothing`).toContain(`conformance mutant ${c.mode}: applied to`);
    const problems = judge(scenario, result, (spec.known ?? []).filter((k) => k.scenario === scenario.id), { update: false });
    expect(problems.join('\n\n')).toMatch(c.reads);
  });
}
