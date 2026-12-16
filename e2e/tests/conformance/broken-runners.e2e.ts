// The suite isn't vacuous: deliberately broken runners (runners/broken.ts, the SQL reference runner
// with one defect each) fail the scenarios that the reference runner passes. Each case names the
// scenario that catches the defect and how the failure must read.

import { expect, test } from '../../fixtures/index.ts';
import { compareGolden } from './harness/golden.ts';
import { type JsonObject, Num } from './harness/json.ts';
import { play } from './harness/play.ts';
import { CATALOG_OPT_OUTS, currentRoute, loadRunners, loadScenarios, type RunnerSpec, unavailable, unroutedApis } from './harness/scenario.ts';

const BROKEN: RunnerSpec = {
  name: 'broken',
  description: 'the SQL reference runner with one defect, named by its argument',
  command: ['node', 'e2e/tests/conformance/runners/broken.ts'],
  reference: false,
  ships: ['agents', 'wake_ups'], // the SQL reference runner's
};
/**
 * The TypeScript SDK's runner, misconfigured by its argument (CONFIG_DEFECTS in its conformance.ts):
 * an SDK counterpart of a SQL broken runner, where the SDK's own options give the same defect (item 9).
 */
const TYPESCRIPT = loadRunners().find((r) => r.name === 'typescript');
const MISCONFIGURED: RunnerSpec | undefined = TYPESCRIPT === undefined || unavailable(TYPESCRIPT) !== undefined
  ? undefined
  : { ...TYPESCRIPT, name: 'typescript-misconfigured', known: [] };

// Every wait gets the scenarios' own 30 s on the wall clock, room for a loaded machine (the review
// saw rerun-step miss a 10 s one). A case marked `timesOut` fails on a wait for something the broken
// runner never does, which a longer deadline wouldn't change: its waits take 10 s at most, the
// scenario's own longer ones (60 s for a cancellation a renewal delivers) included.
// A case marked `corrupts` leaves rows the specification's catalog flags, by its defect: those
// invariants are opted out of at teardown (its scenario's own opt-outs apply too).
const cases: Array<{ defect: string; what: string; scenario: string; reads?: RegExp; passes?: true; timesOut?: true; corrupts?: string[]; runner?: RunnerSpec }> = [
  { defect: 'no-lease-token', what: 'writes checkpoints without its lease token', scenario: 'lifecycle/two-steps', reads: /with a token no claim returned/ },
  { defect: 'rerun-step', what: 'runs a step again after its checkpoint', scenario: 'recovery/kill-after-checkpoint', reads: /step reserve ran 2 time\(s\), expected 1/ },
  { defect: 'reorder-steps', what: 'reorders steps', scenario: 'lifecycle/two-steps', reads: /t1: checkpoints is/ },
  { defect: 'always-retryable', what: 'reports non-retryable errors as retryable', scenario: 'retries/non-retryable', reads: /is scheduled, not failed/, timesOut: true },
  { defect: 'no-safety-poll', what: 'waits for a wake-up notification alone, with no safety poll (T26)', scenario: 'notify/lost-wake-up', reads: /is ready, not succeeded/, timesOut: true },
  { defect: 'no-release', what: 'keeps running tasks claimed on shutdown', scenario: 'shutdown/release-running-task', reads: /is running, not ready/, timesOut: true },
  { defect: 'double-complete', what: 'completes an attempt twice', scenario: 'lifecycle/two-steps', reads: /complete sent for t1@1 after the runner was told the attempt had ended/ },
  {
    defect: 'late-double-complete', what: 'completes an attempt again a second after the task succeeded', scenario: 'lifecycle/two-steps',
    reads: /complete sent for t1@1 after the runner was told the attempt had ended/,
  },
  {
    defect: 'complete-after-done', what: 'completes an attempt again a second after it reported handler_done', scenario: 'lifecycle/two-steps',
    reads: /complete sent for t1@1 \d+ ms after the runner reported handler_done for it/,
  },
  { defect: 'no-handler-done', what: 'never reports that an attempt ended', scenario: 'lifecycle/two-steps', reads: /runner A never reported handler_done for t1 attempt 1/, timesOut: true },
  { defect: 'stale-checkpoint', what: 'writes 1.2 s after it was told lease_lost', scenario: 'fencing/paused-past-lease', reads: /put_checkpoint sent for t1@1 after the runner was told the attempt had ended \(\w+ answered "lease_lost"\), \d+ ms after it was told, past the 1000 ms grace/ },
  { defect: 'unfenced-renew', what: 'renews leases without the fence', scenario: 'cancel/running-acknowledged', reads: /the runner sent SQL outside durabo_v1: update durabo.leases/ },
  { defect: 'leaky-nondeterminism', what: 'puts checkpoint values in its nondeterminism diagnostic', scenario: 'replay/renamed-step-quarantines', reads: /nondeterminism diagnostic carries a checkpoint value \(s3cr3t-marker\)/ },
  {
    defect: 'leaky-unreplayed', what: "quotes an unreplayed operation's value in its nondeterminism diagnostic", scenario: 'replay/unreplayed-checkpoint-quarantines',
    reads: /nondeterminism diagnostic carries a checkpoint value \(s3cr3t-reserve\)/,
  },
  {
    defect: 'leaky-undecodable', what: 'quotes a stored value it read in its undecodable_checkpoint diagnostic', scenario: 'codec/malformed-stored-values',
    reads: /quarantine for t-cp@2: the undecodable_checkpoint diagnostic carries a seeded value \(s3cr3t-cp/,
  },
  { defect: 'disagreeing-retryable', what: 'sends an error whose retryable contradicts the fail call', scenario: 'retries/non-retryable', reads: /the error says retryable true, the call says false/ },
  { defect: 'explicit-retryable', what: '(control) repeats the retry decision inside the error', scenario: 'retries/non-retryable', passes: true },
  { defect: 'double-body-hidden', what: 'invokes a step body twice for one checkpoint', scenario: 'lifecycle/two-steps', reads: /step reserve ran 2 time\(s\), expected 1/ },
  { defect: 'double-body-reported', what: 'invokes a step body twice and reports one more effect', scenario: 'lifecycle/two-steps', reads: /step reserve ran 3 time\(s\), expected 1/ },
  { defect: 'status-only-sleep', what: "(control) reads only a sleep's status", scenario: 'sleep/durable-sleep', passes: true },
  { defect: 'wrong-rejection-type', what: 'refuses values under the wrong error type', scenario: 'codec/integers-out-of-range', reads: /expected a value_profile rejection, got .*authentication_failed/ },
  { defect: 'accept-invalid-sleep', what: 'accepts an operation it must refuse', scenario: 'timeouts/sleep-durations', reads: /accepted op 0 of t1 attempt 1, which the scenario says must be refused/ },
  { defect: 'nonzero-stop', what: 'exits with a failure code after a graceful stop', scenario: 'shutdown/idle-worker', reads: /not code 0/ },
  { defect: 'millisecond-timestamps', what: 'drops the microseconds of timestamps inside values', scenario: 'codec/timestamp-values', reads: /t1: payload is .*00\.123000Z","2030-01-01T00:00:00\.000000Z"/ },
  {
    defect: 'elapsed-ends-attempt', what: 'ends the attempt when a repeated sleep is answered elapsed', scenario: 'sleep/wake-time-passes-during-replay',
    reads: /task t1 is running, not succeeded/, timesOut: true,
  },
  { defect: 'ignore-renew-lost', what: 'runs on after a renewal said its lease was lost', scenario: 'fencing/stale-renewal', reads: /no handler of t1 ending lease_lost/, timesOut: true },
  {
    defect: 'stale-checkpoint', what: 'writes 1.2 s after a renewal said its lease was lost', scenario: 'fencing/stale-renewal',
    reads: /put_checkpoint sent for t1@1 after the runner was told the attempt had ended \(renew answered lost\), \d+ ms after it was told, past the 1000 ms grace/,
  },
  // TS-4 (STATUS): a call the fence refused within 1 s after the loss was told is a race, not a defect.
  { defect: 'racing-checkpoint', what: '(control) writes once more right after a renewal said its lease was lost, which the fence refuses (TS-4)', scenario: 'fencing/stale-renewal', passes: true },
  { defect: 'racing-checkpoint', what: '(control) writes once more right after a call was answered lease_lost, which the fence refuses (TS-4)', scenario: 'fencing/paused-past-lease', passes: true },
  { defect: 'no-local-deadline', what: 'lets a hanging renewal keep its handler running', scenario: 'fencing/renewal-hangs', reads: /no handler of t1 ending lease_lost/, timesOut: true },
  { defect: 'completion-ordered-seq', what: 'numbers concurrent steps in the order they finish', scenario: 'replay/parallel-steps', reads: /t1: checkpoints is/ },
  { defect: 'decode-unsafe-number', what: 'decodes stored numbers through doubles', scenario: 'codec/malformed-stored-values', reads: /t-big: state is "failed", expected "quarantined"/ },
  { defect: 'decode-unsafe-payload', what: 'decodes claimed payloads through doubles', scenario: 'codec/malformed-stored-values', reads: /t-frac: state is "succeeded", expected "quarantined"/ },
  { defect: 'own-connection-enqueue', what: "enqueues outside its caller's transaction", scenario: 'enqueue/caller-transaction-rolled-back', reads: /enqueue t2: created is false, expected true/ },
  { defect: 'ignore-exists', what: 'keeps its own step value when another write won', scenario: 'fencing/first-write-wins', reads: /t1: result is/ },
  { defect: 'drop-returned-on-failure', what: "drops a returned step's checkpoint when a sibling's failure ends the attempt", scenario: 'replay/completed-step-kept', reads: /t1: step reserve ran 2 time\(s\), expected 1/ },
  { defect: 'no-step-timeout', what: 'ignores step timeouts', scenario: 'timeouts/step-timeout', reads: /task t-caught is running, not succeeded/, timesOut: true },
  { defect: 'serial-worker', what: 'runs one handler at a time whatever its concurrency', scenario: 'lifecycle/concurrent-tasks', reads: /no kill point after_claim of t2/, timesOut: true },
  { defect: 'ignore-cancel', what: 'ignores a cancellation a renewal reports', scenario: 'cancel/running-acknowledged', reads: /task t1 is running, not cancelled/, timesOut: true },
  {
    defect: 'sleep-always-over', what: 'replays a stored sleep as over before its wake time', scenario: 'sleep/resumed-before-wake-time',
    reads: /t1: attempts is \["suspended","succeeded"\], expected \["suspended","suspended","succeeded"\]/,
    corrupts: ['I4'], // it completes before the sleep's wake time, which I4's check 3 flags too
  },
  { defect: 'half-size-limit', what: 'refuses payloads the engine accepts', scenario: 'codec/size-bound', reads: /enqueue t-at: \{"event":"rejected"/ },
  // E06 (T8, T9, T10): one per new guarantee.
  { defect: 'double-receive', what: 'consumes a message twice', scenario: 'waits/receive-from-mailbox', reads: /t1: result is .*"second":\{"outcome":"value","value":\{"n":1\}\}/ },
  {
    defect: 'all-as-first', what: 'resumes a parent before its last child finishes', scenario: 'waits/children-all-with-failure',
    // The parent finishes on its first child; whichever step the script is at sees it: t1 already
    // succeeded, or c2 cancelled by the parent's cascade before it could fail (a loaded machine).
    reads: /task t1 is succeeded, not waiting|task t1\/c2 is cancelled, not failed/, timesOut: true,
  },
  {
    defect: 'cancelled-child-result', what: "lets a cancelled child's result reach the parent", scenario: 'waits/children-all-with-failure',
    reads: /t1: result is .*\{"result":\{"amount":30\}|t1: result is .*\{"result":null,"state":"succeeded"\}/,
  },
  // E06's SDK rules 3 and 7 (review 5 S2): a runner without one of a replayed wait's checks takes
  // the record it should refuse and completes.
  ...([
    ['timeout', 'replays a recorded timeout for a receive made without one', 'waits/replay-timeout-without-one'],
    ['mode', 'replays a child wait recorded for another mode', 'waits/replay-mode-changed'],
    ['count', 'replays a wait for all children recorded for another number of them', 'waits/replay-count-changed'],
    ['index', 'replays a wait for the first child whose recorded winner is beyond the children passed', 'waits/replay-index-out-of-range'],
    ['child', 'replays a child wait whose recorded rows name other children at their positions', 'waits/replay-child-moved'],
    ['rows', "presents a child wait's rows when one is missing", 'waits/replay-result-row-missing'],
  ] as const).map(([check, what, scenario]) => ({ defect: `no-wait-${check}-check`, what, scenario, reads: /t1: state is "succeeded", expected "quarantined"/ })),
  // Writes behind the engine's back, as an engine bug would make them: each check must see its own.
  {
    defect: 'drop-failure-error', what: "erases a failed task's error", scenario: 'retries/non-retryable',
    reads: /state predicate broken \(T22\): a failed or quarantined task has an error, task t1/, corrupts: ['S'],
  },
  {
    defect: 'rewrite-attempt-outcome', what: "rewrites a finished attempt's outcome and puts it back", scenario: 'lifecycle/two-steps',
    reads: /attempt outcome written more than once \(T12\): t1 attempt 1 went created → running → succeeded → lost → succeeded/,
  },
  {
    defect: 'reinsert-attempt-outcome', what: 'deletes a finished attempt and inserts it again with another outcome', scenario: 'lifecycle/two-steps',
    reads: /attempt created more than once \(T12\): t1 attempt 1 went created → running → succeeded → created → lost/,
    corrupts: ['I5'], // a lost attempt of a task that never counted a failure for it
  },
  {
    defect: 'flag-scheduled-cancel', what: 'marks a scheduled task cancel-requested', scenario: 'timeouts/enqueue-delay',
    reads: /state predicate broken \(T22\): no cancellation is pending on a task that can still be promoted, claimed or woken, task t-century/,
    corrupts: ['S'],
  },
  // Round 10, item 4: one per new scenario (contract section 6, items 5, 8, 9 and 19(c)).
  {
    defect: 'release-late-claim', what: 'releases a claim whose reply came late, as the reference runner did until round 10', scenario: 'fencing/late-claim-reply-dropped',
    reads: /t1: attempts is \["released","succeeded"\], expected \["lost","succeeded"\]/,
  },
  { defect: 'no-stuck-exit', what: 'never ends its process for a step body that ignores its abort', scenario: 'recovery/stuck-handler-exits', reads: /did not exit within \d+ ms/, timesOut: true },
  { defect: 'complete-beside-escaped', what: 'completes while a step its handler started without awaiting still runs', scenario: 'lifecycle/unawaited-step-aborted', reads: /task t1 is succeeded, not running/ },
  { defect: 'seq-after-handler-cancel', what: 'runs a durable call after its handler cancelled one', scenario: 'replay/no-seq-after-handler-cancel', reads: /step after ran 1 time\(s\), expected 0/ },
  // E11's conformance round (.ael/versioning.k): one per defect the design names.
  { defect: 'patch-takes-seq', what: 'lets a patch take a seq', scenario: 'patch/old-history-keeps-old-path', reads: /t1: step b ran 2 time\(s\), expected 1/ },
  { defect: 'patch-recorded-late', what: 'records a taken patch after the operation that follows it', scenario: 'patch/new-task-takes-patch', reads: /t1: state is "quarantined", expected "succeeded"/ },
  { defect: 'patch-always-true', what: 'answers every patch true', scenario: 'patch/old-history-keeps-old-path', reads: /t1: state is "quarantined", expected "succeeded"/ },
  { defect: 'retry-version-drained', what: 'retries a spawn refused for a drained version (RP004)', scenario: 'drain/spawn-refused', reads: /"call":"spawn"/ },
  { defect: 'envelope-as-plain', what: "hands a codec envelope to the handler as a plain object", scenario: 'codec/escaped-envelope-unwrapped-once', reads: /t1: result is/ },
  // Rate limits (T29, T30): one per scenario, each an engine bug written behind the engine's back.
  {
    defect: 'unlimited-bucket', what: 'starts a task with no token left, its rate bucket refilled before each claim', scenario: 'rates/burst-then-rate',
    reads: /task t3 is (running|succeeded), not held/, timesOut: true,
  },
  {
    defect: 'newest-held-first', what: 'admits the newest held task first, so a task enqueued later takes the next token', scenario: 'rates/held-in-order',
    // Depending on claim/tick timing around t2's already-admitted row, the LIFO mutant steals either t2's or t3's token.
    reads: /task t[23] is held, not succeeded/, timesOut: true,
  },
];

// Review 5's S1: a runner that sends the option members the engine defaults (TypeScript's SDK sends
// a child wait's cancel_on_timeout true and a spawn's handler version) gives the traces of the
// reference runner, which leaves them out: every scenario that spawns or waits for children, and
// one that only enqueues.
for (const scenario of [
  'lifecycle/two-steps', 'waits/cancel-cascade-from-waiting-parent', 'waits/children-all-with-failure', 'waits/children-bound',
  'waits/children-first-with-failure', 'waits/wait-timeout-cancels-children', 'waits/wait-timeout-keeps-children',
]) cases.push({ defect: 'sends-defaults', what: `(control) sends the option members the engine defaults, in ${scenario}`, scenario, passes: true });

// Item 9: the SQL broken runners an SDK reproduces through its own options alone. The TypeScript
// SDK's concurrency and debugValues give serial-worker and the leaky diagnostics; no option turns
// off its fence, its numbering, its replay, its codec or its outcome calls, which every other
// defect is about, so those have no counterpart without patching the SDK.
if (MISCONFIGURED !== undefined) {
  cases.push(
    { defect: 'serial-worker', what: 'runs one handler at a time (TypeScript: concurrency 1)', scenario: 'lifecycle/concurrent-tasks', reads: /no kill point after_claim of t2/, timesOut: true, runner: MISCONFIGURED },
    {
      defect: 'debug-values', what: 'puts checkpoint values in its nondeterminism diagnostic (TypeScript: debugValues)', scenario: 'replay/renamed-step-quarantines',
      reads: /nondeterminism diagnostic carries a checkpoint value \(s3cr3t-marker\)/, runner: MISCONFIGURED,
    },
    {
      defect: 'debug-values', what: 'quotes an unreplayed operation (TypeScript: debugValues)', scenario: 'replay/unreplayed-checkpoint-quarantines',
      reads: /nondeterminism diagnostic carries a checkpoint value \(s3cr3t-reserve\)/, runner: MISCONFIGURED,
    },
      // Review B1: the logger the SDK is given adds each task's payload to the records naming it.
    {
      defect: 'leaky-logger', what: "logs payloads through the SDK's own logger (TypeScript: a logger adding the payload)", scenario: 'codec/values-stay-out-of-logs',
      reads: /runner A's SDK logged the leak marker \(.*s3cr3t-4242.*contract section 6, item 18/, runner: MISCONFIGURED,
    },
  );
}

// Item 7: the Python SDK's counterparts, through its own options and its logging configuration
// (CONFIG_DEFECTS in e2e/workers/python/conformance.py).
const PYTHON = loadRunners().find((r) => r.name === 'python');
const UUID_KEY = '12345678-abcd-4000-8000-000000000007';
if (PYTHON !== undefined) {
  const runner: RunnerSpec = { ...PYTHON, name: 'python-misconfigured', known: [] };
  cases.push(
    {
      defect: 'worker-uuid', what: 'logs a worker UUID containing a1 (Python)', scenario: 'codec/integers-out-of-range',
      passes: true, runner,
    },
    {
      defect: 'leaky-worker-uuid', what: 'logs a real a=1 beside the same worker UUID (Python)', scenario: 'codec/integers-out-of-range',
      reads: /runner A's SDK logged the value a=1 in its message, the value a=1 in the field detail \(warning "worker .* a=1"\)/, runner,
    },
    {
      defect: 'leaky-uuid-key', what: 'logs a scalar under its UUID-shaped key (Python)', scenario: 'codec/integers-out-of-range',
      reads: new RegExp(`the value ${UUID_KEY}=7 as the field ${UUID_KEY}, the value ${UUID_KEY}=7 in its message, the value ${UUID_KEY}=7 in the field detail`), runner,
    },
    { defect: 'serial-worker', what: 'runs one handler at a time (Python: concurrency=1)', scenario: 'lifecycle/concurrent-tasks', reads: /no kill point after_claim of t2/, timesOut: true, runner },
    // No debug-values case: the Python SDK's debug_values reaches database errors' descriptions only,
    // and its nondeterminism and undecodable_checkpoint diagnostics name operations, debug or not
    // (run here, both of the leaky-diagnostic scenarios passed with it), so no configuration of the
    // Python SDK gives those defects.
    {
      defect: 'leaky-logger', what: "logs payloads through the SDK's own logger (Python: a logging filter adding the payload)", scenario: 'codec/values-stay-out-of-logs',
      reads: /runner A's SDK logged .*s3cr3t-4242.*contract section 6, item 18/, runner,
    },
  );
}

for (const c of cases) {
  test(c.passes ? `conformance: the suite passes a runner that ${c.what}` : `conformance: the suite fails a runner that ${c.what}`, { timeout: 150_000 }, async ({ db, procs, network, clock, invariants }) => {
    const scenario = loadScenarios().find((s) => s.id === c.scenario);
    if (scenario === undefined) throw new Error(`no scenario ${c.scenario}`);
    if (c.defect === 'leaky-uuid-key') {
      (scenario.tasks['t-nested']!.payload as JsonObject)[UUID_KEY] = new Num('7');
    }
    // Outside every runner's suite on this route (scenario.ts, unroutedApis): behind a transaction pooler.
    const unrouted = unroutedApis(scenario);
    test.skip(unrouted.length > 0, `${c.scenario} needs the ${unrouted.join(', ')} API, which needs a session of its own: not played on this route (${currentRoute()})`);
    const out = CATALOG_OPT_OUTS[scenario.id];
    if (out !== undefined) invariants.optOut(out.why, out.ids);
    if (c.corrupts !== undefined) invariants.optOut(`the broken runner ${c.what}, which the catalog flags too`, c.corrupts);
    const result = await play(scenario, { db, procs, network, clock }, { runner: c.runner ?? BROKEN, args: [c.defect], ...(c.timesOut ? { awaitTimeoutMs: 10_000, waitCapMs: 10_000 } : { awaitTimeoutMs: 30_000 }) });
    const problems = [...result.problems, ...compareGolden(scenario.id, result.actual, { update: false })].join('\n\n');
    if (c.defect === 'worker-uuid') {
      expect(result.logs.some((r) => r.message.includes('worker 01234567-c4a1-4000-8000-0000000085a1 started'))).toBe(true);
    }
    if (c.defect === 'leaky-uuid-key') {
      expect(result.logs.some((r) => r.message === `${UUID_KEY}=7` && (r.fields as JsonObject).detail === `${UUID_KEY}: 7`)).toBe(true);
    }
    if (c.passes) expect(problems).toBe('');
    else expect(problems).toMatch(c.reads!);
  });
}
