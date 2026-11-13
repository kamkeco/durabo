// The soak's workload, as data: each task's program, generated from the seed alone, so a seed
// replays the same tasks in the same order (what the database and the faults then do with them is
// timing). A program is the task's payload, run by one interpreter per SDK
// (e2e/workers/python/soak.py and e2e/workers/typescript/soak.ts):
//
//   step {ms?}           an effect in a step (ledger: done inside the step, ack after it), ms long
//   tx                   a transactional step inserting its key into soak.tx (Python)
//   sleep {ms}           ctx.sleep
//   until {ms}           ctx.sleep_until a time a step fixed (now + ms)
//   flaky {k}            a step that fails its first k tries uncaught: the task's retries
//   send {topic}         ctx.send to the task itself; a later recv on the topic takes it
//   recv {topic, ms}     ctx.receive with a timeout; topic `ext` gets the producers' sends
//   kids {n, mode, ms?, fail?}  spawn n kids (a step each; those in fail fail for good), then
//                        wait_all or wait_first, with a timeout or none
//   patch                Python: for each patch soak-1..soak-<deploy>, if patched, an effect
//   can {rest, v?}       continue_as_new with the rest of the program (and version v; Python
//                        falls back to 2 when v is drained)
//   fail                 a non-retryable failure: the task fails for good
//
// Features name what a task exercises, for the report's counts.

import { Rng } from '../../support/random.ts';

export type Sdk = 'py' | 'ts';

export type Op =
  | { readonly o: 'step'; readonly ms?: number }
  | { readonly o: 'tx' }
  | { readonly o: 'sleep'; readonly ms: number }
  | { readonly o: 'until'; readonly ms: number }
  | { readonly o: 'flaky'; readonly k: number }
  | { readonly o: 'send'; readonly topic: string }
  | { readonly o: 'recv'; readonly topic: string; readonly ms: number }
  | { readonly o: 'kids'; readonly n: number; readonly mode: 'all' | 'first'; readonly ms?: number; readonly fail?: readonly number[] }
  | { readonly o: 'patch' }
  | { readonly o: 'can'; readonly rest: readonly Op[]; readonly v?: number }
  | { readonly o: 'fail' };

export interface Program {
  readonly ops: readonly Op[];
}

export interface TaskPlan {
  /** The task's number in the run, from 0. */
  readonly n: number;
  readonly sdk: Sdk;
  /** `sdk`: enqueued by the SDK's producer process; `sql`: by the soak itself, with a concurrency key. */
  readonly via: 'sdk' | 'sql';
  readonly queue: string;
  readonly version: number;
  /** Its idempotency key: `soak-<seed>-<n>`. */
  readonly key: string;
  readonly concurrencyKey?: string;
  readonly priority: number;
  readonly delayMs: number;
  readonly payload: Program;
  /** It ends failed (a `fail` op) when nothing cancels it. */
  readonly expectFail: boolean;
  /** It receives on topic `ext`: the producers send it messages. */
  readonly external: boolean;
  /** Its nominal duration: sleeps, timeouts and step times along its longest path. */
  readonly nominalMs: number;
  readonly features: readonly string[];
}

export interface PlanOptions {
  /** Share of tasks for the Python SDK (the rest TypeScript's). Default 0.6. */
  readonly pythonShare?: number;
  /** Share enqueued by the soak with a concurrency key (per-key limits). Default 0.15. */
  readonly keyedShare?: number;
  /** Longest sleep or timeout, ms. Default 3,000. */
  readonly maxWaitMs?: number;
}

/** Every feature a plan can name; the report counts each. */
export const PLAN_FEATURES = [
  'step', 'slow-step', 'tx', 'sleep', 'sleep-until', 'retry', 'send', 'receive', 'receive-timeout', 'receive-external',
  'kids-all', 'kids-first', 'kids-timeout', 'kids-fail', 'continue-as-new', 'non-retryable', 'patch', 'version-2',
  'keyed', 'priority', 'delayed',
] as const;

const SDK_OPS: Readonly<Record<Sdk, readonly (readonly [string, number])[]>> = {
  py: [['step', 6], ['slow', 1], ['tx', 3], ['sleep', 2], ['until', 1], ['flaky', 1], ['pair', 1], ['recv', 1], ['kids', 2], ['patch', 2]],
  ts: [['step', 6], ['slow', 1], ['sleep', 2], ['until', 1], ['flaky', 1], ['pair', 1], ['recv', 1], ['kids', 2]],
};

interface Built {
  readonly ops: Op[];
  readonly features: Set<string>;
  nominalMs: number;
  external: boolean;
  fails: boolean;
}

function body(rng: Rng, sdk: Sdk, depth: number, maxWaitMs: number, built: Built): Op[] {
  const ops: Op[] = [];
  const count = rng.int(1, 5);
  for (let i = 0; i < count; i += 1) {
    const kind = rng.weighted(SDK_OPS[sdk]);
    switch (kind) {
      case 'step':
        ops.push({ o: 'step' });
        built.features.add('step');
        break;
      case 'slow': {
        const ms = rng.int(200, 2_000);
        ops.push({ o: 'step', ms });
        built.features.add('slow-step');
        built.nominalMs += ms;
        break;
      }
      case 'tx':
        ops.push({ o: 'tx' });
        built.features.add('tx');
        break;
      case 'sleep': {
        const ms = rng.int(0, maxWaitMs);
        ops.push({ o: 'sleep', ms });
        built.features.add('sleep');
        built.nominalMs += ms;
        break;
      }
      case 'until': {
        const ms = rng.int(100, maxWaitMs);
        ops.push({ o: 'until', ms });
        built.features.add('sleep-until');
        built.nominalMs += ms;
        break;
      }
      case 'flaky':
        ops.push({ o: 'flaky', k: rng.int(1, 2) });
        built.features.add('retry');
        built.nominalMs += 1_000;
        break;
      case 'pair': {
        const topic = `t${depth}.${i}`;
        ops.push({ o: 'send', topic }, { o: 'recv', topic, ms: maxWaitMs });
        built.features.add('send').add('receive');
        break;
      }
      case 'recv': {
        const ms = rng.int(0, maxWaitMs);
        ops.push({ o: 'recv', topic: 'ext', ms });
        built.features.add('receive-timeout').add('receive-external');
        built.external = true;
        built.nominalMs += ms;
        break;
      }
      case 'kids': {
        const n = rng.int(1, 3);
        const mode = rng.bool(0.6) ? 'all' : 'first';
        const timed = rng.bool(0.4);
        const fail = Array.from({ length: n }, (_, j) => j).filter(() => rng.bool(0.15));
        const ms = timed ? rng.int(0, maxWaitMs) : undefined;
        ops.push({ o: 'kids', n, mode, ...(ms === undefined ? {} : { ms }), ...(fail.length > 0 ? { fail } : {}) });
        built.features.add(mode === 'all' ? 'kids-all' : 'kids-first');
        if (timed) built.features.add('kids-timeout');
        if (fail.length > 0) built.features.add('kids-fail');
        built.nominalMs += ms ?? 2_000;
        break;
      }
      case 'patch':
        ops.push({ o: 'patch' });
        built.features.add('patch');
        break;
      default:
        throw new Error(`unknown kind ${kind}`);
    }
  }
  return ops;
}

/** The program of one task: a body, then maybe a continue_as_new into another body, or a failure. */
export function program(rng: Rng, sdk: Sdk, options: PlanOptions = {}): { program: Program; built: Built } {
  const maxWaitMs = options.maxWaitMs ?? 3_000;
  const built: Built = { ops: [], features: new Set(), nominalMs: 0, external: false, fails: false };
  const build = (depth: number): Op[] => {
    const ops = body(rng, sdk, depth, maxWaitMs, built);
    const end = rng.weighted([['none', 8], ['can', depth < 2 ? 2 : 0], ['fail', 1]] as const);
    if (end === 'can') {
      const v = sdk === 'py' ? rng.weighted([[1, 1], [2, 1]] as const) : 1;
      ops.push({ o: 'can', rest: build(depth + 1), v });
      built.features.add('continue-as-new');
    } else if (end === 'fail') {
      ops.push({ o: 'fail' });
      built.features.add('non-retryable');
      built.fails = true;
    }
    return ops;
  };
  const ops = build(0);
  return { program: { ops }, built };
}

/** Task `n` of the run with `seed`: the same seed and n give the same plan. */
export function taskPlan(seed: number, n: number, options: PlanOptions = {}): TaskPlan {
  const rng = new Rng(seed).fork(`task:${n}`);
  const sdk: Sdk = rng.bool(options.pythonShare ?? 0.6) ? 'py' : 'ts';
  const keyed = rng.bool(options.keyedShare ?? 0.15);
  const { program: payload, built } = program(rng, sdk, options);
  const version = sdk === 'py' && rng.bool(0.4) ? 2 : 1;
  const priority = rng.bool(0.2) ? rng.int(-3, 3) : 0;
  const delayMs = rng.bool(0.15) ? rng.int(100, 2_000) : 0;
  const features = new Set(built.features);
  if (version === 2) features.add('version-2');
  if (keyed) features.add('keyed');
  if (priority !== 0) features.add('priority');
  if (delayMs > 0) features.add('delayed');
  return {
    n,
    sdk,
    via: keyed ? 'sql' : 'sdk',
    queue: `soak_${sdk}${keyed ? '_keyed' : ''}`,
    version,
    key: `soak-${seed}-${n}`,
    ...(keyed ? { concurrencyKey: `k${rng.int(0, 3)}` } : {}),
    priority,
    delayMs,
    payload,
    expectFail: built.fails,
    external: built.external,
    nominalMs: built.nominalMs + delayMs,
    features: [...features].sort(),
  };
}
