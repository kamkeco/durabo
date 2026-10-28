// Seeded, reproducible randomised scenarios: the skeleton for model-based tests and soaks.
//
// A scenario is a set of weighted operations over a state. The runner picks one per step from a
// seeded generator, runs it, then runs `check` (compare with a reference model, evaluate the
// invariants). The seed is printed at the start and in every failure; set RIPRESA_E2E_SEED to
// replay the same choices, and RIPRESA_E2E_STEPS to run longer:
//
//   RIPRESA_E2E_SEED=3405691582 scripts/e2e.sh --grep "bank transfers"
//
// The operation schedule comes from its own stream and each step draws from a stream of its own,
// so the choices replay exactly even when an operation draws a different number of values
// (because it saw different timing). What the database does concurrently is up to the database.

import { randomInt } from 'node:crypto';

export const SEED_ENV = 'RIPRESA_E2E_SEED';
export const STEPS_ENV = 'RIPRESA_E2E_STEPS';

const UINT32 = 2 ** 32;

/** Parses a seed: a decimal or 0x-hex integer from 0 to 2³²−1. */
export function parseSeed(text: string, where = SEED_ENV): number {
  const trimmed = text.trim();
  const value = /^0x[0-9a-f]+$/i.test(trimmed) ? Number.parseInt(trimmed.slice(2), 16) : /^\d+$/.test(trimmed) ? Number(trimmed) : Number.NaN;
  if (!Number.isSafeInteger(value) || value < 0 || value >= UINT32) {
    throw new Error(`${where} must be an integer from 0 to ${UINT32 - 1} (decimal or 0x hex), got ${JSON.stringify(text)}`);
  }
  return value;
}

/** The seed to use: RIPRESA_E2E_SEED when set, else a fresh random one. */
export function resolveSeed(env: NodeJS.ProcessEnv = process.env): { seed: number; fromEnv: boolean } {
  const text = env[SEED_ENV];
  if (text !== undefined && text.trim() !== '') return { seed: parseSeed(text), fromEnv: true };
  return { seed: randomInt(0, UINT32), fromEnv: false };
}

function splitmix32(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x9e3779b9) | 0;
    let z = state;
    z = Math.imul(z ^ (z >>> 16), 0x85ebca6b);
    z = Math.imul(z ^ (z >>> 13), 0xc2b2ae35);
    return (z ^ (z >>> 16)) >>> 0;
  };
}

function fnv1a(text: string): number {
  let hash = 0x811c9dc5;
  for (let i = 0; i < text.length; i += 1) {
    hash ^= text.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193);
  }
  return hash >>> 0;
}

/** A small, fast, seeded generator (sfc32, seeded through splitmix32). Not for secrets. */
export class Rng {
  readonly seed: number;
  #a: number;
  #b: number;
  #c: number;
  #d: number;

  constructor(seed: number) {
    this.seed = seed >>> 0;
    const mix = splitmix32(this.seed);
    this.#a = mix();
    this.#b = mix();
    this.#c = mix();
    this.#d = mix();
    for (let i = 0; i < 12; i += 1) this.next();
  }

  /** A float in [0, 1). */
  next(): number {
    const t = (((this.#a + this.#b) | 0) + this.#d) | 0;
    this.#d = (this.#d + 1) | 0;
    this.#a = this.#b ^ (this.#b >>> 9);
    this.#b = (this.#c + (this.#c << 3)) | 0;
    this.#c = (this.#c << 21) | (this.#c >>> 11);
    this.#c = (this.#c + t) | 0;
    return (t >>> 0) / UINT32;
  }

  /** An integer from `min` to `max`, both included. */
  int(min: number, max: number): number {
    if (!Number.isSafeInteger(min) || !Number.isSafeInteger(max) || max < min) throw new Error(`bad range ${min}..${max}`);
    return min + Math.floor(this.next() * (max - min + 1));
  }

  /** True with probability `p`. */
  bool(p = 0.5): boolean {
    return this.next() < p;
  }

  pick<T>(items: readonly T[]): T {
    if (items.length === 0) throw new Error('pick from an empty list');
    return items[Math.floor(this.next() * items.length)] as T;
  }

  /** Picks by weight; weights are non-negative and not all zero. */
  weighted<T>(entries: readonly (readonly [T, number])[]): T {
    const total = entries.reduce((sum, [, weight]) => sum + Math.max(0, weight), 0);
    if (!(total > 0)) throw new Error('weighted pick needs a positive total weight');
    let roll = this.next() * total;
    for (const [item, weight] of entries) {
      roll -= Math.max(0, weight);
      if (roll < 0) return item;
    }
    return (entries.findLast(([, weight]) => weight > 0) as readonly [T, number])[0];
  }

  /** A shuffled copy. */
  shuffle<T>(items: readonly T[]): T[] {
    const copy = [...items];
    for (let i = copy.length - 1; i > 0; i -= 1) {
      const j = Math.floor(this.next() * (i + 1));
      [copy[i], copy[j]] = [copy[j] as T, copy[i] as T];
    }
    return copy;
  }

  /** An independent generator derived from this seed and `label`: the same label, the same stream. */
  fork(label: string): Rng {
    return new Rng(splitmix32(this.seed ^ fnv1a(label))());
  }
}

export interface StepContext<S> {
  /** This step's own generator. */
  readonly rng: Rng;
  readonly step: number;
  readonly state: S;
  /** Adds a note to this step's trace entry (what it did, with which values). */
  note(text: string): void;
}

export interface Operation<S> {
  readonly name: string;
  /** Relative weight; default 1. */
  readonly weight?: number;
  /** Whether the operation can run now; default always. */
  enabled?(state: S): boolean;
  run(context: StepContext<S>): void | Promise<void>;
}

export interface TraceEntry {
  readonly step: number;
  readonly op: string;
  readonly notes: string[];
}

export interface ScenarioOptions<S> {
  /** Name it like the test, so the reproduction command's --grep finds it. */
  readonly name: string;
  readonly state: S;
  readonly operations: readonly Operation<S>[];
  /** Steps to run; RIPRESA_E2E_STEPS overrides it. */
  readonly steps: number;
  /** Stop early once this much time has passed (for soaks). */
  readonly maxDurationMs?: number;
  /** A fixed seed; default RIPRESA_E2E_SEED, else random. */
  readonly seed?: number;
  /** Runs after every step: compare with a model, check invariants. Throw to fail. */
  check?(context: StepContext<S>): void | Promise<void>;
  /** Where the seed line goes; default console.log, which prints under the test's heading. */
  log?(line: string): void;
}

export interface ScenarioResult {
  readonly seed: number;
  readonly steps: number;
  readonly trace: readonly TraceEntry[];
  readonly durationMs: number;
}

/** A failed step, with everything needed to replay it. */
export class ScenarioFailure extends Error {
  readonly seed: number;
  readonly step: number;
  readonly op: string;
  readonly trace: readonly TraceEntry[];

  constructor(name: string, seed: number, step: number, op: string, trace: readonly TraceEntry[], cause: unknown) {
    const last = trace.slice(-12).map((entry) => {
      const notes = entry.notes.length > 0 ? `: ${entry.notes.join('; ')}` : '';
      return `  #${entry.step} ${entry.op}${notes}${entry.step === step ? '   <- failed' : ''}`;
    });
    const reason = cause instanceof Error ? cause.message : String(cause);
    super(
      `scenario ${JSON.stringify(name)} failed at step ${step} (${op}), seed ${seed}\n` +
        `reproduce: ${SEED_ENV}=${seed} scripts/e2e.sh --grep ${JSON.stringify(name)}\n` +
        `last steps:\n${last.join('\n')}\ncause: ${reason}`,
      { cause },
    );
    this.name = 'ScenarioFailure';
    this.seed = seed;
    this.step = step;
    this.op = op;
    this.trace = trace;
  }
}

/** Runs a seeded random scenario. Throws ScenarioFailure at the first failing step or check. */
export async function runScenario<S>(options: ScenarioOptions<S>): Promise<ScenarioResult> {
  const { seed, fromEnv } = options.seed === undefined ? resolveSeed() : { seed: options.seed, fromEnv: false };
  const stepsText = process.env[STEPS_ENV];
  const steps = stepsText === undefined || stepsText.trim() === '' ? options.steps : parseSeed(stepsText, STEPS_ENV);
  const log = options.log ?? ((line: string) => console.log(line));
  log(`scenario ${JSON.stringify(options.name)}: seed ${seed}${fromEnv ? ` (from ${SEED_ENV})` : ''}, ${steps} steps; replay with ${SEED_ENV}=${seed}`);

  const root = new Rng(seed);
  const schedule = root.fork('schedule');
  const trace: TraceEntry[] = [];
  const started = Date.now();
  for (let step = 0; step < steps; step += 1) {
    if (options.maxDurationMs !== undefined && Date.now() - started >= options.maxDurationMs) break;
    const enabled = options.operations.filter((op) => op.enabled?.(options.state) ?? true);
    if (enabled.length === 0) {
      throw new ScenarioFailure(options.name, seed, step, '(none)', trace, new Error('no operation is enabled'));
    }
    const op = schedule.weighted(enabled.map((candidate) => [candidate, candidate.weight ?? 1] as const));
    const entry: TraceEntry = { step, op: op.name, notes: [] };
    trace.push(entry);
    const context: StepContext<S> = {
      rng: root.fork(`step:${step}`),
      step,
      state: options.state,
      note: (text) => entry.notes.push(text),
    };
    try {
      await op.run(context);
      await options.check?.(context);
    } catch (error) {
      throw new ScenarioFailure(options.name, seed, step, op.name, trace, error);
    }
  }
  return { seed, steps: trace.length, trace, durationMs: Date.now() - started };
}
