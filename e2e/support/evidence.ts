// Failure evidence: what the fixtures saw, appended to the error of a failing test.
//
// The e2e framework doesn't tell a fixture whether its test failed, so the `test` that
// fixtures/index.ts exports wraps every test body: when one throws, each fixture value that
// implements EVIDENCE describes its state (process logs, proxy modes, blocked sessions, ...), and
// the text is appended to the error's message, which is what the runner prints under
// "Failed Tests". Anything long goes to a file under e2e/.e2e/logs/, named in the message.

import { randomBytes } from 'node:crypto';
import { join } from 'node:path';

import type { SetupFn, TestAPI, TestCase, TestFn, TestHookFn, TestOptions } from 'e2e';

import { LOG_DIR } from './paths.ts';

/** Implemented by fixture values that can explain a failure. `Symbol.for`, so any module can implement it. */
export const EVIDENCE: unique symbol = Symbol.for('ripresa.e2e.evidence');

export interface EvidenceContext {
  /** A directory for this failure's full logs. Created by whoever writes to it first. */
  readonly dir: string;
}

export interface EvidenceSource {
  /** A few lines about this fixture's state, or '' when there is nothing to say. */
  [EVIDENCE](context: EvidenceContext): string | Promise<string>;
}

// The runner keeps 8 KiB of a failure message; leave room for the original error.
const MAX_EVIDENCE_BYTES = 6_000;
const COLLECT_TIMEOUT_MS = 3_000;
const CORE_FIXTURES = new Set(['agent', 'app', 'screen', 'platform', 'session']);

function isSource(value: unknown): value is EvidenceSource {
  return typeof value === 'object' && value !== null && EVIDENCE in value;
}

/**
 * Asks every fixture value on `fixtures` for evidence. Reads data properties only, so the
 * framework's lazy core fixtures (the agent needs a model) are never touched.
 */
export async function collectEvidence(fixtures: object, context: EvidenceContext): Promise<string> {
  const sections: string[] = [];
  for (const [name, descriptor] of Object.entries(Object.getOwnPropertyDescriptors(fixtures))) {
    if (CORE_FIXTURES.has(name) || !('value' in descriptor) || !isSource(descriptor.value)) continue;
    const source = descriptor.value;
    let timer: NodeJS.Timeout | undefined;
    try {
      const text = await Promise.race([
        Promise.resolve(source[EVIDENCE](context)),
        new Promise<string>((resolve) => {
          timer = setTimeout(() => resolve(`${name}: no evidence within ${COLLECT_TIMEOUT_MS} ms`), COLLECT_TIMEOUT_MS);
        }),
      ]);
      if (text.trim() !== '') sections.push(text.trimEnd());
    } catch (error) {
      sections.push(`${name}: could not collect evidence: ${(error as Error).message}`);
    } finally {
      clearTimeout(timer);
    }
  }
  return sections.join('\n');
}

function truncate(text: string, maxBytes: number, dir: string): string {
  const bytes = Buffer.from(text, 'utf8');
  if (bytes.byteLength <= maxBytes) return text;
  return `${bytes.subarray(0, maxBytes).toString('utf8')}\n… evidence truncated; full logs in ${dir}`;
}

/** A fresh directory name for one failure's logs. */
export function evidenceDir(): string {
  const stamp = new Date().toISOString().replaceAll(':', '').replace(/\..*$/, '');
  return join(LOG_DIR, `${stamp}-${randomBytes(3).toString('hex')}`);
}

/** Appends the fixtures' evidence to `error`'s message, in place, so its class and code survive. */
export async function attachEvidence(error: unknown, fixtures: object): Promise<void> {
  if (typeof error !== 'object' || error === null || typeof (error as Error).message !== 'string') return;
  const dir = evidenceDir();
  const evidence = await collectEvidence(fixtures, { dir });
  if (evidence === '') return;
  try {
    (error as Error).message += `\n\n── evidence ──\n${truncate(evidence, MAX_EVIDENCE_BYTES, dir)}`;
  } catch {
    // A frozen error keeps its message.
  }
}

/** Runs a test body; when it throws, attaches the fixtures' evidence to the error first. */
export async function runWithEvidence<F extends object>(fixtures: F, body: (fixtures: F) => void | Promise<void>): Promise<void> {
  try {
    await body(fixtures);
  } catch (error) {
    await attachEvidence(error, fixtures);
    throw error;
  }
}

/**
 * Returns a `test` that registers the same tests, with every body (and `beforeEach` hook) run
 * through `runWithEvidence`. Test locations still point at the test file: the framework reads
 * the innermost stack frame in the module being collected.
 */
export function withFailureEvidence<F extends object>(api: TestAPI<F>): TestAPI<F> {
  const guard =
    <G extends object>(fn: (fixtures: G) => void | Promise<void>) =>
    (fixtures: G): Promise<void> =>
      runWithEvidence(fixtures, fn);

  function register(title: string, fn: TestFn<F>): TestCase;
  function register(title: string, options: TestOptions, fn: TestFn<F>): TestCase;
  function register(title: string, optionsOrFn: TestOptions | TestFn<F>, maybeFn?: TestFn<F>): TestCase {
    if (typeof optionsOrFn === 'function') return api(title, guard(optionsOrFn));
    if (maybeFn === undefined) return api(title, optionsOrFn, maybeFn as unknown as TestFn<F>);
    return api(title, optionsOrFn, guard(maybeFn));
  }

  const wrapped: unknown = Object.assign(register, {
    skip(first?: string | boolean, second?: string | TestFn<F>): TestCase | void {
      if (typeof first === 'string' && typeof second === 'function') return api.skip(first, guard(second));
      if (typeof first === 'boolean') return api.skip(first, second as string | undefined);
      return api.skip(first);
    },
    only: (title: string, fn: TestFn<F>): TestCase => api.only(title, guard(fn)),
    setup: (title: string, options: Parameters<TestAPI<F>['setup']>[1], fn: SetupFn<F>): TestCase =>
      api.setup(title, options, guard(fn) as SetupFn<F>),
    extend: (definitions?: Parameters<TestAPI<F>['extend']>[0]): unknown =>
      definitions === undefined ? wrapped : withFailureEvidence(api.extend(definitions)),
    describe: api.describe,
    beforeEach: (fn: TestHookFn<F>): void => api.beforeEach(guard(fn)),
    afterEach: api.afterEach,
    beforeAll: api.beforeAll,
    afterAll: api.afterAll,
  });
  return wrapped as TestAPI<F>;
}
