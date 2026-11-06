// Mutation controls for the TypeScript runner (mutants.e2e.ts): a Node load hook that patches one
// file of the SDK, or of the runner, as it is loaded into the runner's own process, never on disk.
// RIPRESA_CONFORMANCE_MUTANT names the mutation; each replaces an anchor that must be in the file
// as loaded, and a missing anchor stops the process at once, so a refactor can't quietly disable a
// control. Each application prints `conformance mutant <mode>: applied to <file>` on stderr, which
// the control checks before it reads the scenario's verdict.
//
//   node --import=./e2e/tests/conformance/mutants/typescript.mjs e2e/workers/typescript/conformance.ts

import { registerHooks } from 'node:module';

const mode = process.env.RIPRESA_CONFORMANCE_MUTANT;

/** Each mutation: the file it patches (a URL suffix), and the anchors it replaces there. */
const MUTATIONS = {
  // Review B2: a second complete after the first was answered ok, in another implicit transaction,
  // as an SDK completing twice would send it (the runner's stand-in observer sends it).
  'known-double': ['/e2e/workers/typescript/conformance-observer.ts', [[
    'await observer.#after(fn, params ?? [], result.rows ?? []);',
    "if (fn === 'complete' && result.rows?.[0]?.status === 'ok') await original.call(this, config, values);\n        await observer.#after(fn, params ?? [], result.rows ?? []);",
  ]]],
  // Review B1: the SDK logs every payload it starts a handler with, message and structured field.
  'sdk-log': ['/sdk/typescript/src/worker.ts', [[
    'const codec = handle.options.codec;',
    "this.logger.warn('payload ' + JSON.stringify(payload), { taskId: run.taskId, sdk_specific: { payload } });\n      const codec = handle.options.codec;",
  ]]],
  // Round 8's B1, Astra's scalar mutant: the payload's `order` alone, in the message's text and as a
  // field of another name (lifecycle/two-steps).
  'sdk-log-scalar': ['/sdk/typescript/src/worker.ts', [[
    'const codec = handle.options.codec;',
    "this.logger.warn('RV numeric payload ' + payload.order, { payload_order: payload.order });\n      const codec = handle.options.codec;",
  ]]],
  // Round 8's B1: each short string a step returns in an object, as a field of its own name, beside
  // the task's id (lifecycle/two-steps: reserve's seat "12A").
  'sdk-log-leaf': ['/sdk/typescript/src/context.ts', [[
    "return unwrap<T>(run, seq, name, await run.store(seq, 'step', name, json));",
    "if (value !== null && typeof value === 'object' && !Array.isArray(value)) run.rt.logger.info('step stored', { taskId: this.taskId, ...Object.fromEntries(Object.entries(value).filter(([, v]) => typeof v === 'string')) });\n    return unwrap<T>(run, seq, name, await run.store(seq, 'step', name, json));",
  ]]],
  // Round 8's B1: the payload's numbers in the message's plain text, nameless, no field
  // (codec/values-stay-out-of-logs: its sentinel amount).
  'sdk-log-number': ['/sdk/typescript/src/worker.ts', [[
    'const codec = handle.options.codec;',
    "this.logger.warn('started with ' + Object.values(payload ?? {}).filter((v) => typeof v === 'number').join(' '));\n      const codec = handle.options.codec;",
  ]]],
  // Round 10's B1: every duration a handler hands a durable call (a sleep's, a receive's and a
  // wait's timeout, a new run's delay), logged with its call in the message and as a field of an
  // unrelated name (waits/values-stay-out-of-logs).
  'sdk-log-duration': ['/sdk/typescript/src/context.ts', [
    [
      "return this.#run.durable('sleep', () => this.#sleep(options.name ?? 'sleep', null, checkDuration('sleep ms', ms)));",
      "this.#run.rt.logger.warn('RV duration sleep ' + ms, { unrelated: ms });\n    return this.#run.durable('sleep', () => this.#sleep(options.name ?? 'sleep', null, checkDuration('sleep ms', ms)));",
    ],
    [
      "const name = checkText('receive name', options.name ?? topic, 255);",
      "if (timeout !== null) this.#run.rt.logger.warn('RV duration receive ' + timeout, { unrelated: timeout });\n    const name = checkText('receive name', options.name ?? topic, 255);",
    ],
    [
      "const name = checkText('wait name', options.name ?? 'wait', 255);",
      "if (timeout !== null) this.#run.rt.logger.warn('RV duration wait ' + timeout, { unrelated: timeout });\n    const name = checkText('wait name', options.name ?? 'wait', 255);",
    ],
    [
      "if (options.delayMs !== undefined) opts.delay_ms = checkDuration('options.delayMs', options.delayMs);",
      "if (options.delayMs !== undefined) { opts.delay_ms = checkDuration('options.delayMs', options.delayMs); this.#run.rt.logger.warn('RV duration continue_as_new ' + options.delayMs, { unrelated: options.delayMs }); }",
    ],
  ]],
  // Round 9, item 5: idempotency keys without the run, as before contract section 6, item 20.
  'sdk-key-run': ['/sdk/typescript/src/context.ts', [[
    'return n > 1 ? `${run.taskId}:r${n}:${seq}:${name}` : `${run.taskId}:${seq}:${name}`;',
    'return `${run.taskId}:${seq}:${name}`;',
  ]]],
  // Review B3: the SDK's lost-lease guard no longer throws, so it goes on with the next operation.
  'sdk-fence': ['/sdk/typescript/src/run.ts', [['if (flow !== null) throw flow;', 'if (false && flow !== null) throw flow;']]],
  // Review B4: a replayed step failure is raised as another error than the one recorded.
  'sdk-error-replay': ['/sdk/typescript/src/context.ts', [[
    'if (found !== undefined) return unwrap<T>(run, seq, name, found.value);',
    "if (found !== undefined) { if (found.value !== null && typeof found.value === 'object' && 'error' in found.value) throw new Error('wrong replayed error'); return unwrap<T>(run, seq, name, found.value); }",
  ]]],
  // The replay's kind and name check gone: a renamed step replays another's checkpoint.
  'sdk-replay': ['/sdk/typescript/src/run.ts', [[
    'if (found !== undefined && (found.kind !== kind || found.name !== name)) {',
    'if (false && found !== undefined && (found.kind !== kind || found.name !== name)) {',
  ]]],
};

if (mode !== undefined) {
  const mutation = MUTATIONS[mode];
  if (mutation === undefined) throw new Error(`conformance mutant: no mutation ${mode}`);
  const [suffix, anchors] = mutation;
  registerHooks({
    load(url, context, next) {
      const loaded = next(url, context);
      if (!url.endsWith(suffix) || loaded.source === undefined || loaded.source === null) return loaded;
      let source = typeof loaded.source === 'string' ? loaded.source : Buffer.from(loaded.source).toString('utf8');
      for (const [from, to] of anchors) {
        if (!source.includes(from)) {
          process.stderr.write(`conformance mutant ${mode}: anchor absent in ${url}: ${from}\n`);
          process.exit(71);
        }
        source = source.replace(from, to);
      }
      process.stderr.write(`conformance mutant ${mode}: applied to ${suffix}\n`);
      return { ...loaded, source };
    },
  });
}
