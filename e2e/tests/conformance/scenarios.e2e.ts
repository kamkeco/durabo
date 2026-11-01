// Every conformance scenario against every available runner, each compared with its golden
// history and trace (conformance/README.md). Pending scenarios aren't run: coverage.e2e.ts lists
// them with the decision each waits for.
//
//   scripts/e2e.sh tests/conformance                                  everything
//   scripts/e2e.sh --grep "conformance sql: lifecycle/two-steps"      one scenario
//   RIPRESA_CONFORMANCE_UPDATE=1 scripts/e2e.sh tests/conformance     rewrite the goldens (reference runner only)
//   RIPRESA_CONFORMANCE_PENDING=1 scripts/e2e.sh tests/conformance    also run pending scenarios, to see whether
//                                                                     their decision has landed (they fail until it has)

import { existsSync, mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { UPDATE } from './harness/golden.ts';
import { formatGolden } from './harness/json.ts';
import { judge } from './harness/known.ts';
import { play } from './harness/play.ts';
import { CATALOG_OPT_OUTS, loadRunners, loadScenarios, plays, ROOT } from './harness/scenario.ts';

const scenarios = loadScenarios();
const PENDING = process.env.RIPRESA_CONFORMANCE_PENDING === '1';
/** RIPRESA_CONFORMANCE_DUMP=<dir>: each run's normalized history goes to <dir>/<runner>/<scenario id>.json. */
const DUMP = process.env.RIPRESA_CONFORMANCE_DUMP;
const runners = loadRunners().filter((r) => r.requires === undefined || existsSync(join(ROOT, r.requires)));

// What each runner plays (item 8), so nothing is left out quietly: how many scenarios run, how many
// of those carry known discrepancies, and how many are pending, for everyone or for its SDK alone.
test('conformance: what each runner plays', async () => {
  const lines: string[] = [];
  for (const listed of loadRunners()) {
    const runner = runners.find((r) => r.name === listed.name);
    if (runner === undefined) {
      lines.push(`${listed.name}: not available here (${String(listed.requires)} is missing): no scenario runs`);
      continue;
    }
    const unit = scenarios.filter((s) => !plays(runner, s)).length;
    const pendingAll = scenarios.filter((s) => plays(runner, s) && s.pending !== undefined).length;
    const pendingSdk = scenarios.filter((s) => plays(runner, s) && s.pending === undefined && runner.pending?.[s.id] !== undefined).length;
    const known = new Set((runner.known ?? []).map((k) => k.scenario));
    const ran = scenarios.length - unit - pendingAll - pendingSdk;
      lines.push(`${runner.name}: ${ran} of ${scenarios.length} scenarios run (${known.size} with known discrepancies: ${[...new Set((runner.known ?? []).map((k) => k.id))].join(', ') || 'none'}); `
      + `${pendingSdk} pending for its SDK, ${pendingAll} pending for every runner, ${unit} for another duration unit than its ${runner.duration_unit ?? 'ms'}`
      + `${PENDING ? ' (run anyway: RIPRESA_CONFORMANCE_PENDING=1)' : ''}`);
  }
  console.log(`conformance summary:\n  ${lines.join('\n  ')}`);
  expect(lines.length).toBe(loadRunners().length);
});

for (const runner of runners) {
  for (const scenario of scenarios) {
    if (!plays(runner, scenario)) continue; // written for another duration unit than the SDK's API takes
    // Pending for everyone (the scenario's own `pending`), or for this runner's SDK (runners.json).
    const pending = scenario.pending?.waits_for ?? runner.pending?.[scenario.id];
    if (pending !== undefined && !PENDING) continue;
    // Discrepancies reported against the SDK (runners.json, "known"; harness/known.ts): each forgives
    // the differences it lists and nothing else, and fails once they are gone.
    const known = (runner.known ?? []).filter((k) => k.scenario === scenario.id);
    const ids = [...new Set(known.map((k) => k.id))].join(', ');
    const suffix = pending !== undefined ? ` (pending: ${pending})` : known.length > 0 ? ` (known: ${ids})` : '';
    test(`conformance ${runner.name}: ${scenario.id}${suffix}`, { timeout: 150_000 }, async ({ db, procs, network, clock, invariants }) => {
      const out = CATALOG_OPT_OUTS[scenario.id];
      if (out !== undefined) invariants.optOut(out.why, out.ids);
      const result = await play(scenario, { db, procs, network, clock }, { runner });
      if (DUMP !== undefined) {
        // The normalized history, for writing a known entry's paths and values (conformance/README.md).
        mkdirSync(join(DUMP, runner.name, dirname(scenario.id)), { recursive: true });
        writeFileSync(join(DUMP, runner.name, `${scenario.id}.json`), `${formatGolden(result.actual)}\n`);
      }
      const update = UPDATE && runner.reference && result.problems.length === 0;
      expect(judge(scenario, result, pending === undefined ? known : [], { update }).join('\n\n')).toBe('');
    });
  }
}
