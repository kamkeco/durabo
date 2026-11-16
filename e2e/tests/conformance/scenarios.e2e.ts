// Every conformance scenario against every available runner, each compared with its golden
// history and trace (conformance/README.md). Pending scenarios aren't run: coverage.e2e.ts lists
// them with the decision each waits for.
//
//   scripts/e2e.sh tests/conformance                                  everything
//   scripts/e2e.sh --grep "conformance sql: lifecycle/two-steps"      one scenario
//   RIPRESA_CONFORMANCE_UPDATE=1 scripts/e2e.sh tests/conformance     rewrite the goldens (reference runner only)
//   RIPRESA_CONFORMANCE_PENDING=1 scripts/e2e.sh tests/conformance    also run pending scenarios, to see whether
//                                                                     their decision has landed (they fail until it has)

import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { UPDATE } from './harness/golden.ts';
import { formatGolden } from './harness/json.ts';
import { judge } from './harness/known.ts';
import { play } from './harness/play.ts';
import { availableRunners, CATALOG_OPT_OUTS, currentRoute, loadRunners, loadScenarios, missingApis, plays, unavailable, unroutedApis } from './harness/scenario.ts';

const scenarios = loadScenarios();
const PENDING = process.env.RIPRESA_CONFORMANCE_PENDING === '1';
/** RIPRESA_CONFORMANCE_DUMP=<dir>: each run's normalized history goes to <dir>/<runner>/<scenario id>.json. */
const DUMP = process.env.RIPRESA_CONFORMANCE_DUMP;
const runners = availableRunners();

// What each runner plays (item 8), so nothing is left out quietly: how many scenarios run, how many
// of those carry known discrepancies, and how many are pending, for everyone or for its SDK alone.
test('conformance: what each runner plays', async () => {
  const lines: string[] = [];
  for (const listed of loadRunners()) {
    const runner = runners.find((r) => r.name === listed.name);
    if (runner === undefined) {
      lines.push(`${listed.name}: not available here (${String(unavailable(listed))}): no scenario runs`);
      continue;
    }
    // Outside its suite (release gate 4): scenarios needing an API its SDK doesn't ship, by API.
    const outside = new Map<string, string[]>();
    for (const s of scenarios) for (const api of missingApis(runner, s)) outside.set(api, [...(outside.get(api) ?? []), s.id]);
    const apis = scenarios.filter((s) => missingApis(runner, s).length > 0).length;
    // Outside every runner's suite on this run's route (scenario.ts, unroutedApis): behind a transaction
    // pooler, the scenarios needing a session of their own.
    const unrouted = scenarios.filter((s) => missingApis(runner, s).length === 0 && unroutedApis(s).length > 0);
    const unit = scenarios.filter((s) => !plays(runner, s)).length - apis - unrouted.length;
    const pendingAll = scenarios.filter((s) => plays(runner, s) && s.pending !== undefined).length;
    const pendingSdk = scenarios.filter((s) => plays(runner, s) && s.pending === undefined && runner.pending?.[s.id] !== undefined).length;
    const known = new Set((runner.known ?? []).map((k) => k.scenario));
    const ran = scenarios.length - apis - unrouted.length - unit - pendingAll - pendingSdk;
    const later = [...outside].map(([api, ids]) => `${api} (${String(runner.ships_later?.[api] ?? 'no version named').split(':')[0]}): ${ids.join(', ')}`);
    lines.push(`${runner.name}: ${ran} of ${scenarios.length} scenarios run (${known.size} with known discrepancies: ${[...new Set((runner.known ?? []).map((k) => k.id))].join(', ') || 'none'}); `
      + `${pendingSdk} pending for its SDK, ${pendingAll} pending for every runner, ${unit} for another duration unit than its ${runner.duration_unit ?? 'ms'}, `
      + `${apis} outside its suite${later.length > 0 ? ` (APIs its SDK doesn't ship: ${later.join('; ')})` : ''}`
      + `${unrouted.length > 0 ? `, ${unrouted.length} outside it on this route (${currentRoute()}: APIs needing a session of their own, in ${unrouted.map((s) => s.id).join(', ')})` : ''}`
      + `${PENDING ? ' (run anyway: RIPRESA_CONFORMANCE_PENDING=1)' : ''}`);
  }
  console.log(`conformance summary:\n  ${lines.join('\n  ')}`);
  expect(lines.length).toBe(loadRunners().length);
});

for (const runner of runners) {
  for (const scenario of scenarios) {
    if (!plays(runner, scenario)) continue; // for another duration unit than the SDK's API takes, an API it doesn't ship, or one this run's route can't carry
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
