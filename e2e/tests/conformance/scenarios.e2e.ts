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
import { CATALOG_OPT_OUTS, loadRunners, loadScenarios, ROOT } from './harness/scenario.ts';

const scenarios = loadScenarios();
const PENDING = process.env.RIPRESA_CONFORMANCE_PENDING === '1';
/** RIPRESA_CONFORMANCE_DUMP=<dir>: each run's normalized history goes to <dir>/<runner>/<scenario id>.json. */
const DUMP = process.env.RIPRESA_CONFORMANCE_DUMP;
const runners = loadRunners().filter((r) => r.requires === undefined || existsSync(join(ROOT, r.requires)));

for (const runner of runners) {
  for (const scenario of scenarios) {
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
