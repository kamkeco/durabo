// Every conformance scenario against every available runner, each compared with its golden
// history and trace (conformance/README.md). Pending scenarios aren't run: coverage.e2e.ts lists
// them with the decision each waits for.
//
//   scripts/e2e.sh tests/conformance                                  everything
//   scripts/e2e.sh --grep "conformance sql: lifecycle/two-steps"      one scenario
//   RIPRESA_CONFORMANCE_UPDATE=1 scripts/e2e.sh tests/conformance     rewrite the goldens (reference runner only)
//   RIPRESA_CONFORMANCE_PENDING=1 scripts/e2e.sh tests/conformance    also run pending scenarios, to see whether
//                                                                     their decision has landed (they fail until it has)

import { existsSync } from 'node:fs';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { compareGolden, UPDATE } from './harness/golden.ts';
import { play } from './harness/play.ts';
import { CATALOG_OPT_OUTS, loadRunners, loadScenarios, ROOT } from './harness/scenario.ts';

const scenarios = loadScenarios();
const PENDING = process.env.RIPRESA_CONFORMANCE_PENDING === '1';
const runners = loadRunners().filter((r) => r.requires === undefined || existsSync(join(ROOT, r.requires)));

for (const runner of runners) {
  for (const scenario of scenarios) {
    // Pending for everyone (the scenario's own `pending`), or for this runner's SDK (runners.json).
    const pending = scenario.pending?.waits_for ?? runner.pending?.[scenario.id];
    if (pending !== undefined && !PENDING) continue;
    const known = runner.known?.[scenario.id];
    const suffix = pending !== undefined ? ` (pending: ${pending})` : known !== undefined ? ` (known: ${known.id})` : '';
    test(`conformance ${runner.name}: ${scenario.id}${suffix}`, { timeout: 150_000 }, async ({ db, procs, network, clock, invariants }) => {
      const out = CATALOG_OPT_OUTS[scenario.id];
      if (out !== undefined) invariants.optOut(out.why, out.ids);
      const result = await play(scenario, { db, procs, network, clock }, { runner });
      const update = UPDATE && runner.reference && result.problems.length === 0;
      const problems = [...result.problems, ...compareGolden(scenario.id, result.actual, { update })];
      if (known !== undefined && pending === undefined) {
        // A discrepancy reported against the SDK (runners.json, "known"): it must still show, and
        // once it doesn't, the entry goes.
        expect(problems.join('\n\n'), `${known.id} no longer shows in ${scenario.id}: remove it from conformance/runners.json`).toContain(known.problem);
        return;
      }
      expect(problems.join('\n\n')).toBe('');
    });
  }
}
