// Where the runners raise their kill points (runner-protocol.md, "Kill points"), beyond what a
// scenario's script waits for: a point is reached when what it names has committed.

import { existsSync } from 'node:fs';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { play } from './harness/play.ts';
import { loadRunners, loadScenarios, ROOT } from './harness/scenario.ts';

const runners = loadRunners().filter((r) => r.requires === undefined || existsSync(join(ROOT, r.requires)));

// Review S1 (round 8): a transactional step's after_checkpoint comes after its COMMIT, once; when the
// COMMIT's answer is lost, once the probe finds it committed, never before (the Python runner's
// observer raised it inside the open transaction, then again at the probe's answer).
for (const runner of runners.filter((r) => r.pending?.['transactions/lost-commit-answer'] === undefined)) {
  for (const id of ['transactions/commit-together', 'transactions/lost-commit-answer']) {
    test(`conformance boundaries: ${runner.name} raises a transactional step's after_checkpoint once, when it has committed (${id})`, { timeout: 150_000 }, async ({ db, procs, network, clock }) => {
      const scenario = loadScenarios().find((s) => s.id === id)!;
      const result = await play(scenario, { db, procs, network, clock }, { runner });
      expect(result.problems.join('\n\n')).toBe('');
      const points = [...result.events.values()].flat().filter((e) => e.event === 'kill_point' && e.point === 'after_checkpoint');
      expect(points.map((e) => ({ attempt: e.attempt, op: e.op, name: e.name ?? 'debit' }))).toEqual([{ attempt: 1, op: 0, name: 'debit' }]);
    });
  }
}
