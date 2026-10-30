// The script player itself (harness/play.ts): a scenario stays deterministic however the runners'
// own work interleaves with the script. The wire proxy has its own tests (wire.e2e.ts).

import { expect, test } from '../../fixtures/index.ts';
import { play } from './harness/play.ts';
import { loadRunners, loadScenarios } from './harness/scenario.ts';

test('conformance: a script tick does the jobs another session made it skip', { timeout: 150_000 }, async ({ db, procs, network, clock }) => {
  // recovery/kill-after-checkpoint, where the review saw the reaping tick come to nothing under load
  // (t1 left scheduled after 10 s). Another session holds the running job's lock, as a runner's own
  // tick does, or the last tick of a runner just killed, from the start until a second after the
  // script moved the clock past the lease. tick skips a job whose lock is held, so the script's tick
  // must tick again until the job has run: the clock never moves by itself, and a reap that comes
  // only after the next clock step schedules the retry too late for the next runner to see it.
  const scenario = loadScenarios().find((s) => s.id === 'recovery/kill-after-checkpoint')!;
  const runner = loadRunners().find((r) => r.reference)!;
  const holder = await db.session();
  try {
    await holder.query('begin');
    const { rows } = await holder.query<{ ok: boolean }>('select ripresa.tick_lock(2) as ok');
    expect(rows[0]!.ok).toBe(true);
    const release = (async () => {
      while ((clock.now ?? '') < '2030-01-01T00:00:30') await new Promise((r) => setTimeout(r, 10));
      await new Promise((r) => setTimeout(r, 1000));
      await holder.query('commit');
    })();
    const result = await play(scenario, { db, procs, network, clock }, { runner });
    await release;
    expect(result.problems.join('\n\n')).toBe('');
  } finally {
    await holder.end().catch(() => {});
  }
});
