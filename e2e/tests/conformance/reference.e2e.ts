// The SQL reference runner against what the contract lets an engine say, beyond what main's engine
// says in the scenarios: the runner follows the contract's text, not the engine at hand.

import { expect, test } from '../../fixtures/index.ts';
import { play, type PlayFixtures } from './harness/play.ts';
import { loadRunners, loadScenarios } from './harness/scenario.ts';

// E06's SDK rule 8: an SDK reads the bound in the error's CONSTRAINT field, never in the message or
// from the call's kind. These engines raise RP003 at a per-task bound without naming it, as one from
// before the rule did, so a runner can't know the bound: the suite sees a refusal at no bound where
// the scenario expects one at its bound. A runner that guesses the bound from the call (a spawn
// meets children, a send messages) passes them, and fails these tests.
async function playWithUnnamedBound(id: string, fx: PlayFixtures): Promise<string> {
  await fx.db.query(`create or replace function ripresa.check_task_bound(p_what text, p_task_id uuid, p_count bigint, p_max int)
    returns void language plpgsql as $$
    begin
      if p_count >= p_max then
        raise exception 'task %: at most % per task', p_task_id, p_max using errcode = 'RP003';
      end if;
    end $$`);
  const scenario = loadScenarios().find((s) => s.id === id)!;
  const runner = loadRunners().find((r) => r.reference)!;
  return (await play(scenario, fx, { runner })).problems.join('\n\n');
}

test("conformance: the SQL runner reads RP003's bound from CONSTRAINT only, and reports none when the engine names none", { timeout: 150_000 }, async ({ db, procs, network, clock }) => {
  // The children bound: a durable spawn.
  const problems = await playWithUnnamedBound('waits/children-bound', { db, procs, network, clock });
  expect(problems).toMatch(/runner A refused op 2 of t1 attempt 1 at the null bound, not children/);
});

// Round 9, item 4: a fraction of a millisecond is refused by a millisecond API and rounded up by a
// seconds API. The reference runner emulates the unit its start command names, so each of the pair
// fails under the other unit: the scenarios tell the two APIs apart.
for (const [id, other, reads] of [
  ['timeouts/fractional-milliseconds', 's', /enqueue t-fraction: expected a value_profile rejection, got \{"event":"enqueued"/],
  ['timeouts/fractional-milliseconds-rounded-up', 'ms', /enqueue t-run-fraction: \{"event":"rejected","id":\d+,"error":"value_profile"/],
] as const) {
  test(`conformance: ${id} fails a runner whose duration API takes ${other === 's' ? 'seconds' : 'milliseconds'} (round 9, item 4)`, { timeout: 150_000 }, async ({ db, procs, network, clock }) => {
    const scenario = loadScenarios().find((s) => s.id === id)!;
    expect(scenario.durationUnit).toBe(other === 's' ? 'ms' : 's');
    const runner = loadRunners().find((r) => r.reference)!;
    expect((await play(scenario, { db, procs, network, clock }, { runner })).problems).toEqual([]);
    const problems = (await play({ ...scenario, durationUnit: other }, { db, procs, network, clock }, { runner })).problems.join('\n\n');
    expect(problems).toMatch(reads);
  });
}

test("conformance: the SQL runner reads RP003's messages bound from CONSTRAINT only, for a durable send and the producer's", { timeout: 150_000 }, async ({ db, procs, network, clock }) => {
  // The messages bound: a durable send, then the producer's send through the runner (rule 12).
  const problems = await playWithUnnamedBound('waits/messages-bound', { db, procs, network, clock });
  expect(problems).toMatch(/runner A refused op 2 of t-sender attempt 1 at the null bound, not messages/);
  expect(problems).toMatch(/send to t-inbox: rejected task_bound \(null\), expected rejected task_bound \(messages\)/);
});
