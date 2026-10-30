// The SQL reference runner against what the contract lets an engine say, beyond what main's engine
// says in the scenarios: the runner follows the contract's text, not the engine at hand.

import { expect, test } from '../../fixtures/index.ts';
import { play } from './harness/play.ts';
import { loadRunners, loadScenarios } from './harness/scenario.ts';

test("conformance: the SQL runner reads RP003's bound from CONSTRAINT only, and reports none when the engine names none", { timeout: 150_000 }, async ({ db, procs, network, clock }) => {
  // E06's SDK rule 8: an SDK reads the bound in the error's CONSTRAINT field, never in the message
  // or from the call's kind. Here the engine raises RP003 at the children bound without naming it,
  // as one from before the rule did, so a runner can't know the bound, and the suite sees a refusal
  // at no bound where children-bound expects one at the children bound.
  await db.query(`create or replace function ripresa.check_task_bound(p_what text, p_task_id uuid, p_count bigint, p_max int)
    returns void language plpgsql as $$
    begin
      if p_count >= p_max then
        raise exception 'task %: at most % per task', p_task_id, p_max using errcode = 'RP003';
      end if;
    end $$`);
  const scenario = loadScenarios().find((s) => s.id === 'waits/children-bound')!;
  const runner = loadRunners().find((r) => r.reference)!;
  const result = await play(scenario, { db, procs, network, clock }, { runner });
  expect(result.problems.join('\n\n')).toMatch(/runner A refused op 2 of t1 attempt 1 at the null bound, not children/);
});
