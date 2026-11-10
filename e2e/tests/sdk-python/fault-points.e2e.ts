// Named fault points (E12's testing kit, E15's kill points; Python round 15, item 3), armed only
// through ripresa.testing (e2e/workers/python/faults.py, an in-process worker each):
// - drop_answer at checkpoint.committed_unanswered: put_checkpoint committed and its answer is lost;
//   the retry answers exists (section 6, rule 5): the step's body ran once, one checkpoint;
// - drop_answer at transaction.commit_unanswered: the step's COMMIT succeeded and its answer is lost;
//   the probe finds it committed (section 6, item 19): one ledger row, the body ran once;
// - kill at transaction.before_commit: the process ends with 137 before the COMMIT; the next worker
//   runs the task at epoch 2, whose row is the ledger's only one;
// - raise (a lost connection) at renew.answer_lost: the keeper reconnects and the attempt goes on.

import { expect, test } from '../../fixtures/index.ts';
import type { PythonScripts } from '../../fixtures/python.ts';

type Out = Record<string, unknown>;

async function faults(python: PythonScripts, args: string[], code = 0, env: Record<string, string> = {}): Promise<{ lines: Out[]; output: string }> {
  const run = await python.run('faults.py', args, { timeoutMs: 90_000, env });
  expect(run.code, run.process.output()).toBe(code);
  const lines = run.stdout.split('\n').filter((l) => l.startsWith('{')).map((l) => JSON.parse(l) as Out);
  return { lines, output: run.process.output() };
}

test.describe('python sdk: named fault points', () => {
  test("drop_answer at checkpoint.committed_unanswered: the retried put_checkpoint answers exists, and the step's effect happens once", { timeout: 120_000 }, async ({ python }) => {
    const out = (await faults(python, ['checkpoint'])).lines.at(-1)!;
    expect(out).toMatchObject({ result: 42, fired: 1, charge_ran: 1, checkpoints: 1 });
  });

  test("drop_answer at transaction.commit_unanswered: the probe finds the step committed, and its effect happens once", { timeout: 120_000 }, async ({ python }) => {
    const out = (await faults(python, ['transaction'])).lines.at(-1)!;
    expect(out).toMatchObject({ result: { debited: 1, epoch: 1 }, fired: 1, debit_ran: 1, ledger: 1 });
    expect((out.logged as string[]).some((l) => /the COMMIT of transactional step 'debit' failed with no answer/.test(l))).toBe(true);
    expect((out.logged as string[]).some((l) => /transactional step 'debit' committed/.test(l))).toBe(true);
  });

  test('kill at transaction.before_commit ends the process with 137 before the COMMIT; the next worker runs the task once more, and only its effect stays', { timeout: 120_000 }, async ({ python, db }) => {
    const killed = await faults(python, ['kill'], 137);
    const id = killed.lines[0]!.task_id as string;
    expect(await db.query('select count(*)::int as n from public.fx_ledger where task_id = $1', [id])).toEqual([{ n: 0 }]);
    const out = (await faults(python, ['resume', id])).lines.at(-1)!;
    expect(out).toMatchObject({ result: { debited: 1, epoch: 2 }, ledger: 1, debit_ran: 1 });
  });

  // Decided: only ripresa.testing arms faults; the SDK never reads RIPRESA_FAULTS itself.
  test('a stray RIPRESA_FAULTS in a process that never calls testing.arm_from_env() arms nothing', { timeout: 120_000 }, async ({ python }) => {
    const out = (await faults(python, ['checkpoint'], 0, { RIPRESA_FAULTS: 'claim.sent:kill,complete.before_send:kill' })).lines.at(-1)!;
    expect(out).toMatchObject({ result: 42, charge_ran: 1 });
  });

  test('raise of a lost connection at renew.answer_lost: the keeper reconnects, and the attempt keeps its lease', { timeout: 120_000 }, async ({ python }) => {
    const out = (await faults(python, ['renew'])).lines.at(-1)!;
    expect(out).toMatchObject({ result: 1, fired: 1 });
    expect((out.logged as string[]).some((l) => /lease renewal failed \(attempt 1\): OperationalError/.test(l))).toBe(true);
    expect((out.logged as string[]).some((l) => /lease renewal recovered after 1 failed attempts/.test(l))).toBe(true);
  });
});
