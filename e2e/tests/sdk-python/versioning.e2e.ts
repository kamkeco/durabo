// Changing workflow code in the Python SDK (E11; docs/design/versioning.md, sections 2.1, 2.3 and 2.6;
// core contract, "Changing workflow code (E11)"): ctx.patched against real histories, the deploy
// simulated between attempts by swapping workers (e2e/workers/python/versioning.py, one deploy each);
// reordered, renamed and removed steps caught with the exact reason; a patch recorded out of order
// caught by the engine's conflict; several versions of a task served by one worker; VersionDrained
// for RP004 from enqueue, enqueue_many, spawn and continue_as_new.

import { expect, test } from '../../fixtures/index.ts';
import type { ManagedProcess, TestDb } from '../../fixtures/index.ts';
import { enqueue, fxSummary, taskRow, taskState, waitForEffect } from './support.ts';

const Q = 'versioning';
const ONCE = { max_attempts: 1 };

function go(db: TestDb, id: string): Promise<unknown> {
  return db.query(`select ripresa_v1.send($1::jsonb, 'go', '{}'::jsonb)`, [JSON.stringify({ task_id: id })]);
}

function patches(db: TestDb, id: string): Promise<Array<{ seq: number; name: string; value: unknown }>> {
  return db.query(`select seq, name, value from ripresa_test.checkpoints where task_id = $1 and kind = 'patch' order by seq desc`, [id]);
}

async function waiting(db: TestDb, ...ids: string[]): Promise<void> {
  for (const id of ids) await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('waiting');
}

async function finished(db: TestDb, state: string, ...ids: string[]): Promise<void> {
  for (const id of ids) await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe(state);
}

test.describe('python sdk: changing workflow code (E11)', () => {
  test('ctx.patched against real histories: each deploy replays what the one before recorded', { timeout: 180_000 }, async ({ db, fx, python }) => {
    const deploy = (code: string): Promise<ManagedProcess> =>
      python.spawn('versioning.py', ['worker', code], { name: `deploy-${code}`, ready: /ripresa\.worker: worker \S+ started/ });
    const stop = async (w: ManagedProcess): Promise<void> => {
      expect((await w.terminate({ timeoutMs: 30_000 })).forced).toBe(false);
    };

    // Deploy "old": no patches. Each task records its steps and waits.
    let worker = await deploy('old');
    const checkoutOld = await enqueue(db, Q, 'checkout', {});
    const lateOld = await enqueue(db, Q, 'late', {});
    const auditOld = await enqueue(db, Q, 'audit', {});
    const twoOld = await enqueue(db, Q, 'two', {});
    const reorder = await enqueue(db, Q, 'reorder', {});
    const rename = await enqueue(db, Q, 'rename', {});
    const remove = await enqueue(db, Q, 'remove', {});
    await waiting(db, checkoutOld, lateOld, auditOld, twoOld, reorder, rename, remove);
    await stop(worker);

    // Deploy "mid": patch p1 around two's first step.
    worker = await deploy('mid');
    const twoMid = await enqueue(db, Q, 'two', {});
    await waiting(db, twoMid);
    expect(await patches(db, twoMid)).toEqual([{ seq: -1, name: 'p1', value: { seq: 0 } }]);
    await stop(worker);

    // Deploy "new": every patch. New tasks take every patch, recorded with the seq k each was taken at.
    worker = await deploy('new');
    const checkoutNew = await enqueue(db, Q, 'checkout', {});
    const auditNew = await enqueue(db, Q, 'audit', {});
    const twoNew = await enqueue(db, Q, 'two', {});
    const twice = await enqueue(db, Q, 'twice', {});
    const retire = await enqueue(db, Q, 'checkout', {});
    await waiting(db, checkoutNew, auditNew, twoNew, twice, retire);
    expect(await patches(db, checkoutNew)).toEqual([{ seq: -1, name: 'cents', value: { seq: 1 } }]);
    expect(await patches(db, auditNew)).toEqual([{ seq: -1, name: 'drop-audit', value: { seq: 1 } }]);
    expect(await patches(db, twoNew)).toEqual([{ seq: -1, name: 'p1', value: { seq: 0 } }, { seq: -2, name: 'p2', value: { seq: 1 } }]);
    expect(await patches(db, twice)).toEqual([{ seq: -1, name: 'm', value: { seq: 0 } }]);

    // The deploy happens: every waiting task replays under "new".
    for (const id of [checkoutOld, lateOld, auditOld, twoOld, twoMid, checkoutNew, auditNew, twoNew, twice, reorder, rename, remove]) await go(db, id);
    await finished(db, 'succeeded', checkoutOld, lateOld, auditOld, twoOld, twoMid, checkoutNew, auditNew, twoNew, twice);
    await finished(db, 'quarantined', reorder, rename, remove);

    // Tasks already past the point keep the old path: no patch recorded, the old step replayed from its record.
    expect((await taskRow(db, checkoutOld)).result).toEqual({ charge: 'charge' });
    expect(await patches(db, checkoutOld)).toEqual([]);
    expect(await fxSummary(fx, checkoutOld)).toEqual({ 'reserve/done@1': 1, 'charge/done@1': 1, 'ship/done@2': 1 });
    // One that hadn't reached it takes the new path, the patch recorded with k past the history.
    expect((await taskRow(db, lateOld)).result).toEqual({ charge: 'charge-cents' });
    expect(await patches(db, lateOld)).toEqual([{ seq: -1, name: 'cents', value: { seq: 2 } }]);
    // A removed operation: the old history replays it (its effect once), a new run skips it.
    expect((await taskRow(db, auditOld)).result).toEqual({ audited: true });
    expect(await fxSummary(fx, auditOld)).toEqual({ 'reserve/done@1': 1, 'audit/done@1': 1, 'done/done@2': 1 });
    expect((await taskRow(db, auditNew)).result).toEqual({ audited: false });
    expect(await fxSummary(fx, auditNew)).toEqual({ 'reserve/done@1': 1, 'done/done@2': 1 });
    // Two patches, replayed from histories with neither, p1 only, and both.
    expect((await taskRow(db, twoOld)).result).toEqual(['a', 'b']);
    expect(await patches(db, twoOld)).toEqual([]);
    expect((await taskRow(db, twoMid)).result).toEqual(['a1', 'b']);
    expect(await patches(db, twoMid)).toEqual([{ seq: -1, name: 'p1', value: { seq: 0 } }]);
    expect((await taskRow(db, twoNew)).result).toEqual(['a1', 'b2']);
    // The decision replays: answered true from the record, with no second row.
    expect((await taskRow(db, checkoutNew)).result).toEqual({ charge: 'charge-cents' });
    expect(await patches(db, checkoutNew)).toHaveLength(1);
    expect(await fxSummary(fx, checkoutNew)).toEqual({ 'reserve/done@1': 1, 'charge-cents/done@1': 1, 'ship/done@2': 1 });
    // Memoized within the attempt, and the same answer on replay: one record.
    expect((await taskRow(db, twice)).result).toEqual([true, true, true]);
    expect(await patches(db, twice)).toHaveLength(1);

    // Reordered, renamed and removed steps: quarantined with exactly the contract's reason.
    const reason = (seq: number, replayed: string, recorded: string): unknown => ({
      type: 'nondeterminism', seq, replayed: { kind: 'step', name: replayed }, recorded: { kind: 'step', name: recorded },
      message: `replay diverged at seq ${seq}: the code ran step '${replayed}', the history has step '${recorded}' there`,
    });
    expect((await taskRow(db, reorder)).error).toEqual(reason(0, 'b', 'a'));
    expect((await taskRow(db, rename)).error).toEqual(reason(1, 'bb', 'b'));
    expect((await taskRow(db, remove)).error).toEqual(reason(1, 'c', 'b'));

    // Deploy "retired": the patch call and the old branch deleted; a run that took it replays unchanged.
    await stop(worker);
    worker = await deploy('retired');
    await go(db, retire);
    await finished(db, 'succeeded', retire);
    expect((await taskRow(db, retire)).result).toEqual({ charge: 'charge-cents' });
    expect(await patches(db, retire)).toEqual([{ seq: -1, name: 'cents', value: { seq: 1 } }]);
    expect(await fxSummary(fx, retire)).toEqual({ 'reserve/done@1': 1, 'charge-cents/done@1': 1, 'ship/done@2': 1 });
  });

  test('a patch recorded after the next operation is caught by the engine\'s conflict, naming the operation recorded', { timeout: 60_000 }, async ({ db, python }) => {
    await python.spawn('versioning.py', ['worker', 'late'], { name: 'deploy-late', ready: /ripresa\.worker: worker \S+ started/ });
    const id = await enqueue(db, Q, 'checkout', {});
    await finished(db, 'quarantined', id);
    expect((await taskRow(db, id)).error).toEqual({
      type: 'nondeterminism', seq: 1, replayed: { kind: 'patch', name: 'cents' }, recorded: { kind: 'step', name: 'charge-cents' },
      message: "replay diverged at seq 1: the code ran patch 'cents', the history has step 'charge-cents' there: the patch was taken before seq 1, and the history holds this operation at seq 1",
    });
    expect(await patches(db, id)).toEqual([]);
  });

  test('a patch id is checked first (the name rule, the SDK\'s prefix), and refused inside a step\'s function', { timeout: 60_000 }, async ({ db, python }) => {
    await python.spawn('versioning.py', ['worker', 'new'], { name: 'deploy-new', ready: /ripresa\.worker: worker \S+ started/ });
    const id = await enqueue(db, Q, 'bad_patch', {});
    await finished(db, 'succeeded', id);
    const result = (await taskRow(db, id)).result as Record<string, unknown>;
    expect(Object.keys(result).sort()).toEqual(['', 'has space', 'inside_step', 'ripresa:mi', 'xxxxxxxxxx']);
    expect(result['ripresa:mi']).toBe("patch id: ids starting with 'ripresa:' are reserved for the SDK");
    expect(result['has space']).toMatch(/^patch id: is not a valid name/);
    expect(result.inside_step).toEqual(['RipresaError']);
    expect(await patches(db, id)).toEqual([]);
  });

  test('an engine conflict, which names nothing, is reported with the checkpoint the history holds', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.spawn('versioning.py', ['worker', 'new'], { name: 'deploy-new', ready: /ripresa\.worker: worker \S+ started/ });
    const id = await enqueue(db, Q, 'intruder', { secs: 2 }, ONCE);
    await waitForEffect(fx, id, 'slow', { phase: 'start' });
    // Behind the worker's back, while the step's function runs: another operation at its seq.
    await db.query(`insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at) values ($1, 0, 'step', 'intruder', '{"ok": 1}', 1, now())`, [id]);
    await finished(db, 'quarantined', id);
    expect((await taskRow(db, id)).error).toEqual({
      type: 'nondeterminism', seq: 0, replayed: { kind: 'step', name: 'slow' }, recorded: { kind: 'step', name: 'intruder' },
      message: "replay diverged at seq 0: the code ran step 'slow', the history has step 'intruder' there: another operation holds this seq",
    });
  });

  test('one worker serves two versions of a task, each claim running its version\'s handler', { timeout: 60_000 }, async ({ db, python }) => {
    await python.spawn('versioning.py', ['worker', 'new'], { name: 'deploy-new', ready: /ripresa\.worker: worker \S+ started/ });
    const v1 = await enqueue(db, Q, 'job', {}, { handler_version: 1 });
    const v2 = await enqueue(db, Q, 'job', {}, { handler_version: 2 });
    await finished(db, 'succeeded', v1, v2);
    expect((await taskRow(db, v1)).result).toEqual({ version: 1 });
    expect((await taskRow(db, v2)).result).toEqual({ version: 2 });
    const caps = await db.query<{ capabilities: Array<{ task: string; version: number }> }>('select capabilities from ripresa.workers');
    expect(caps).toHaveLength(1);
    expect(caps[0]?.capabilities).toEqual(expect.arrayContaining([{ task: 'job', version: 1 }, { task: 'job', version: 2 }, { task: 'cont', version: 1 }, { task: 'cont', version: 2 }]));
  });

  test('a drained version raises VersionDrained from enqueue, enqueue_many and the sync facade; a repeated key still returns its task', { timeout: 60_000 }, async ({ db, python }) => {
    const kept = await enqueue(db, Q, 'job', {}, { handler_version: 1, idempotency_key: 'k1' });
    expect(await db.one<{ s: string }>(`select ripresa_v1.drain_version($1, 'job', 1) as s`, [Q])).toEqual({ s: 'draining' });
    const done = await python.run('versioning.py', ['drained'], { name: 'drained' });
    expect(done.code, done.process.output()).toBe(0);
    const out = JSON.parse(done.stdout.trim().split('\n').at(-1) ?? '{}') as Record<string, unknown>;
    expect(out).toMatchObject({
      highest: 2,
      registered: expect.arrayContaining([['job', 1], ['job', 2]]),
      enqueue: {
        type: 'VersionDrained', stored: 'version_drained', retryable: false,
        message: `version drained: queue ${Q} task job version 1 takes no new tasks (SQLSTATE RP004)`,
      },
      batch: 'refused',
      sync: 'refused',
      repeat: { task_id: kept, created: false },
    });
    const made = await db.query<{ handler_version: number; n: number }>(
      `select handler_version, count(*)::int as n from ripresa_test.tasks where queue = $1 and task = 'job' group by 1 order by 1`, [Q]);
    expect(made).toEqual([{ handler_version: 1, n: 1 }, { handler_version: 2, n: 1 }]);
  });

  test('a spawn of a drained version spends the attempt; continue_as_new into one is refused and goes on into another', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const cont = await enqueue(db, Q, 'cont', {}, { handler_version: 1 });
    for (const task of ['job', 'cont']) await db.query(`select ripresa_v1.drain_version($1, $2, 1)`, [Q, task]);
    await python.spawn('versioning.py', ['worker', 'new'], { name: 'deploy-new', ready: /ripresa\.worker: worker \S+ started/ });
    const caught = await enqueue(db, Q, 'parent', {});
    const uncaught = await enqueue(db, Q, 'parent_uncaught', {});
    await finished(db, 'succeeded', caught, cont);
    await finished(db, 'failed', uncaught);
    expect((await taskRow(db, caught)).result).toEqual({ spawn: 'VersionDrained', after: 'refused' });
    // Stored as version_drained and not retried: one failed attempt of the five allowed.
    const failed = await taskRow(db, uncaught);
    expect(failed.error?.type).toBe('version_drained');
    expect(failed.failures).toBe(1);
    expect((await taskRow(db, cont)).result).toEqual({ version: 2, run: 2 });
    const refused = (await fx.entries(`${cont}/refused`, { phase: 'done' }))[0];
    expect(refused?.detail).toEqual({ type: 'VersionDrained', retryable: false });
    expect(await fxSummary(fx, caught)).toEqual({});
  });
});
