// The move (E17, L2, P1; docs/design/upgrades-and-history.md, "P1. A final transition moves a task
// while others look it up", and the build's item 2; 070_history.sql): every final transition sets
// its state on the active row, so E18 counts it there with its provenance, then moves the task with
// as much of its history as fits 1 MiB and 500 rows into its bucket, the rest pending; resume moves
// it back, the reinsertion uncounted and the update to ready counted as the resume; the deferred
// check refuses a final row left in ripresa.tasks; the marker is the engine's alone.

import { expect, test } from '../../fixtures/index.ts';
import { BOOM, CAPS, Engine, sqlError } from '../engine/helpers.ts';
import { buckets, deltas, history, place, running } from './helpers.ts';
import { expectBlocked } from "../../support/sessions.ts";
import { waitUntil } from "../../support/wait.ts";

const resume = async (e: Engine, id: string) => (await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).s;

test.describe('the move (P1)', () => {
  test('a completion moves the task and its history into its bucket; E18 counts one transition and no delete', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const { id, lease } = await running(e, 3);
    expect(await e.complete(lease, { ok: 1 })).toBe('ok');
    expect(await place(e, id)).toEqual({ place: 'bucket', state: 'succeeded', pending: false });
    expect(await history(e, id)).toMatchObject({ attempts: { live: 0, finished: 1 }, checkpoints: { live: 0, finished: 3 } });
    expect(
      await e.one('select f.bucket_at = f.expire_at as at_expiry, b.lo <= f.expire_at and f.expire_at < b.hi as in_bucket, f.row_delete from ripresa.finished as f join ripresa.history_buckets as b on b.id = f.bucket where f.id = $1', [id]),
    ).toEqual({ at_expiry: true, in_bucket: true, row_delete: false });
    expect(await deltas(e)).toEqual(['->ready:c', 'ready>running:C', 'running>succeeded:s']);
  });

  test('every final transition moves its task: fail, cancel, a deadline by tick, and a claim past its deadline', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const failed = await running(e, 1);
    expect((await e.fail(failed.lease, BOOM, false)).status).toBe('failed');
    const cancelled = await e.enqueue('q', 'job', {});
    expect(await e.cancel(cancelled)).toBe('cancelled');
    const late = await e.enqueue('q', 'job', {}, { deadlines: { start_ms: 1000 } });
    const lateTick = await e.enqueue('q', 'job', {}, { deadlines: { total_ms: 1000 }, run_at: new Date(e.now.getTime() + 3_600_000).toISOString() });
    await e.advance(2000);
    expect(await e.claim('q', { caps: CAPS })).toEqual([]);
    await e.tick(60_000);
    const places: Record<string, string> = {};
    for (const [name, id] of Object.entries({ failed: failed.id, cancelled, late, lateTick })) places[name] = `${(await place(e, id)).place} ${(await place(e, id)).state}`;
    expect(places).toEqual({ failed: 'bucket failed', cancelled: 'bucket cancelled', late: 'bucket failed', lateTick: 'bucket failed' });
    expect(await e.query("select count(*)::int as n from ripresa.tasks where state in ('succeeded', 'failed', 'cancelled')")).toEqual([{ n: 0 }]);
    // cancel of a finished task answers from the finished row.
    expect(await e.cancel(cancelled)).toBe('already_finished');
  });

  test('resume moves the task and its history back; E18 counts the resume, not the reinsertion', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const { id, lease } = await running(e, 2);
    expect((await e.fail(lease, BOOM, false)).status).toBe('failed');
    expect((await place(e, id)).place).toBe('bucket');
    const before = (await deltas(e)).length;
    expect(await resume(e, id)).toBe('resumed');
    expect(await place(e, id)).toEqual({ place: 'active', state: 'ready', pending: false });
    expect(await history(e, id)).toMatchObject({ attempts: { live: 1, finished: 0 }, checkpoints: { live: 2, finished: 0 } });
    expect((await deltas(e)).slice(before)).toEqual(['failed>ready:R']);
    // It finishes again and moves again.
    const again = await e.claimOne('q', { caps: CAPS });
    expect(await e.complete(again, null)).toBe('ok');
    expect(await place(e, id)).toEqual({ place: 'bucket', state: 'succeeded', pending: false });
    expect(await history(e, id)).toMatchObject({ attempts: { live: 0, finished: 2 }, checkpoints: { live: 0, finished: 2 } });
  });

  test('a finish and a resume in one transaction commit, with one transition and one resume counted', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const { id, lease } = await running(e, 1);
    const before = (await deltas(e)).length;
    await e.query('begin');
    expect((await e.fail(lease, BOOM, false)).status).toBe('failed');
    expect(await resume(e, id)).toBe('resumed');
    await e.query('commit');
    expect(await place(e, id)).toEqual({ place: 'active', state: 'ready', pending: false });
    expect(await history(e, id)).toMatchObject({ checkpoints: { live: 1, finished: 0 } });
    expect((await deltas(e)).slice(before)).toEqual(['running>failed:f', 'failed>ready:R']);
  });

  test('SET CONSTRAINTS ALL IMMEDIATE before and after an engine call: the finish commits', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const a = await running(e, 1);
    await e.query('begin');
    await e.query('set constraints all immediate');
    expect(await e.complete(a.lease, null)).toBe('ok');
    await e.query('set constraints all immediate');
    await e.query('commit');
    expect((await place(e, a.id)).place).toBe('bucket');
    // And a finish and a resume under it.
    const b = await running(e, 1);
    await e.query('begin');
    await e.query('set constraints all immediate');
    expect((await e.fail(b.lease, BOOM, false)).status).toBe('failed');
    expect(await resume(e, b.id)).toBe('resumed');
    await e.query('commit');
    expect((await place(e, b.id)).state).toBe('ready');
  });

  test('a final update without the move is refused, at commit or, immediate, at the update', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const id = await e.enqueue('q', 'job', {});
    await e.query('alter table ripresa.tasks disable trigger tasks_zz_final_move');
    await e.query('begin');
    await e.query("update ripresa.tasks set state = 'cancelled', entered_by = 'X', finished_at = ripresa.now(), expire_at = ripresa.now() where id = $1", [id]);
    expect((await sqlError(e.query('commit')))?.code).toBe('23514');
    // tasks_final_defer defers it at the update, so the immediate check is the caller's next SET.
    await e.query('begin');
    await e.query("update ripresa.tasks set state = 'cancelled', entered_by = 'X', finished_at = ripresa.now(), expire_at = ripresa.now() where id = $1", [id]);
    expect((await sqlError(e.query('set constraints all immediate')))?.code).toBe('23514');
    await e.query('rollback');
    expect((await place(e, id)).state).toBe('ready');
  });

  test('a history over the bounds moves 500 rows and leaves the rest pending, readable over both places', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const { id, lease } = await running(e, 600);
    expect(await e.complete(lease, null)).toBe('ok');
    expect(await place(e, id)).toEqual({ place: 'bucket', state: 'succeeded', pending: true });
    // The oldest 500 checkpoints; the move stops there, so the attempt stays live beside the rest.
    expect(await history(e, id)).toMatchObject({ attempts: { live: 1, finished: 0 }, checkpoints: { live: 100, finished: 500 } });
    expect(
      await e.one<{ lo: number; hi: number }>('select min(seq) as lo, max(seq) as hi from ripresa.finished_checkpoints where task_id = $1', [id]),
    ).toEqual({ lo: 0, hi: 499 });
    expect(await e.query('select m.bucket = f.bucket as same from ripresa.history_moves as m join ripresa.finished as f on f.id = m.task_id where m.task_id = $1', [id])).toEqual([{ same: true }]);
    // One statement over both places reads all 600, each once.
    expect(
      await e.one(`select count(*)::int as n, count(distinct seq)::int as d from (
                     select seq from ripresa.checkpoints where task_id = $1
                     union all select seq from ripresa.finished_checkpoints where task_id = $1) as c`, [id]),
    ).toEqual({ n: 600, d: 600 });
    // A large row counts by its size: 2 checkpoints of 600 KiB pass the 1 MiB bound after one.
    const big = await running(e, 0);
    await e.query(`insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
                   select $1, g, 'step', 's', jsonb_build_object('outcome', 'value', 'value', repeat('x', 600 * 1024)), $2, ripresa.now()
                   from generate_series(0, 1) as g`, [big.id, big.lease.epoch]);
    expect(await e.complete(big.lease, null)).toBe('ok');
    expect(await history(e, big.id)).toMatchObject({ checkpoints: { live: 1, finished: 1 }, attempts: { live: 1, finished: 0 } });
    // Resume moves back what moved; the pending rows are live already.
    const failedBig = await running(e, 600);
    expect((await e.fail(failedBig.lease, BOOM, false)).status).toBe('failed');
    expect(await resume(e, failedBig.id)).toBe('resumed');
    expect(await history(e, failedBig.id)).toMatchObject({ checkpoints: { live: 600, finished: 0 } });
    expect(await e.query('select 1 from ripresa.history_moves where task_id = $1', [failedBig.id])).toEqual([]);
    expect(await place(e, failedBig.id)).toEqual({ place: 'active', state: 'ready', pending: false });
  });

  test('an exact repeat of a finishing call after a lost answer is answered from the finished row', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const a = await running(e, 0);
    expect(await e.complete(a.lease, { r: 1 })).toBe('ok');
    expect(await e.complete(a.lease, { r: 1 })).toBe('ok');
    expect(await e.complete(a.lease, { r: 2 })).toBe('lease_lost');
    const b = await running(e, 0);
    expect((await e.fail(b.lease, BOOM, false)).status).toBe('failed');
    expect((await e.fail(b.lease, BOOM, false)).status).toBe('failed');
  });

  test('without a bucket, a final task goes to the overflow table with its history left live, and resumes', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    // The fake clock (2030) is past every bucket the install made.
    const { id, lease } = await running(e, 2);
    expect((await e.fail(lease, BOOM, false)).status).toBe('failed');
    expect(await place(e, id)).toEqual({ place: 'overflow', state: 'failed', pending: false });
    expect(await history(e, id)).toMatchObject({ checkpoints: { live: 2, finished: 0 } });
    expect(await e.query('select 1 from ripresa.retention_due where task_id = $1', [id])).toHaveLength(1);
    expect((await e.fail(lease, BOOM, false)).status).toBe('failed');
    expect(await resume(e, id)).toBe('resumed');
    expect(await place(e, id)).toEqual({ place: 'active', state: 'ready', pending: false });
    expect(await e.query('select 1 from ripresa.retention_due where task_id = $1', [id])).toEqual([]);
  });

  test('a task marked deleting is refused by resume and rerun', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const { id, lease } = await running(e, 1);
    expect((await e.fail(lease, BOOM, false)).status).toBe('failed');
    expect((await e.one<{ status: string }>('select status from ripresa_v1.rerun($1)', [id])).status).toBe('rerun');
    await e.query('update ripresa.finished set deleting = true where id = $1', [id]);
    expect(await resume(e, id)).toBe('not_found');
    expect((await e.one<{ status: string }>('select status from ripresa_v1.rerun($1)', [id])).status).toBe('not_found');
    expect((await place(e, id)).place).toBe('bucket');
  });

  test('a rerun that waits for a resume moving its task back finds the task, not a missing one (review A2)', async ({ db }) => {
    // rerun found no active row, then waited for the finished row's lock, which a resume moving the
    // task back holds until it commits; after the commit that row is gone. Looking in each place once,
    // rerun answered not_found for a task that exists, ready. It looks again, as resume and cancel do,
    // until one statement over both places answers: not_finished under READ COMMITTED; under
    // REPEATABLE READ and SERIALIZABLE its snapshot predates the resume, so the lock raises 40001.
    const e = await Engine.open(db);
    const other = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const resumer = await e.pid();
    const rerunner = await other.pid();
    const seen: Record<string, unknown> = {};
    const want: Record<string, unknown> = {};
    for (const level of ['read committed', 'repeatable read', 'serializable']) {
      const id = await e.enqueue('q', 'job', {});
      expect(await e.cancel(id)).toBe('cancelled');
      expect((await place(e, id)).place).toBe('bucket');
      await e.query('begin isolation level read committed');
      expect(await resume(e, id)).toBe('resumed');
      await other.query(`begin isolation level ${level}`);
      const rerun = other.query<{ status: string; task_id: string | null }>('select status, task_id from ripresa_v1.rerun($1)', [id]);
      rerun.catch(() => {});
      await expectBlocked(db, rerunner, { by: resumer }, 'the rerun');
      await e.query('commit');
      const answer = await rerun.then(
        (rows) => rows,
        (err: { code?: string }) => err.code ?? String(err),
      );
      await other.query(typeof answer === 'string' ? 'rollback' : 'commit');
      const again = await other.query<{ status: string }>('select status from ripresa_v1.rerun($1)', [id]);
      seen[level] = { answer, state: (await e.task(id)).state, again: again.map((r) => r.status) };
      want[level] = {
        answer: level === 'read committed' ? [{ status: 'not_finished', task_id: null }] : '40001',
        state: 'ready',
        again: ['not_finished'],
      };
    }
    expect(seen).toEqual(want);
  });

  test("a resume of a final parent and the cascade clearing the parent's flag don't deadlock (review A5)", async ({ db }) => {
    // The soak's deadlock: tick's cascade took a final parent's final_parents row (cascade_done) and
    // then waited for its finished row to clear the flag (cascade_clear_rows), while a resume held the
    // finished row (history_locate) and then waited for the final_parents row to delete it
    // (history_move_back). resume now takes the final_parents row first, the cascade's order.
    // Forced: a holder keeps the parent's finished checkpoints, so a resume that took the finished
    // row stops inside its move back; tick runs; then the holder lets the resume go on.
    const e = await Engine.open(db);
    const resumer = await Engine.open(db);
    const ticker = await Engine.open(db);
    const holder = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const { id: parent, lease } = await running(e, 1);
    await e.one("select child_id from ripresa_v1.spawn($1, $2, $3, 1, 'c', 'job', '{}', '{}')", [lease.task_id, lease.epoch, lease.lease_token]);
    expect(await e.complete(await e.claimOne())).toBe('ok');
    expect((await e.fail(lease, BOOM, false)).status).toBe('failed'); // resumable
    expect((await place(e, parent)).place).toBe('bucket');
    expect(await e.query('select 1 from ripresa.final_parents where task_id = $1', [parent])).toHaveLength(1);
    expect((await history(e, parent)).checkpoints).toEqual({ live: 0, finished: 2 });

    const [resumerPid, tickerPid, holderPid] = [await resumer.pid(), await ticker.pid(), await holder.pid()];
    await holder.query('begin');
    await holder.query('select 1 from ripresa.finished_checkpoints where task_id = $1 for update', [parent]);
    await resumer.query('begin isolation level read committed');
    const resumed = resumer.query<{ s: string }>('select ripresa_v1.resume($1) as s', [parent]);
    resumed.catch(() => {});
    await expectBlocked(db, resumerPid, { by: holderPid }, 'the resume');
    // tick, at READ COMMITTED: it either finishes or waits for the resume (before the fix it waited
    // in cascade_clear_rows, holding the parent's final_parents row).
    await ticker.query('begin isolation level read committed');
    const ticked = ticker.query('select * from ripresa_v1.tick(null, 60000)');
    ticked.catch(() => {});
    let tickDone = false;
    void ticked.then(
      () => (tickDone = true),
      () => (tickDone = true),
    );
    await waitUntil(
      async () =>
        tickDone ||
        (await e.one<{ b: boolean }>('select $1::int = any (pg_blocking_pids($2)) as b', [resumerPid, tickerPid])).b ||
        undefined,
      'the tick finishes or waits for the resume',
    );
    await holder.query('rollback');
    const outcome = async (p: Promise<unknown>) =>
      p.then(
        () => 'ok',
        (err: { code?: string }) => err.code ?? String(err),
      );
    const [resumeOutcome, tickOutcome] = await Promise.all([outcome(resumed), outcome(ticked)]);
    await resumer.query(resumeOutcome === 'ok' ? 'commit' : 'rollback');
    await ticker.query(tickOutcome === 'ok' ? 'commit' : 'rollback');
    expect({ resume: resumeOutcome, tick: tickOutcome, answer: resumeOutcome === 'ok' ? (await resumed)[0]?.s : null }).toEqual({
      resume: 'ok',
      tick: 'ok',
      answer: 'resumed',
    });
    expect(await place(e, parent)).toMatchObject({ place: 'active', state: 'ready' });
    expect(await e.query('select 1 from ripresa.final_parents where task_id = $1', [parent])).toEqual([]);
  });

  test('a caller setting ripresa.moving changes nothing: every public entry starts with it empty, and gets it back', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    expect(
      await e.query(`select p.oid::regprocedure::text as f from pg_proc as p where p.pronamespace = 'ripresa_v1'::regnamespace
                     and not coalesce('ripresa.moving=' = any (p.proconfig), false)`),
    ).toEqual([]);
    const { id, lease } = await running(e, 1);
    await e.query("select set_config('ripresa.moving', $1, false)", [id]);
    const before = (await deltas(e)).length;
    expect((await e.fail(lease, BOOM, false)).status).toBe('failed');
    expect(await resume(e, id)).toBe('resumed');
    expect((await deltas(e)).slice(before)).toEqual(['running>failed:f', 'failed>ready:R']);
    expect((await e.one<{ m: string }>("select current_setting('ripresa.moving') as m")).m).toBe(id);
    // The internal move code is no role's: the lock-down left PUBLIC no EXECUTE on it.
    expect(
      await e.query(`select 1 from pg_proc where oid = 'ripresa.history_move_out(uuid)'::regprocedure
                     and has_function_privilege('public', oid, 'execute')`),
    ).toEqual([]);
  });
});
