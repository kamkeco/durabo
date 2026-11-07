// The move's statements, built once (E17, L2, round B2, item 1; 070_history.sql's history_compile):
// a final transition runs static, plan-cached statements, no EXECUTE and no catalog read; the
// statements follow the columns and members there are whenever history_mirror runs (every install
// and upgrade); and the move trigger fires last among the AFTER ROW UPDATE triggers on
// ripresa.tasks, so nothing can run on the row after it has left.

import { expect, test } from '../../fixtures/index.ts';
import { BOOM, Engine } from '../engine/helpers.ts';
import { buckets, history, place, running } from './helpers.ts';

const MOVE = ['history_move_out', 'history_members_out', 'history_task_out', 'history_members_back', 'history_task_back', 'history_locate', 'history_move_back'];

test.describe('the move: its statements', () => {
  test('a final transition runs no EXECUTE and reads no catalog: only the static functions history_compile wrote', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    // No EXECUTE in any function a final transition or a resume runs.
    const bodies = await e.query<{ f: string }>(
      `select p.proname as f from pg_proc as p
       where p.pronamespace = 'ripresa'::regnamespace and p.proname = any ($1) and p.prosrc ~* '\\mexecute\\M'`,
      [MOVE],
    );
    expect(bodies).toEqual([]);
    const { id, lease } = await running(e, 2);
    await e.query('begin');
    await e.query("set local track_functions = 'all'");
    expect(await e.complete(lease, { ok: 1 })).toBe('ok');
    const calls = await e.query<{ f: string; n: number }>(
      `select funcname as f, calls::int as n from pg_stat_xact_user_functions
       where schemaname = 'ripresa' and funcname like 'history%' order by funcname`,
    );
    await e.query('commit');
    // The catalog readers (history_columns, history_name, history_compile, history_mirror) don't run.
    // (SQL functions the planner inlines, history_cap among them, aren't counted.)
    expect(calls).toEqual([
      { f: 'history_check_signal', n: 1 },
      { f: 'history_members_out', n: 1 },
      { f: 'history_move_bytes', n: 1 },
      { f: 'history_move_out', n: 1 },
      { f: 'history_move_rows_max', n: 1 },
      { f: 'history_moving', n: 2 },
      { f: 'history_route', n: 1 },
      { f: 'history_task_out', n: 1 },
    ]);
    expect(await place(e, id)).toEqual({ place: 'bucket', state: 'succeeded', pending: false });
    expect(await history(e, id)).toMatchObject({ attempts: { live: 0, finished: 1 }, checkpoints: { live: 0, finished: 2 } });
  });

  test('a column a member gains later moves with it, out and back, once history_mirror has run', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    await e.query("alter table ripresa.checkpoints add column note text not null default 'n'");
    await e.query("alter table ripresa.tasks add column tag text default 't'");
    await e.query('select ripresa.history_mirror()');
    const { id, lease } = await running(e, 2);
    await e.query("update ripresa.checkpoints set note = 'kept' where task_id = $1", [id]);
    expect((await e.fail(lease, BOOM, false)).status).toBe('failed');
    expect(await e.query('select note from ripresa.finished_checkpoints where task_id = $1', [id])).toEqual([{ note: 'kept' }, { note: 'kept' }]);
    expect(await e.query('select tag from ripresa.finished where id = $1', [id])).toEqual([{ tag: 't' }]);
    expect((await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).s).toBe('resumed');
    expect(await e.query('select note from ripresa.checkpoints where task_id = $1', [id])).toEqual([{ note: 'kept' }, { note: 'kept' }]);
    expect(await e.query('select tag from ripresa.tasks where id = $1', [id])).toEqual([{ tag: 't' }]);
  });

  test('the move trigger is the last AFTER ROW UPDATE trigger on ripresa.tasks, and no trigger name sorts after it', async ({ db }) => {
    const e = await Engine.open(db);
    // tgtype bits: 1 row, 2 before, 16 update, 64 instead of.
    const after = await e.query<{ t: string }>(
      `select tgname as t from pg_trigger
       where tgrelid = 'ripresa.tasks'::regclass and tgtype & 1 = 1 and tgtype & 2 = 0 and tgtype & 64 = 0 and tgtype & 16 = 16
       order by tgname collate "C"`,
    );
    expect(after.at(-1)?.t).toBe('tasks_zz_final_move');
    expect(
      await e.query(`select tgname from pg_trigger where tgrelid = 'ripresa.tasks'::regclass
                     and tgname collate "C" > 'tasks_zz_final_move'`),
    ).toEqual([]);
  });
});
