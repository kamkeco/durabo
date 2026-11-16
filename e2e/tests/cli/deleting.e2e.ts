// `tasks show` says when retention has begun deleting a task (CLI slice 8, item 3): task_detail's
// deleting (ws/tick-jobs round 4, B4-R3), set when a retention batch deleted part of a task's
// history and left its row for a later batch. From then resume and rerun treat the task as gone
// (950_admin.sql), so the operator reading it is told. At ec8eb86d the text said nothing.

import { expect, test } from '../../fixtures/index.ts';
import { cli, enqueue, json } from './helpers.ts';

test('tasks show says a task retention has begun deleting is being deleted, and that resume and rerun treat it as gone, in text and JSON (CLI slice 8, item 3)', async ({ db, procs, invariants }) => {
  invariants.optOut('marks a ready task deleting by UPDATE, where retention marks only a final task (S)', ['S']);
  const [gone, kept] = await enqueue(db, 'retained', 'job', 2);
  // As retention's batch leaves it (430_tick_retention.sql): the row marked, its history partly deleted.
  await db.query('update ripresa.tasks set deleting = true where id = $1', [gone]);

  const text = (await cli(procs, db, ['tasks', 'show', gone as string])).stdout;
  expect(text).toMatch(/^deleting: +being deleted by retention; resume and rerun treat it as gone, and its attempts and checkpoints may be partial$/m);
  expect(json<{ task: { deleting: boolean } }>(await cli(procs, db, ['tasks', 'show', gone as string, '--json'])).task.deleting).toBe(true);

  expect((await cli(procs, db, ['tasks', 'show', kept as string])).stdout).not.toMatch(/^deleting:/m);
  expect(json<{ task: { deleting: boolean } }>(await cli(procs, db, ['tasks', 'show', kept as string, '--json'])).task.deleting).toBe(false);
});
