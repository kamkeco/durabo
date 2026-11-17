// `tasks show` says when retention has begun deleting a task (CLI slice 8, item 3): task_detail's
// deleting (ws/tick-jobs round 4, B4-R3), set when a retention batch deleted part of a task's
// history and left its row for a later batch. From then resume and rerun treat the task as gone
// (950_admin.sql), so the operator reading it is told. At ec8eb86d the text said nothing.

import { expect, test } from '../../fixtures/index.ts';
import { claim, cli, enqueue, json } from './helpers.ts';

test('tasks show says a task retention has begun deleting is being deleted, and that resume and rerun treat it as gone, in text and JSON (CLI slice 8, item 3)', async ({ db, procs }) => {
  const ids = await enqueue(db, 'retained', 'job', 2);
  // As retention's batch leaves a task (430_tick_retention.sql, 435_purge.sql): final, in its finished
  // place (its bucket, or the overflow table), its row marked and its history perhaps partly deleted.
  // Retention marks no other task, and the catalog's S says so (final review, slice C).
  const [lease] = await claim(db, 'retained', 'job');
  const gone = lease!.task_id;
  const kept = ids.find((id) => id !== gone)!;
  await db.query("select ripresa_v1.complete($1, $2, $3, '{}')", [gone, lease!.epoch, lease!.lease_token]);
  const [marked] = await db.query<{ n: string }>(
    `with b as (update ripresa.finished set deleting = true where id = $1 returning 1),
          o as (update ripresa.finished_overflow set deleting = true where id = $1 returning 1)
     select ((select count(*) from b) + (select count(*) from o))::text as n`,
    [gone],
  );
  expect(marked?.n, 'the finished task has one row in a finished place').toBe('1');

  const text = (await cli(procs, db, ['tasks', 'show', gone as string])).stdout;
  expect(text).toMatch(/^deleting: +being deleted by retention; resume and rerun treat it as gone, and its attempts and checkpoints may be partial$/m);
  expect(json<{ task: { deleting: boolean } }>(await cli(procs, db, ['tasks', 'show', gone as string, '--json'])).task.deleting).toBe(true);

  expect((await cli(procs, db, ['tasks', 'show', kept as string])).stdout).not.toMatch(/^deleting:/m);
  expect(json<{ task: { deleting: boolean } }>(await cli(procs, db, ['tasks', 'show', kept as string, '--json'])).task.deleting).toBe(false);
});
