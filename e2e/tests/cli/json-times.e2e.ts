// The CLI's --json documents write every time as docs/cli.md, "Output", says: UTC ISO 8601 with
// microseconds, as the engine's JSON reads write them (ripresa.iso). S10's review, F4: `schedules
// show` returned schedule(name)'s row as the driver read it, its times as JavaScript dates
// (milliseconds) and its bigint counters as strings, while `schedules list` had numbers and
// microseconds; `schedules preview` and `status`'s maintenance lag wrote milliseconds too.

import { expect, test } from '../../fixtures/index.ts';
import { cli, json } from './helpers.ts';

const ISO = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$/;

test('schedules show and preview write times and counters as schedules list does', async ({ db, procs }) => {
  await db.query(`select * from ripresa_v1.put_schedule('times', '{"every_ms": 60000, "queue": "times", "task": "job"}')`);
  const listed = json<{ schedules: Array<Record<string, unknown>> }>(await cli(procs, db, ['schedules', '--json'])).schedules[0] as Record<string, unknown>;
  const shown = json<{ schedule: Record<string, unknown>; next_fire_times: Array<{ fire_at: string }> }>(await cli(procs, db, ['schedules', 'show', 'times', '--json']));
  for (const key of ['fired', 'overlapped', 'dropped', 'next_fire_at', 'pending_fire_at', 'last_fire_at', 'last_task_id', 'missed_through', 'handled_through', 'created_at', 'updated_at']) {
    expect({ key, value: shown.schedule[key] }).toEqual({ key, value: listed[key] });
  }
  expect(shown.schedule.fired).toBe(0);
  expect(shown.schedule.created_at).toMatch(ISO);
  expect(shown.schedule.next_fire_at).toMatch(ISO);
  expect(shown.next_fire_times).toHaveLength(5);
  for (const f of shown.next_fire_times) expect(f.fire_at).toMatch(ISO);
  expect(shown.next_fire_times[0]?.fire_at).toBe(String(listed.next_fire_at));

  const preview = json<{ fire_times: Array<{ fire_at: string }> }>(await cli(procs, db, ['schedules', 'preview', 'times', '--count', '2', '--json']));
  expect(preview.fire_times.map((f) => f.fire_at)).toEqual(shown.next_fire_times.slice(0, 2).map((f) => f.fire_at));
  const spec = json<{ fire_times: Array<{ fire_at: string }> }>(await cli(procs, db, ['schedules', 'preview', '--spec', '{"every_ms": 60000}', '--count', '1', '--json']));
  expect(spec.fire_times[0]?.fire_at).toMatch(ISO);
});

test("status's maintenance lag writes its due time as the engine does", async ({ db, procs }) => {
  // A scheduled task already due: promote's lag, until a tick.
  await db.query(`select * from ripresa_v1.enqueue('times', 'job', '{}', '{"delay_ms": 1000}')`);
  await db.query("update ripresa.tasks set run_at = run_at - interval '1 hour' where queue = 'times'");
  const status = json<{ maintenance: Array<{ job: string; due_at: string }> }>(await cli(procs, db, ['status', '--json']));
  const promote = status.maintenance.find((m) => m.job === 'promote');
  expect(promote?.due_at).toMatch(ISO);
});
