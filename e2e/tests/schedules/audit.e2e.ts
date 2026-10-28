// The audit of schedule changes names what changed, never a value: a definition holds the
// payload and the headers, and a quarantine's message can quote values. Canaries planted in each
// must never reach ripresa.audit, across create, update, reconcile, quarantine, pause, resume and
// delete.

import { expect, test } from '../../fixtures/index.ts';
import { Scheduler } from './helpers.ts';

const PAYLOAD = 'RP_PAYLOAD_CANARY_E10';
const HEADER = 'RP_HEADER_CANARY_E10';
const ERROR = 'RP_ERROR_CANARY_E10';

const secretDef = (n: number) => ({
  every_ms: 1000, queue: 'q', task: 'job',
  payload: { secret: `${PAYLOAD}-${n}` },
  options: { headers: { secret: `${HEADER}-${n}` } },
});

test.describe('the audit of schedule changes', () => {
  test('names the schedule, its owner, its state and the fields that changed, never a value', async ({ db }) => {
    const s = await Scheduler.open(db);
    expect(await s.put('canary', secretDef(1))).toMatchObject({ status: 'created' });
    expect(await s.put('canary', { ...secretDef(2), payload: null })).toMatchObject({ status: 'updated' });
    expect(await s.reconcile('app', [{ name: 'owned', ...secretDef(3) }])).toMatchObject([{ status: 'created' }]);
    expect(await s.reconcile('app', [{ name: 'owned', ...secretDef(4), grace_ms: 5000 }])).toMatchObject([{ status: 'updated' }]);

    // A quarantine whose message quotes a value, then a resume.
    await s.e.query(`create function public.leak() returns trigger language plpgsql as $$
      begin raise exception 'cannot enqueue %', '${ERROR}'; end $$`);
    await s.e.query("create trigger leak before insert on ripresa.tasks for each row when (new.headers ->> 'ripresa-schedule' = 'canary') execute function public.leak()");
    await s.advance(1000);
    expect((await s.tick()).report).toMatchObject({ quarantined: 1 });
    expect((await s.get('canary')).error).toMatchObject({ message: expect.stringContaining(ERROR) });
    await s.e.query('drop trigger leak on ripresa.tasks');
    expect(await s.resume('canary', { reason: 'fixed' })).toBe('resumed');
    expect(await s.pause('canary', { reason: 'maintenance', on_behalf_of: 'ops' })).toBe('paused');
    expect(await s.resume('canary')).toBe('resumed');
    expect(await s.reconcile('app', [])).toMatchObject([{ name: 'owned', status: 'deleted' }]);
    expect(await s.remove('canary')).toBe('deleted');

    const audit = await s.e.query<{ action: string; details: Record<string, unknown> }>(
      "select action, details from ripresa.audit where details ? 'schedule' order by at, id",
    );
    expect(audit.filter((a) => /CANARY/.test(JSON.stringify(a)))).toEqual([]);
    // Rows of one virtual instant have no order between them: compare as a set.
    expect(audit).toHaveLength(9);
    expect(audit).toEqual(expect.arrayContaining([
      { action: 'put_schedule', details: { schedule: 'canary', status: 'created', owner: null } },
      { action: 'put_schedule', details: { schedule: 'canary', status: 'updated', owner: null, state: 'active', changed: ['options', 'payload'] } },
      { action: 'put_schedule', details: { schedule: 'owned', status: 'created', owner: 'app' } },
      { action: 'put_schedule', details: { schedule: 'owned', status: 'updated', owner: 'app', state: 'active', changed: ['grace_ms', 'options', 'payload'] } },
      { action: 'resume_schedule', details: { schedule: 'canary', from: 'quarantined', reason: 'fixed', sqlstate: 'P0001' } },
      { action: 'pause_schedule', details: { schedule: 'canary', from: 'active', reason: 'maintenance' } },
      { action: 'resume_schedule', details: { schedule: 'canary', from: 'paused', reason: null, sqlstate: null } },
      { action: 'delete_schedule', details: { schedule: 'owned', owner: 'app', via: 'reconcile_schedules' } },
      { action: 'delete_schedule', details: { schedule: 'canary', owner: null, reason: null } },
    ]));
  });
});
