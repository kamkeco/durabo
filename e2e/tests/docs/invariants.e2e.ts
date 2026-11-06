// The specification's invariants page (docs/spec/invariants.md, mounted at
// reference/spec/invariants.md): every SQL check on it runs, as the page has it, against a live
// engine database, finds nothing after a legal workload, and finds rows once that database is made
// to break the invariant it checks (S1, I1 and I6 here). The workbench's own records that two checks
// read (`saved`, `wb.enqueues`) are made the way the page describes them.

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { Engine, WORKER_B } from '../engine/helpers.ts';
import { docPage, type Sample } from './support.ts';

/** A sample's statements, each with the comment lines before it; every one ends a line with `;`. */
function statements(sample: Sample): string[] {
  const parts = sample.code.split(/;[ \t]*\n/).map((s) => s.trim());
  return parts.filter((s) => s.split('\n').some((l) => l.trim() !== '' && !l.trim().startsWith('--')));
}

/**
 * Rows each statement of a sample returned. A statement the page labels planned (its comment starts
 * "-- Planned", I5's revised OI-14 form) reads columns today's engine doesn't have: it must fail on
 * exactly that (42703) while `ripresa.tasks` lacks `reset_epoch`, and find nothing once it has it.
 */
async function run(client: pg.Client, sample: Sample): Promise<(number | 'planned')[]> {
  const planned = (await client.query("select 1 from pg_attribute where attrelid = 'ripresa.tasks'::regclass and attname = 'reset_epoch'")).rows.length === 0;
  const out: (number | 'planned')[] = [];
  for (const statement of statements(sample)) {
    if (/^-- Planned/m.test(statement) && planned) {
      const error = await client.query(statement).then(
        () => null,
        (e: { code?: string }) => e,
      );
      expect(error?.code, `a planned statement fails on today's engine only for its planned columns:\n${statement}`).toBe('42703');
      out.push('planned');
    } else {
      out.push((await client.query(statement)).rows.length);
    }
  }
  return out;
}

test.describe('docs: the invariants page', () => {
  test("every SQL check on the specification's invariants page runs as written, finds nothing after a legal workload, and catches a break", async ({ db }) => {
    const page = docPage('reference/spec/invariants.md');
    const checks: [string, Sample][] = [
      ['I1', page.sample('i1')],
      ['I2', page.sample('i2')],
      ['I2 immutability', page.sample('i2-immutable')],
      ['I3', page.sample('i3')],
      ['I4', page.sample('i4')],
      ['I5', page.sample('i5')],
      ['I6', page.sample('i6')],
      ['I7', page.sample('i7')],
      ['I7 holders', page.sample('i7-holders')],
      ['I8', page.sample('i8')],
      ['I8w', page.sample('i8w')],
      ['I9', page.sample('i9')],
      ['I10', page.sample('i10')],
      ['S1-S6', page.sample('s')],
    ];
    expect(checks.map(([, s]) => s.lang)).toEqual(checks.map(() => 'sql'));
    expect(page.samples.filter((s) => s.lang === 'sql')).toHaveLength(checks.length);

    // A legal workload: finished, failed and retried, sleeping, running, ready and a rolled-back
    // enqueue, with checkpoints and a patch.
    const e = await Engine.open(db);
    const done = await e.enqueue('q', 'job', { n: 1 });
    const retried = await e.enqueue('q', 'job', { n: 2 });
    const sleeping = await e.enqueue('q', 'job', { n: 3 });
    const running = await e.enqueue('q', 'job', { n: 4 });
    const ready = await e.enqueue('q', 'job', { n: 5 });
    const a = await e.claimOne('q');
    expect(a.task_id).toBe(done);
    await e.putCheckpoint(a, 0, 'step', 'charge', { ok: { charged: true } });
    await e.complete(a, { total: 1 });
    const b = await e.claimOne('q');
    expect(b.task_id).toBe(retried);
    await e.fail(b);
    const c = await e.claimOne('q');
    expect(c.task_id).toBe(sleeping);
    await e.putCheckpoint(c, 0, 'step', 'first', { ok: 1 });
    await e.sleep(c, 1, 'nap', { delayMs: 60_000 });
    const d = await e.claimOne('q', { worker: WORKER_B });
    expect(d.task_id).toBe(running);
    await e.putCheckpoint(d, 0, 'step', 'first', { ok: 'x' });
    await e.tick();
    expect((await e.task(ready)).state).toBe('ready');

    await e.client.query('begin');
    const lost = await e.enqueue('q', 'job', { n: 6 });
    await e.client.query('rollback');
    // The workbench's records, as the page has them: the enqueues and whether each committed, and a
    // snapshot of the checkpoints.
    await e.client.query('create schema wb');
    await e.client.query('create table wb.enqueues (task_id uuid, idempotency_key text, queue text, committed boolean)');
    await e.client.query("insert into wb.enqueues select id, null, 'q', true from ripresa.tasks");
    await e.client.query("insert into wb.enqueues values ($1, null, 'q', false)", [lost]);
    await e.client.query('create temp table saved as select * from ripresa.checkpoints');

    const found: Record<string, (number | 'planned')[]> = {};
    for (const [name, sample] of checks) found[name] = await run(e.client, sample);
    expect(found, 'every statement of every check finds nothing').toEqual(Object.fromEntries(checks.map(([name]) => [name, found[name]?.map((n) => (n === 'planned' ? n : 0))])));
    expect(Object.values(found).flat().filter((n) => n !== 'planned').length).toBeGreaterThan(checks.length);

    // Each break, in a transaction rolled back after its check, shows in its query.
    const broken = async (sample: Sample, corrupt: string, params: unknown[]): Promise<number> => {
      await e.client.query('begin');
      try {
        await e.client.query(corrupt, params);
        return (await run(e.client, sample)).reduce<number>((x, y) => x + (y === 'planned' ? 0 : y), 0);
      } finally {
        await e.client.query('rollback');
      }
    };
    expect(await broken(page.sample('s'), 'update ripresa.tasks set finished_at = null where id = $1', [done]), 'S1: a final task without finished_at').toBeGreaterThan(0);
    expect(await broken(page.sample('i1'), "update ripresa.attempts set outcome = 'running' where task_id = $1", [done]), 'I1: a running attempt of a finished task').toBeGreaterThan(0);
    expect(await broken(page.sample('i6'), "update wb.enqueues set committed = true where task_id = $1", [lost]), 'I6: a committed enqueue with no task').toBeGreaterThan(0);
  });
});
