// The audit's order (contract, "Roles, privileges and audit (E20)"; E19 Done-when 2: an operator
// reads every administrative action in the order it happened). `at` is the statement's start,
// equal for every action of one statement and under the test clock, and an id's random bits
// order the ids of one millisecond at random (ripresa.uuidv7, 000_schemas.sql), so neither orders
// two actions; each row's `seq` does (FT, item 2: tests/agents/log.e2e.ts read put_queue's audit
// `order by at, id` and got its last two rows swapped).

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from './helpers.ts';

test.describe('the audit order', () => {
  test('audited calls in one transaction, in one millisecond, read back in the order they happened, in the rows and in task_detail', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    // The rows before this test's: the template's install (migrate_install).
    const base = (await e.one<{ s: string }>('select coalesce(max(seq), 0)::text as s from ripresa.audit')).s;
    // 40 settings changes and 20 cancels and resumes of one task, all in one statement: one `at`,
    // ids a few milliseconds apart at most.
    await e.query(`do $$
      declare i int;
      begin
        for i in 1 .. 40 loop
          perform ripresa_v1.put_queue('q', jsonb_build_object('max_log_entries', i));
        end loop;
        for i in 1 .. 10 loop
          perform ripresa_v1.cancel('${id}', jsonb_build_object('on_behalf_of', 'cancel-' || i));
          perform set_config('ripresa.on_behalf_of', 'resume-' || i, true);
          perform ripresa_v1.resume('${id}');
        end loop;
      end $$`);
    expect((await e.one<{ n: number }>('select count(distinct at)::int as n from ripresa.audit where seq > $1', [base])).n).toBe(1);

    const settings = await e.query<{ to: number }>(
      "select (details -> 'changes' -> 'max_log_entries' ->> 'to')::int as to from ripresa.audit where action = 'put_queue' order by seq");
    expect(settings.map((r) => r.to)).toEqual(Array.from({ length: 40 }, (_, i) => i + 1));

    const expected = Array.from({ length: 10 }, (_, i) => [`cancel:cancel-${i + 1}`, `resume:resume-${i + 1}`]).flat();
    const rows = await e.query<{ a: string }>(
      "select action || ':' || on_behalf_of as a from ripresa.audit where task_id = $1 order by seq", [id]);
    expect(rows.map((r) => r.a)).toEqual(expected);
    // The operator's read: task_detail's entries, in the same order.
    const detail = (await e.one<{ d: { audit: Array<{ action: string; on_behalf_of: string }> } }>(
      'select ripresa_v1.task_detail($1) as d', [id])).d;
    expect(detail.audit.map((a) => `${a.action}:${a.on_behalf_of}`)).toEqual(expected);
    // The total order is the rows' own: later rows have greater seq, whatever their ids.
    expect((await e.one<{ n: number }>('select count(distinct seq)::int as n from ripresa.audit where seq > $1', [base])).n).toBe(60);
  });
});
