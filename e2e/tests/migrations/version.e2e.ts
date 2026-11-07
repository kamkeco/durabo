// schema_version() reads one record however many migrations are registered (E17 round 7, Astra's
// CLI review S12). It took the highest applied migration by a backward scan of migrations_pkey that
// passed every newer migration registered but not applied: 13,002 index entries for 12,000 of them.
// The highest applied migration is now kept exact in one row, ripresa.migration_applied, by a
// trigger on ripresa.migrations, so no plan and no statistics decide what a call reads, and the row
// stays exact under concurrent writes by the owner (round 8, Astra's S3-R7). Contract: "Upgrades
// and history (E17)", "The loop", call 7.

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { expectBlocked } from '../../support/sessions.ts';
import { sqlError } from '../security/helpers.ts';

/** What one call of schema_version() read, by its transaction's own counts of Ripresa's tables and indexes. */
async function measured(s: pg.Client): Promise<{ version: number; indexEntries: number; rowsScanned: number }> {
  const counts = `select coalesce(sum(pg_stat_get_xact_tuples_returned(c.oid)) filter (where c.relkind = 'i'), 0)::int as entries,
                         coalesce(sum(pg_stat_get_xact_tuples_returned(c.oid)) filter (where c.relkind = 'r'), 0)::int as scanned
                    from pg_class as c where c.relnamespace = 'ripresa'::regnamespace and c.relkind in ('i', 'r')`;
  await s.query('begin');
  try {
    const before = (await s.query<{ entries: number; scanned: number }>(counts)).rows[0]!;
    const version = (await s.query<{ v: number }>('select ripresa.schema_version() as v')).rows[0]!.v;
    const after = (await s.query<{ entries: number; scanned: number }>(counts)).rows[0]!;
    return { version, indexEntries: after.entries - before.entries, rowsScanned: after.scanned - before.scanned };
  } finally {
    await s.query('commit');
  }
}

const reads = (m: { version: number; indexEntries: number; rowsScanned: number }): { version: number; reads: string } => ({
  version: m.version,
  reads: m.indexEntries <= 3 && m.rowsScanned <= 3 ? 'a few' : `${m.indexEntries} index entries and ${m.rowsScanned} rows scanned`,
});

test('schema_version() reads one record however many migrations are registered: 12,000 registrations above applied version 1 cost it at most a few index entries, with stale statistics and with fresh ones (round 7, Astra\'s CLI review S12)', async ({ db }) => {
  // Statistics from when version 1 alone was there, kept stale: autovacuum off for the table.
  await db.query('alter table ripresa.migrations set (autovacuum_enabled = false)');
  await db.query('analyze ripresa.migrations');
  await db.query(
    `insert into ripresa.migrations (version, name, checksum, steps, recorded_by, registered_at)
     select v, 'registered ' || v, encode(sha256(v::text::bytea), 'hex'), 1, 'load', clock_timestamp() from generate_series(2, 12001) as v`,
  );
  const s = await db.session();
  const stale = reads(await measured(s));
  await db.query('analyze ripresa.migrations');
  const fresh = reads(await measured(s));
  expect({ stale, fresh }).toEqual({ stale: { version: 1, reads: 'a few' }, fresh: { version: 1, reads: 'a few' } });
  // The record follows every write: a migration applied raises it; one taken away, which no engine
  // call does, and a delete are counted again.
  await db.query('update ripresa.migrations set applied_at = clock_timestamp() where version in (2, 3)');
  expect((await measured(s)).version).toBe(3);
  await db.query('update ripresa.migrations set applied_at = null where version = 3');
  expect((await measured(s)).version).toBe(2);
  await db.query('delete from ripresa.migrations where version > 1');
  expect(reads(await measured(s))).toEqual({ version: 1, reads: 'a few' });
});

// The record stays exact under concurrent writes by the owner (round 8, Astra's S3-R7). A take-away
// counted the applied migrations through the snapshot its statement took before it waited for the
// counter row, so it missed what the session it waited for committed: in Astra's trace the record
// ended at 1 while 3 was applied. And a raise below the record didn't write the row, so it never
// waited for a take-away that had counted before it. Each race: A writes in an open transaction,
// B's write waits for A (seen in pg_stat_activity, wait_event_type = 'Lock'), A commits, then B.
const RACES: readonly { title: string; applied: readonly number[]; a: string; b: string; level?: string; want: Record<string, unknown> }[] = [
  {
    title: "Astra's trace: A applies 3 while B takes 2 away, and the record ends at 3, not 1",
    applied: [2],
    a: 'update ripresa.migrations set applied_at = now() where version = 3',
    b: 'update ripresa.migrations set applied_at = null where version = 2',
    want: { b: 'ok', recorded: 3, applied: 3 },
  },
  {
    title: 'two take-aways: A deletes 3 while B takes 2 away, and the record ends at 1, not 3',
    applied: [2, 3],
    a: 'delete from ripresa.migrations where version = 3',
    b: 'update ripresa.migrations set applied_at = null where version = 2',
    want: { b: 'ok', recorded: 1, applied: 1 },
  },
  {
    title: 'two take-aways at REPEATABLE READ: the waiting take-away gets 40001, and the record stays exact (2, then 1 when B runs again at READ COMMITTED)',
    applied: [2, 3],
    a: 'delete from ripresa.migrations where version = 3',
    b: 'update ripresa.migrations set applied_at = null where version = 2',
    level: 'repeatable read',
    want: { b: '40001', recorded: 2, applied: 2, again: { recorded: 1, applied: 1 } },
  },
  {
    title: 'a raise below the record: A deletes 3 while B applies 2, and the record ends at 2, not 1',
    applied: [3],
    a: 'delete from ripresa.migrations where version = 3',
    b: 'update ripresa.migrations set applied_at = now() where version = 2',
    want: { b: 'ok', recorded: 2, applied: 2 },
  },
];

for (const race of RACES) {
  test(`the applied-migration record stays exact under concurrent owner DML, ${race.title} (round 8, Astra's S3-R7)`, async ({ db }) => {
    // Version 1 is the install's; 2 and 3 registered, applied as the race needs.
    await db.query(
      `insert into ripresa.migrations (version, name, checksum, steps, recorded_by, registered_at, applied_at)
       select v, 'registered ' || v, encode(sha256(v::text::bytea), 'hex'), 1, 'load', clock_timestamp(),
              case when v = any ($1::int[]) then clock_timestamp() end
       from generate_series(2, 3) as v`,
      [race.applied],
    );
    const record = async (): Promise<{ recorded: number; applied: number }> =>
      (
        await db.query<{ recorded: number; applied: number }>(
          'select ripresa.schema_version() as recorded, (select coalesce(max(version), 0) from ripresa.migrations where applied_at is not null) as applied',
        )
      )[0]!;
    const a = await db.session();
    const b = await db.session();
    const pid = async (s: pg.Client): Promise<number> => (await s.query<{ p: number }>('select pg_backend_pid() as p')).rows[0]!.p;
    const [aPid, bPid] = [await pid(a), await pid(b)];
    await a.query('begin');
    await a.query(race.a);
    await b.query(`begin isolation level ${race.level ?? 'read committed'}`);
    const waiting = sqlError(b.query(race.b));
    await expectBlocked(db, bPid, { by: aPid, timeoutMs: 10_000 }, 'B');
    await a.query('commit');
    const error = await waiting;
    await b.query(error === null ? 'commit' : 'rollback');
    const seen: Record<string, unknown> = { b: error?.code ?? 'ok', ...(await record()) };
    if (error !== null) {
      await b.query(race.b);
      seen.again = await record();
    }
    expect(seen).toEqual(race.want);
  });
}
