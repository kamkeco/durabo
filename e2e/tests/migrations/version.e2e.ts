// schema_version() reads one record however many migrations are registered (E17 round 7, Astra's
// CLI review S12). It took the highest applied migration by a backward scan of migrations_pkey that
// passed every newer migration registered but not applied: 13,002 index entries for 12,000 of them.
// The highest applied migration is now kept exact in one row, ripresa.migration_applied, by a
// trigger on ripresa.migrations, so no plan and no statistics decide what a call reads. Contract:
// "Upgrades and history (E17)", "The loop", call 7.

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';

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
