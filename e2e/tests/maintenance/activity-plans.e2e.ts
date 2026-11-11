// The reads of what other sessions run (E11's allocation barrier, ripresa.xact_barrier, which
// drain_status and E17's sealing call, and the metrics fold's seal, ripresa.metric_running_xids,
// which tick's metrics job calls): each statement reads the backends and the prepared transactions
// of this database by its oid (ripresa.database_oid()), never through pg_stat_activity's datname or
// pg_prepared_xacts' database, which join the catalog pg_database. A planner may read that catalog
// whole: on PostgreSQL 18 a full index scan of pg_database showed up in tick's plans (claims/helpers.ts,
// planProblems). Asserted on the actual nested plans (auto_explain), each in a new session so no
// plan cached under other settings is reused, under the settings that would force the bad shapes,
// one at a time and together, and under the ones tick sets itself: no statement scans a relation
// at all, so none scans a catalog sequentially or by a full index scan.

import { expect, test } from '../../fixtures/index.ts';
import { type PlanNode, planProblems, type StatementPlan, statementPlans } from '../claims/helpers.ts';
import { Engine } from '../engine/helpers.ts';

const VARIANTS: string[][] = [
  [],
  ['enable_seqscan = off'],
  ['enable_hashjoin = off'],
  ['enable_mergejoin = off'],
  ['enable_nestloop = off'],
  ['enable_hashjoin = off', 'enable_mergejoin = off'],
  ['enable_seqscan = off', 'enable_hashjoin = off', 'enable_mergejoin = off'],
  ['jit = off', 'enable_seqscan = off', 'enable_bitmapscan = off', 'enable_sort = off'],
];

// xid 3 is the first normal xid: no backend's snapshot or xid is older, so each call goes through
// every step. The first call takes steps 2 to 4 (its horizon a new xid of the rolled-back
// transaction), the second step 4 alone from a given horizon, the third step 2 alone.
const CALLS = [
  "select * from ripresa.xact_barrier('3'::xid8, null, true)",
  "select * from ripresa.xact_barrier('3'::xid8, '3'::xid8, true)",
  "select * from ripresa.xact_barrier('3'::xid8, null, false)",
  'select ripresa.metric_running_xids()',
];

function relations(node: PlanNode, out: string[] = []): string[] {
  if (node['Relation Name'] !== undefined) out.push(`${node['Node Type']} on ${node['Relation Name']}`);
  for (const child of node.Plans ?? []) relations(child, out);
  return out;
}

test('the barrier and the seal read the backends and prepared transactions of this database by its oid, with no scan of pg_database under any join or scan setting', async ({
  db,
}) => {
  for (const settings of VARIANTS) {
    // A session of its own (the fixture closes it), so no plan cached under other settings is reused.
    const e = await Engine.open(db);
    for (const setting of settings) await e.client.query(`set ${setting}`);
    const plans: StatementPlan[] = [];
    for (const sql of CALLS) plans.push(...(await statementPlans(e.client, sql)));
    // The reads ran (so the assertions below aren't vacuous): the backends' and the prepared ones.
    const reads = { backends: plans.some((p) => /pg_stat_(get_)?activity/.test(p.query)), prepared: plans.some((p) => /pg_prepared_xact/.test(p.query)) };
    expect({ settings, reads }).toEqual({ settings, reads: { backends: true, prepared: true } });
    const scanned = plans.flatMap((p) => relations(p.plan).map((r) => `${r} in: ${p.query.replace(/\s+/g, ' ').slice(0, 100)}`));
    expect({ settings, scanned }).toEqual({ settings, scanned: [] });
    expect({ settings, problems: planProblems(plans) }).toEqual({ settings, problems: [] });
  }
});

test("the database oid the reads filter by is this database's, from the caller's own backend entry", async ({ db }) => {
  const e = await Engine.open(db);
  const r = await e.client.query<{ same: boolean }>(
    'select ripresa.database_oid() = (select d.oid from pg_database as d where d.datname = current_database()) as same',
  );
  expect(r.rows[0]?.same).toBe(true);
});
