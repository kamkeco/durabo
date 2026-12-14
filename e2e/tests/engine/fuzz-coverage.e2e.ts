// E03 Done-when 3. Every installed signature is drawn by a seeded generator or
// excluded below. The value-profile cases are also covered by the generators.
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import ts from 'typescript';

import { expect, test } from '../../fixtures/index.ts';
import { E2E_DIR } from '../../support/paths.ts';

const PURE = 'a pure read: it writes nothing a claim, a transition or tick reads';
const OPERATOR = "an operator's read (E19): it writes nothing a claim, a transition or tick reads";
/** Every function no generator draws, with why it needn't be. */
const EXCLUDED: Record<string, string> = {
  'hello(integer,jsonb)': "a stateless handshake: it validates the client's description and keeps nothing (contract section 5)",
  'protocol_range()': PURE,
  'engine_database()': PURE,
  'result_channel(uuid)': `${PURE} (a channel's name and a switch)`,
  'stream_channel(uuid)': `${PURE} (a channel's name and a switch)`,
  'task_detail(uuid)': OPERATOR,
  'find_tasks_by_key(text,text,text)': OPERATOR,
  'list_tasks(text,text,text,jsonb,integer,jsonb)': OPERATOR,
  'task_counts(text,integer)': OPERATOR,
  'list_queues(text,integer,integer)': OPERATOR,
  'queue(text)': OPERATOR,
  'list_workers(boolean,integer,jsonb,integer)': OPERATOR,
  'list_schedules(text,integer)': OPERATOR,
  'ready_versions(integer,integer,jsonb)': OPERATOR,
  'worker_health(integer,integer,integer)': OPERATOR,
  'maintenance_lag(integer)': OPERATOR,
  'role_map()': OPERATOR,
  'schema_migrations(integer,integer)': OPERATOR,
  'history_status()': OPERATOR,
  'metrics(text,boolean,boolean)': `${OPERATOR}; p_fresh refreshes the metrics' own cut, which no claim, transition or tick reads`,
  'demand(text,integer)': OPERATOR,
  'explain(uuid)': OPERATOR,
  'flow_status(text,text)': OPERATOR,
  'version_inventory(text,integer,jsonb,integer)': OPERATOR,
  'drain_status(text,text,integer)': `${OPERATOR}; it records the barrier's horizon on the drain's own row, read only by drain_status, and refuses REPEATABLE READ, SERIALIZABLE and a transaction holding an xid (25000)`,
  'schedule(text)': `${PURE} (a schedule's row)`,
  'next_fire_times(text,integer)': `${PURE} (fire times computed as put_schedule's, which the generator draws)`,
  'configure_grants(jsonb,jsonb)': "the owner's call: role grants (E20), read by no claim, transition or tick",
};

/** Only SQL passed to Engine.query/one, including in Engine methods a generator calls.
 * A comment or an unused string literal cannot cover a function. */
function statements(): string[] {
  const queries = new Set<string>();
  const helpers = new Set<string>();
  const source = (file: string) => ts.createSourceFile(file, readFileSync(join(E2E_DIR, 'tests/engine', file), 'utf8'), ts.ScriptTarget.Latest);
  function visit(node: ts.Node): void {
    if (ts.isCallExpression(node) && ts.isPropertyAccessExpression(node.expression)) {
      const { expression, name } = node.expression;
      if (expression.kind === ts.SyntaxKind.ThisKeyword || (ts.isIdentifier(expression) && expression.text === 'e')) {
        const sql = node.arguments[0];
        if (name.text === 'query' || name.text === 'one') {
          if (sql && ts.isStringLiteralLike(sql) && sql.text.includes('ripresa_v1.')) queries.add(sql.text);
        } else helpers.add(name.text);
      }
    }
    ts.forEachChild(node, visit);
  }
  for (const file of ['generative.e2e.ts', 'generative-families.e2e.ts']) visit(source(file));
  const engine = source('helpers.ts').statements.find((n) => ts.isClassDeclaration(n) && n.name?.text === 'Engine');
  if (!engine || !ts.isClassDeclaration(engine)) throw new Error('missing Engine helpers');
  for (const method of engine.members) {
    if (ts.isMethodDeclaration(method) && ts.isIdentifier(method.name) && helpers.has(method.name.text)) visit(method);
  }
  return [...queries];
}

test('every ripresa_v1 signature is drawn by a generator or excluded with a reason', async ({ db }) => {
  const session = await db.session();
  // Let PostgreSQL resolve defaults, casts and overloads. A view records the exact
  // function OIDs without running the calls. NULL has the type of an untyped bind.
  const columns = statements().map((sql, i) => `exists (${sql.replace(/\$\d+/g, 'null')}) as draw_${i}`);
  await session.query(`create temp view draws as select ${columns.join(', ')}`);
  const inventory = async () => (await session.query<{ signature: string; drawn: boolean }>(`
    select replace(p.oid::regprocedure::text, 'ripresa_v1.', '') as signature,
           exists (select 1 from pg_depend d join pg_rewrite r on r.oid = d.objid
                    where d.classid = 'pg_rewrite'::regclass and r.ev_class = 'pg_temp.draws'::regclass
                      and d.refclassid = 'pg_proc'::regclass and d.refobjid = p.oid) as drawn
      from pg_proc p where p.pronamespace = 'ripresa_v1'::regnamespace order by 1`)).rows;
  const rows = await inventory();
  const undrawn = rows.filter((r) => !r.drawn).map((r) => r.signature);
  expect(undrawn.sort()).toEqual(Object.keys(EXCLUDED).sort());
  expect(rows.length - undrawn.length).toBeGreaterThan(50);

  // Neither of the two tested sends covers an added overload.
  await session.query('create function ripresa_v1.send(integer) returns integer language sql as $$ select $1 $$');
  expect((await inventory()).filter((r) => r.signature.startsWith('send('))).toEqual([
    { signature: 'send(integer)', drawn: false },
    { signature: 'send(jsonb,text,jsonb)', drawn: true },
    { signature: 'send(uuid,bigint,uuid,integer,text,jsonb,text,jsonb)', drawn: true },
  ]);
});
