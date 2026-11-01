// Transaction control in a step's statement (E17, review S2). A tx, batch or check step's statement
// commits with its report, in the transaction migrate_begin began, so the statement must not end
// that transaction. Format 1 refuses (22023, at migrate_load) a statement in which a statement
// starts with BEGIN, START TRANSACTION, COMMIT, END, ROLLBACK (not ROLLBACK TO), ABORT or a
// two-phase command, found after removing comments, strings, quoted identifiers and dollar-quoted
// bodies; and migrate_begin arms a deferred constraint trigger that fails a COMMIT or PREPARE
// TRANSACTION while the step's marker is unused, so an early COMMIT the parser missed takes the
// statement's effect with it. The client sends a step in one of two forms: the statement, its
// report and COMMIT in one message (a step whose lock blocks writes), or the statement as a message
// of its own. Format 1 reads the text as the server's lexer does with standard_conforming_strings
// on, which migrate_begin sets for the step's transaction before the client sends the statement's
// message (review 3, N1). Contract: "Upgrades and history (E17)", "The bundle" and "The loop",
// call 5.

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { migrate } from '../../support/migrate.ts';
import type { MigrateOptions } from '../../support/migrate.ts';
import { sqlError } from '../security/helpers.ts';
import { FINISH, bundleWith, steps } from './helpers.ts';
import type { Step } from './helpers.ts';

type Form = 'one message' | 'plain' | 'batch' | 'check';

/** A step the client sends in `form`: a tx step whose lock blocks writes goes in one message. */
function step(form: Form, statement: string): Step {
  const kind = form === 'batch' || form === 'check' ? form : 'tx';
  const lock = form === 'one message' ? { locks: 'AccessExclusiveLock', lock_budget_ms: 300 } : { locks: 'RowExclusiveLock', lock_budget_ms: 0 };
  return { kind, statement, ...lock, timeout_ms: 10_000 };
}

const refusal = (kind: string, command: string): string =>
  `migration 2: step 1: statement: a ${kind} step's statement commits with its report, in the transaction migrate_begin began, ` +
  `so it can't run ${command} (a savepoint and ROLLBACK TO it are fine)`;

const BACKSTOP =
  "migrations: migration 2 step 1: its transaction is ending before migrate_done reported the step, so it fails and its statement's " +
  "effect is rolled back: a tx, batch or check step's statement must not end its transaction (COMMIT, END, PREPARE TRANSACTION, or " +
  'SET CONSTRAINTS ALL IMMEDIATE, which runs this check early), and the client commits only after migrate_done';

/** The tables the cases create, as they stand. */
async function tables(db: TestDb): Promise<string[]> {
  return (await db.query<{ t: string }>("select relname as t from pg_class where relnamespace = 'ripresa'::regnamespace and relname like 'e17\\_%' order by 1")).map((r) => r.t);
}

/** Forgets migration 2 and drops what a case created, so the next case starts from the base. */
async function reset(db: TestDb): Promise<void> {
  await db.query('drop table if exists ripresa.e17_a, ripresa.e17_b, ripresa.e17_x, ripresa.e17_y');
  await db.query('drop function if exists ripresa.e17_f(), ripresa.begin()');
  await db.query('delete from ripresa.migration_steps where version > 1');
  await db.query('delete from ripresa.migrations where version > 1');
}

/** Runs a migration of `first` and the finish step through the client, then resets. */
async function run(
  db: TestDb,
  first: Step,
  hook?: MigrateOptions['hook'],
): Promise<{ code: string | null; message: string | null; tables: string[]; done: boolean[] }> {
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'tx control', steps: [first, FINISH] }]));
  const error = await sqlError(migrate({ url: db.directUrl, bundle, ...(hook === undefined ? {} : { hook }) }));
  const result = { code: error?.code ?? null, message: error?.message ?? null, tables: await tables(db), done: (await steps(db, 2)).map((x) => x.done) };
  await reset(db);
  return result;
}

// The review's table: what each statement did before, in either form.
const TABLE_REFUSED: readonly (readonly [string, string])[] = [
  ['begin; create table ripresa.e17_a (k int)', 'BEGIN'],
  ['create table ripresa.e17_a (k int); commit', 'COMMIT'],
  ['create table ripresa.e17_a (k int); end; create table ripresa.e17_b (k int)', 'END'],
  ['create table ripresa.e17_a (k int); commit and chain; create table ripresa.e17_b (k int)', 'COMMIT'],
  ['create table ripresa.e17_a (k int); rollback; create table ripresa.e17_b (k int)', 'ROLLBACK'],
  ['create table ripresa.e17_a (k int); commit; create table ripresa.e17_b (k int)', 'COMMIT'],
];

const REFUSED: readonly (readonly [string, string])[] = [
  ...TABLE_REFUSED,
  ['start transaction; create table ripresa.e17_a (k int)', 'START TRANSACTION'],
  ['create table ripresa.e17_a (k int); abort', 'ABORT'],
  ["create table ripresa.e17_a (k int); prepare transaction 'e17'", 'PREPARE TRANSACTION'],
  ["commit prepared 'e17'", 'COMMIT PREPARED'],
  ["rollback prepared 'e17'", 'ROLLBACK PREPARED'],
  // Found past everything that can hide a semicolon or a word.
  ["select 'a;' as \"b;\", $q$ ; $q$ /* ; /* nested */ ; */ -- ;\n;\n\tCommit Work", 'COMMIT'],
  ['create function ripresa.e17_f() returns int language sql begin atomic select case when true then 1 end; end; end', 'END'],
  // As the server reads them (review 3, N1): a regular string goes on as one, so its backslash
  // ends nothing; a byte above 0x80 makes an identifier, which a $ goes on, so no dollar quote
  // opens; a parameter named begin, or a schema named begin, opens no body; a body's statements
  // are statements too.
  ["select 'a'\n'\\'; commit", 'COMMIT'],
  ['select €$a$; commit', 'COMMIT'],
  ['create function ripresa.e17_f(begin int) returns int language sql return begin; commit', 'COMMIT'],
  ['create function begin.atomic() returns int language sql return 1; end', 'END'],
  ['create function ripresa.e17_f() returns int language sql begin atomic select 1; end; rollback', 'ROLLBACK'],
  ['create function ripresa.e17_f() returns int language sql begin atomic select 1; rollback; end', 'ROLLBACK'],
];

// Review 3's four texts (N1), which format 1 read otherwise than the server: a line comment the
// server ends at a carriage return, a dollar-quote tag with a byte above 0x80, a function named
// begin, and (in a session whose standard_conforming_strings is off) a backslash before a quote.
// Sent in the plain form, each committed what followed its ROLLBACK without the step's report.
const N1_TEXTS: readonly string[] = [
  'create table ripresa.e17_a (k int); -- c\rrollback; create table ripresa.e17_b (k int)',
  "create table ripresa.e17_a (k int); select $€$ it's $€$; rollback; create table ripresa.e17_b (k int); select 'x'",
  'create table ripresa.e17_a (k int); create function ripresa.begin() returns int language sql return 1; rollback; create table ripresa.e17_b (k int)',
];
const N1_OFF = "create table ripresa.e17_a (k int); select 'a\\', ' ; rollback ; create table ripresa.e17_b (k int) ; select ''";

/** A client whose session has standard_conforming_strings off, as an old application's may. */
const OFF: NonNullable<MigrateOptions['hook']> = async (point, client) => {
  if (point === 'lock') await client.query('set standard_conforming_strings = off');
};

const ACCEPTED: readonly string[] = [
  'savepoint s; create table ripresa.e17_x (k int); rollback to savepoint s; create table ripresa.e17_y (k int)',
  'savepoint s; rollback work to s; rollback transaction to savepoint s',
  "do $$ begin raise notice 'COMMIT; ROLLBACK'; end $$",
  "select 'commit' as \"commit\" -- ; commit",
  'select 1 /* ; commit /* nested */ ; end */',
  "select E'it\\'s; commit'",
  'select $tag$ ; commit $$ ; $tag$',
  'create function ripresa.e17_f() returns int language sql begin atomic select 1; select case when true then 2 end; end',
  'prepare e17_p as select 1',
  // An E'' string goes on across a newline with its escapes; a body's column labelled end, or
  // case, closes nothing.
  "select E'a'\n'\\'; commit'",
  'create function ripresa.e17_f() returns int language sql begin atomic select 1 as end, 2 case; select 3 end; end',
];

test('format 1 refuses a tx, batch or check step whose statement begins or ends a transaction, naming the command it found (review S2)', async ({ db }) => {
  const s = await db.session();
  expect((await s.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
  for (const kind of ['tx', 'batch', 'check'] as const) {
    const form = kind === 'tx' ? 'plain' : kind;
    for (const [statement, command] of REFUSED) {
      const bundle = await bundleWith(db, [{ name: 'tx control', steps: [step(form, statement), FINISH] }]);
      const error = await sqlError(s.query('select * from ripresa.migrate_load($1::jsonb)', [JSON.stringify(bundle)]));
      expect({ kind, statement, code: error?.code, message: error?.message }).toEqual({ kind, statement, code: '22023', message: refusal(kind, command) });
    }
    for (const statement of ACCEPTED) {
      const problem = (await s.query<{ p: string | null }>('select ripresa.migration_step_problem($1::jsonb, false) as p', [JSON.stringify(step(form, statement))])).rows[0]!.p;
      expect({ kind, statement, problem }).toEqual({ kind, statement, problem: null });
    }
  }
  expect(await db.query('select version from ripresa.migrations order by version')).toEqual([{ version: 1 }]);
  await s.query('select ripresa.migrate_unlock()');
});

test("the review's table in both client forms: what format 1 accepts commits with its report or not at all, and what it refuses never runs (review S2)", async ({ db }) => {
  for (const form of ['one message', 'plain'] as const) {
    // Unterminated: the server can't parse the text, so nothing runs and nothing is recorded done.
    for (const tail of ['/* unterminated', 'select $q$unterminated', "select 'unterminated"]) {
      const r = await run(db, step(form, `create table ripresa.e17_a (k int); ${tail}`));
      expect({ form, tail, code: r.code, tables: r.tables, done: r.done }).toEqual({ form, tail, code: '42601', tables: [], done: [false, false] });
    }
    // A trailing line comment: the client's newline ends it, and the step commits with its report.
    expect({ form, ...(await run(db, step(form, 'create table ripresa.e17_a (k int) -- trailing comment'))) }).toEqual({
      form,
      code: null,
      message: null,
      tables: ['e17_a'],
      done: [true, true],
    });
    // Transaction control: refused when the bundle is loaded, so nothing runs or is registered.
    for (const [statement, command] of TABLE_REFUSED) {
      expect({ form, statement, ...(await run(db, step(form, statement))) }).toEqual({
        form,
        statement,
        code: '22023',
        message: `migrate_load failed: 22023: ${refusal('tx', command)}`,
        tables: [],
        done: [],
      });
    }
    // A savepoint rolled back to, and a DO block whose string says COMMIT: done.
    const kept = await run(db, step(form, 'savepoint s; create table ripresa.e17_x (k int); rollback to savepoint s; create table ripresa.e17_y (k int)'));
    expect({ form, ...kept }).toEqual({ form, code: null, message: null, tables: ['e17_y'], done: [true, true] });
    const quoted = await run(db, step(form, "do $$ begin raise notice 'COMMIT'; create table ripresa.e17_a (k int); end $$"));
    expect({ form, ...quoted }).toEqual({ form, code: null, message: null, tables: ['e17_a'], done: [true, true] });
  }
});

test("review 3's four texts in the plain form: format 1 reads each as the server does, so it is refused at migrate_load or commits nothing without its report (review 3, N1)", async ({ db }) => {
  // Every text runs before the comparison, so a failure shows each outcome.
  const outcomes: Record<string, unknown>[] = [];
  // Format 1 finds the ROLLBACK each hid: refused when the bundle is loaded, so nothing runs.
  for (const statement of N1_TEXTS) {
    const r = await run(db, step('plain', statement));
    outcomes.push({ statement, code: r.code, message: r.message, tables: r.tables, done: r.done });
  }
  // The fourth, from a session whose standard_conforming_strings is off: the server lexes the
  // statement's message with the setting on, as format 1 reads it, so 'a\' is a string and the
  // next one is unterminated. Nothing runs, in either client form.
  for (const form of ['plain', 'one message'] as const) {
    const r = await run(db, step(form, N1_OFF), OFF);
    outcomes.push({ form, code: r.code, tables: r.tables, done: r.done });
  }
  expect(outcomes).toEqual([
    ...N1_TEXTS.map((statement) => ({ statement, code: '22023', message: `migrate_load failed: 22023: ${refusal('tx', 'ROLLBACK')}`, tables: [], done: [] })),
    { form: 'plain', code: '42601', tables: [], done: [false, false] },
    { form: 'one message', code: '42601', tables: [], done: [false, false] },
  ]);
});

test("migrate_begin sets standard_conforming_strings on for the step's transaction alone, before the client sends the statement's message, in both client forms (review 3, N1)", async ({ db }) => {
  for (const form of ['one message', 'plain'] as const) {
    // 'a\\b' is a\\b lexed with the setting on and a\b with it off, so the row shows how the server
    // lexed the statement's message. The setting is recorded before each migrate_next and each
    // statement: off in the session, on in the step's transaction.
    const seen: string[] = [];
    const statement = "create table ripresa.e17_a as select 'a\\\\b'::text as v";
    const bundle = JSON.stringify(await bundleWith(db, [{ name: 'tx control', steps: [step(form, statement), FINISH] }]));
    await migrate({
      url: db.directUrl,
      bundle,
      hook: async (point, client) => {
        await OFF(point, client);
        if (point === 'next' || point === 'statement') {
          seen.push(`${point} ${(await client.query<{ s: string }>("select current_setting('standard_conforming_strings') as s")).rows[0]!.s}`);
        }
      },
    });
    expect({ form, rows: await db.query('select v from ripresa.e17_a'), seen }).toEqual({
      form,
      rows: [{ v: 'a\\\\b' }],
      seen: ['next off', 'statement on', 'next off', 'statement on', 'next off'],
    });
    await reset(db);
  }
});

test("migrate_begin's backstop fails an early COMMIT or PREPARE whatever format 1 missed: in both client forms, and for a batch and a check, nothing commits without its report (review S2)", async ({ db }) => {
  const EARLY: readonly string[] = [
    'create table ripresa.e17_a (k int); commit',
    'create table ripresa.e17_a (k int); commit; create table ripresa.e17_b (k int)',
    'create table ripresa.e17_a (k int); end; create table ripresa.e17_b (k int)',
    'create table ripresa.e17_a (k int); commit and chain; create table ripresa.e17_b (k int)',
    "create table ripresa.e17_a (k int); prepare transaction 'e17'",
  ];
  const s = await db.session();
  for (const form of ['one message', 'plain', 'batch', 'check'] as const) {
    for (const statement of EARLY) {
      // Registered with a statement format 1 accepts, then changed as a parser miss would leave it.
      const bundle = JSON.stringify(await bundleWith(db, [{ name: 'tx control', steps: [step(form, 'select 1'), FINISH] }]));
      await s.query('select ripresa.migrate_lock()');
      await s.query('select ripresa.migrate_load($1::jsonb)', [bundle]);
      await s.query('select ripresa.migrate_unlock()');
      await db.query('update ripresa.migration_steps set statement = $1 where version = 2 and step = 1', [statement]);
      const error = await sqlError(migrate({ url: db.directUrl, bundle }));
      const kind = form === 'batch' || form === 'check' ? form : 'tx';
      expect({ form, statement, code: error?.code, message: error?.message, tables: await tables(db), done: (await steps(db, 2)).map((x) => x.done) }).toEqual({
        form,
        statement,
        code: '2D000',
        message: `migration 2 step 1 (${kind}, run) failed: 2D000: ${BACKSTOP}`,
        tables: [],
        done: [false, false],
      });
      await reset(db);
    }
  }
  // A client that commits without reporting fails the same way.
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'tx control', steps: [step('plain', 'create table ripresa.e17_a (k int)'), FINISH] }]));
  await s.query('select ripresa.migrate_lock()');
  await s.query('select ripresa.migrate_load($1::jsonb)', [bundle]);
  await s.query('begin');
  await s.query('select ripresa.migrate_begin(2, 1)');
  await s.query('create table ripresa.e17_a (k int)');
  const unreported = await sqlError(s.query('commit'));
  expect([unreported?.code, unreported?.message, await tables(db)]).toEqual(['2D000', BACKSTOP, []]);
  // Reported, it commits.
  await s.query('begin');
  await s.query('select ripresa.migrate_begin(2, 1)');
  await s.query('create table ripresa.e17_a (k int)');
  expect((await s.query('select ripresa.migrate_done(2, 1) as status')).rows).toEqual([{ status: 'done' }]);
  await s.query('commit');
  expect([await tables(db), (await steps(db, 2)).map((x) => x.done)]).toEqual([['e17_a'], [true, false]]);
  await s.query('select ripresa.migrate_unlock()');
});
