// scripts/check-sql.sh (E20): passes on the engine, and catches dynamic SQL built from inputs, a
// call of anything off its allow-list (scripts/check-sql.allow), a public function that doesn't
// run as the owner with a fixed search_path, and grants to PUBLIC. It reads bodies with
// PostgreSQL's own parser and fails closed on what it can't read (review finding 5). The bad
// functions are planted in the test's own database, and the bad DO blocks and install statements
// in a temporary directory, never in the repository.

import { execFile } from 'node:child_process';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { promisify } from 'node:util';

import { REPO_ROOT } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';

const run = promisify(execFile);
const SCRIPT = join(REPO_ROOT, 'scripts', 'check-sql.sh');

async function checkSql(args: string[]): Promise<{ code: number; out: string }> {
  try {
    const { stdout, stderr } = await run('bash', [SCRIPT, ...args], { timeout: 120_000 });
    return { code: 0, out: `${stdout}${stderr}` };
  } catch (error) {
    const e = error as { code?: number | string; stdout?: string; stderr?: string };
    return { code: typeof e.code === 'number' ? e.code : -1, out: `${e.stdout ?? ''}${e.stderr ?? ''}` };
  }
}

/** The violations reported, as "<rule> <object>". */
function violations(out: string): string[] {
  return out
    .split('\n')
    .map((line) => /^check-sql: (dynamic-sql|definer|public|uninspected) (.+?): /.exec(line))
    .filter((m): m is RegExpExecArray => m !== null)
    .map((m) => `${m[1]} ${m[2]}`);
}

// No false positives on the engine itself; the tests below plant what it must catch.
test('positive control: check-sql passes on the engine, as installed and from a scratch install', { timeout: 180_000 }, async ({ db }) => {
  const installed = await checkSql(['--url', db.directUrl]);
  expect(installed.out).toMatch(new RegExp(`check-sql: \\d+ functions in ${db.name}: ok`));
  expect(installed.code).toBe(0);
  const scratch = await checkSql([]);
  expect(scratch.out).toMatch(/check-sql: \d+ functions in a scratch install of sql\/ripresa: ok/);
  expect(scratch.code).toBe(0);
  expect(await checkSql(['--bogus'])).toMatchObject({ code: 2 });
});

test('check-sql catches planted functions that build SQL from their inputs, and nothing safe', { timeout: 120_000 }, async ({ db }) => {
  const plant = [
    `create function ripresa_v1.evil_concat(p_table text) returns void language plpgsql security definer
       set search_path = pg_catalog, ripresa, pg_temp as $$ begin execute 'delete from ' || p_table; end $$`,
    `create function ripresa.evil_format(p_name text) returns bigint language plpgsql as $$
       declare v bigint; begin execute format('select count(*) from %s', p_name) into v; return v; end $$`,
    `create function ripresa.evil_quoted(p text) returns void language plpgsql as $$
       begin EXECUTE 'select ' || quote_literal(p); end $$`,
    `create function ripresa.evil_cursor(p text) returns void language plpgsql as $$
       declare c refcursor; begin open c for execute p; close c; end $$`,
    `create function ripresa.evil_return_query(p text) returns setof int language plpgsql as $body$
       begin return query execute $q$select 1 where $q$ || p; end $body$`,
    `create function ripresa.evil_xml(p text) returns xml language sql as $$ select pg_catalog.query_to_xml(p, true, true, '') $$`,
    // What the review found a tokenizer missed: a quoted name, a SQL-standard body, the SQL inside
    // an EXECUTE literal, and the evaluators that read what a value names.
    `create function ripresa.evil_quoted_name(p text) returns xml language sql as $$ select pg_catalog."query_to_xml"(p, true, true, '') $$`,
    `create function ripresa.evil_atomic(p text) returns xml language sql
       begin atomic select pg_catalog.query_to_xml(p, true, true, ''); end`,
    `create function ripresa.evil_literal(p text) returns xml language plpgsql as $$
       declare x xml; begin execute $q$select pg_catalog.query_to_xml($1, true, true, '')$q$ into x using p; return x; end $$`,
    `create function ripresa.evil_table_xml(p text) returns xml language sql as $$ select table_to_xml(p::regclass, true, true, '') $$`,
    `create function ripresa.evil_database_xml() returns xml language sql as $$ select database_to_xml(true, true, '') $$`,
    `create function ripresa.evil_cursor_xml() returns xml language plpgsql as $$
       declare c refcursor := 'c'; begin open c for select 1; return cursor_to_xml(c, 10, true, true, ''); end $$`,
    `create function ripresa.evil_ts_stat(p text) returns bigint language sql as $$ select count(*) from ts_stat(p) $$`,
    `create function ripresa.evil_search_path(p text) returns void language plpgsql as $$
       begin perform set_config('search_path', p, true); end $$`,
    `create function ripresa.evil_elsewhere() returns int language sql as $$ select information_schema._pg_char_max_length(25, 10) $$`,
    `create function ripresa.evil_nested_do() returns void language plpgsql as $body$
       begin execute 'do $d$ begin execute current_setting(''app.sql''); end $d$'; end $body$`,
    // A language the checker can't read fails closed.
    `create function ripresa.evil_internal(text) returns int language internal immutable strict as 'textlen'`,
    `create function ripresa_v1.not_definer() returns int language sql as $$ select 1 $$`,
    `create function ripresa_v1.loose_path() returns int language sql security definer as $$ select 1 $$`,
    `create function ripresa.internal_definer() returns int language sql security definer set search_path = pg_catalog as $$ select 1 $$`,
    // Planted with PostgreSQL's default privileges, which the install leaves alone: closed again
    // here, as an upgrade would, but for one grant to PUBLIC.
    'revoke execute on all functions in schema ripresa, ripresa_v1 from public',
    'grant execute on function ripresa_v1.task(uuid) to public',
    // Safe: static text with USING, EXECUTE in comments and strings, a privilege named execute.
    `create function ripresa.safe_dynamic(p uuid) returns bigint language plpgsql as $body$
       declare v bigint; r record;
       begin
         -- execute 'select ' || p would be dynamic SQL; a comment isn't
         /* execute format('%s', p) /* nested */ still a comment */
         execute 'select count(*) from ripresa.tasks where id = $1' into v using p;
         execute $q$select 1$q$;
         execute E'select \\'it\\'\\'s\\'';
         raise notice 'not executed: execute ''%'' || %', p, p;
         if v < 0 then
           grant execute on function ripresa_v1.hello(int, jsonb) to ripresa;
         end if;
         -- A loop over one literal query, which the old tokenizer rejected.
         for r in execute 'select 1 as n' loop
           v := v + r.n - 1;
         end loop;
         return v;
       end $body$`,
    'revoke execute on function ripresa.safe_dynamic(uuid) from public',
  ];
  for (const [i, sql] of plant.entries()) {
    await db.query(sql).catch((error: Error) => {
      throw new Error(`planting statement ${i}: ${error.message}`);
    });
  }

  // DO blocks in install files, which pg_proc never sees.
  const dir = await mkdtemp(join(tmpdir(), 'ripresa-check-sql-'));
  try {
    await writeFile(
      join(dir, '999_planted.sql'),
      [
        "do $$ begin execute 'select 1'; end $$;",
        '',
        "do $$ declare v text := current_setting('app.queue', true);",
        "begin execute 'update ripresa.queues set paused = true where name = ' || quote_literal(v); end $$;",
        '',
        'do language plperl $$ return 1; $$;',
        '',
      ].join('\n'),
    );
    const result = await checkSql(['--url', db.directUrl, '--sql-dir', dir]);
    expect(violations(result.out).sort()).toEqual(
      [
        'dynamic-sql ripresa_v1.evil_concat(text)',
        'dynamic-sql ripresa.evil_format(text)',
        'dynamic-sql ripresa.evil_quoted(text)',
        'dynamic-sql ripresa.evil_cursor(text)',
        'dynamic-sql ripresa.evil_return_query(text)',
        'dynamic-sql ripresa.evil_xml(text)',
        'dynamic-sql ripresa.evil_quoted_name(text)',
        'dynamic-sql ripresa.evil_atomic(text)',
        'dynamic-sql ripresa.evil_literal(text)',
        'dynamic-sql ripresa.evil_table_xml(text)',
        'dynamic-sql ripresa.evil_database_xml()',
        'dynamic-sql ripresa.evil_cursor_xml()',
        'dynamic-sql ripresa.evil_ts_stat(text)',
        'dynamic-sql ripresa.evil_search_path(text)',
        'dynamic-sql ripresa.evil_elsewhere()',
        'dynamic-sql ripresa.evil_nested_do()',
        'uninspected ripresa.evil_internal(text)',
        'dynamic-sql 999_planted.sql line 3',
        'uninspected 999_planted.sql line 6',
        'definer ripresa_v1.not_definer()',
        'definer ripresa_v1.loose_path()',
        'definer ripresa.internal_definer()',
        'public function ripresa_v1.task(uuid)',
      ].sort(),
    );
    expect(result.out).toMatch(/: 23 violations/);
    expect(result.code).toBe(1);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
  // The planted function did run, so it's real code the check read, not a parse failure.
  expect(await db.one('select ripresa.safe_dynamic(gen_random_uuid()) as n')).toEqual({ n: '0' });
});

// Review R1: a function created inside executable code has a body nobody reads. A DO block that
// created an evaluator, called it with a setting and dropped it passed, and so did the same three
// statements at the top level of an install file, which the checker didn't read at all.
test('check-sql refuses functions created inside executable code, and install statements it can\'t follow', { timeout: 120_000 }, async ({ db }) => {
  const plant = [
    `create function ripresa.evil_creates() returns void language plpgsql as $b$
       begin create function ripresa.ghost(p text) returns xml language sql as $f$ select pg_catalog.query_to_xml(p, true, true, '') $f$; end $b$`,
    `create function ripresa.evil_creates_in_literal() returns void language plpgsql as $b$
       begin execute 'create procedure ripresa.ghost(p text) language plpgsql as $p$ begin execute p; end $p$'; end $b$`,
    `create function ripresa.evil_sql_creates() returns void language sql as $b$
       create function ripresa.ghost(p text) returns xml language sql as 'select pg_catalog.query_to_xml(p, true, true, '''')' $b$`,
    // A parameter default runs in every call that omits the argument.
    `create function ripresa.evil_default(p xml default pg_catalog.query_to_xml(current_setting('app.sql'), true, true, ''))
       returns xml language sql as $b$ select p $b$`,
    'revoke execute on all functions in schema ripresa, ripresa_v1 from public',
  ];
  for (const [i, sql] of plant.entries()) {
    await db.query(sql).catch((error: Error) => {
      throw new Error(`planting statement ${i}: ${error.message}`);
    });
  }

  const dir = await mkdtemp(join(tmpdir(), 'ripresa-check-sql-'));
  try {
    await writeFile(
      join(dir, '999_planted.sql'),
      [
        // Line 1: the review's DO block, which created, called and dropped an evaluator.
        'do $do$ begin',
        " create function ripresa.rv_ghost(p text) returns xml language sql as $fn$ select pg_catalog.query_to_xml(p, true, true, '') $fn$;",
        " insert into ripresa.rv_proof select ripresa.rv_ghost(current_setting('rv.sql'))::text;",
        ' drop function ripresa.rv_ghost(text);',
        'end $do$;',
        // Line 6: a procedure.
        'do $do$ begin create procedure ripresa.rv_run(p text) language plpgsql as $p$ begin execute p; end $p$; end $do$;',
        // Lines 7 to 9: the same at the top level, which pg_proc wouldn't show after the install.
        "create function ripresa.rv_ghost(p text) returns xml language sql as $fn$ select pg_catalog.query_to_xml(p, true, true, '') $fn$;",
        "insert into ripresa.rv_proof select ripresa.rv_ghost(current_setting('rv.sql'))::text;",
        'drop function ripresa.rv_ghost(text);',
        // Lines 10 to 12: called, then replaced by a harmless body, the only one pg_proc keeps.
        "create function ripresa.rv_twice(p text) returns xml language sql as $fn$ select pg_catalog.query_to_xml(p, true, true, '') $fn$;",
        "insert into ripresa.rv_proof select ripresa.rv_twice(current_setting('rv.sql'))::text;",
        'create or replace function ripresa.rv_twice(p text) returns xml language sql as $fn$ select null::xml $fn$;',
        // Line 13: outside Ripresa's schemas; line 14: an operator that runs an evaluator unseen.
        "create function public.rv_elsewhere(p text) returns xml language sql as $$ select pg_catalog.query_to_xml(p, true, true, '') $$;",
        'create operator ripresa.@@ (function = pg_catalog.ts_rewrite, leftarg = tsquery, rightarg = text);',
        // Lines 15 to 17: a view, a default and a trigger that call what they mustn't.
        "create view ripresa.rv_view as select pg_catalog.query_to_xml(current_setting('rv.sql'), true, true, '') as x;",
        "create table ripresa.rv_table (x xml default pg_catalog.query_to_xml(current_setting('rv.sql'), true, true, ''));",
        'create trigger rv_trigger after insert on ripresa.rv_table for each row execute function public.rv_trigger();',
        // Line 18: a PL/pgSQL body, read as written with Ripresa's types.
        "create function ripresa.rv_plpgsql(p ripresa.capability[], q text) returns ripresa.capability[] language plpgsql as $$ begin perform pg_catalog.query_to_xml(q, true, true, ''); return p; end $$;",
        // Safe: what the install itself does.
        'create table ripresa.rv_safe (id uuid primary key default ripresa.uuidv7(), n int check (n > 0));',
        'create index rv_safe_n on ripresa.rv_safe (floor(n));',
        `create function ripresa.rv_safe_table(p ripresa.capability[], q int default 0) returns table (task text, version int)
           language plpgsql as $$ begin return query select c.task, c.version from unnest(p) as c; end $$;`,
        'create function ripresa.rv_safe_trigger() returns trigger language plpgsql as $$ begin return new; end $$;',
        'create trigger rv_safe before insert on ripresa.rv_safe for each row execute function ripresa.rv_safe_trigger();',
        "comment on table ripresa.rv_safe is 'safe';",
        'revoke all on ripresa.rv_safe from public;',
        "insert into ripresa.rv_safe (n) select 1 where pg_catalog.current_setting('server_version_num')::int >= 150000;",
        '',
      ].join('\n'),
    );
    const result = await checkSql(['--url', db.directUrl, '--sql-dir', dir]);
    expect(violations(result.out).sort()).toEqual(
      [
        'uninspected ripresa.evil_creates()',
        'uninspected ripresa.evil_creates_in_literal()',
        'uninspected ripresa.evil_sql_creates()',
        'dynamic-sql ripresa.evil_default(xml)',
        'uninspected 999_planted.sql line 1',
        'uninspected 999_planted.sql line 1',
        'uninspected 999_planted.sql line 6',
        'dynamic-sql 999_planted.sql line 7',
        'uninspected 999_planted.sql line 9',
        'dynamic-sql 999_planted.sql line 10',
        'uninspected 999_planted.sql line 13',
        'dynamic-sql 999_planted.sql line 13',
        'uninspected 999_planted.sql line 14',
        'dynamic-sql 999_planted.sql line 15',
        'dynamic-sql 999_planted.sql line 16',
        'dynamic-sql 999_planted.sql line 17',
        'dynamic-sql 999_planted.sql line 18',
      ].sort(),
    );
    expect(result.out).toMatch(/: 17 violations/);
    expect(result.code).toBe(1);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

// Review R2 and R3: an assignment's target was cut off with a regular expression, so an evaluator in
// an array subscript passed, and a quoted variable was refused. The target is now split off with
// PostgreSQL's lexer and parsed like any other expression.
test('check-sql parses assignment targets: an evaluator in a subscript is caught, and quoted names pass', { timeout: 120_000 }, async ({ db }) => {
  const plant = [
    // The review's function: a definer whose subscript runs the caller's query.
    `create function ripresa_v1.evil_subscript(p text) returns int language plpgsql security definer
       set search_path = pg_catalog, ripresa, pg_temp as $b$
       declare a int[]; begin a[length(pg_catalog.query_to_xml(p, true, true, '')::text)] := 1; return 1; end $b$`,
    `create function ripresa.evil_slice(p text) returns int language plpgsql as $b$
       declare a int[]; begin a[1:length(pg_catalog.query_to_xml(p, true, true, '')::text)] := array[1]; return 1; end $b$`,
    `create function ripresa.evil_equals(p text) returns int language plpgsql as $b$
       declare a int[]; begin a[(select count(*)::int from pg_catalog.ts_stat(p))] = 1; return 1; end $b$`,
    `create function ripresa.evil_quoted_target(p text) returns int language plpgsql as $b$
       declare "a b" int[]; begin "a b"[length(pg_catalog.query_to_xml(p, true, true, '')::text)] := 1; return 1; end $b$`,
    // Positive control (R3): quoted names, names holding := and =, a record field, a slice and
    // nested subscripts, all valid PL/pgSQL.
    `create function ripresa.safe_targets() returns int language plpgsql as $b$
       declare "safe x" int; "a:=b" int; "c = d" int[]; "e""f" int[]; m int[]; r record;
       begin
         "safe x" := 1;
         "a:=b" := "safe x" + 1;
         "c = d"[1] = "a:=b";
         "c = d"[2:3] := array[3, 4];
         "e""f"["c = d"[1]] := 5;
         m := array[[1, 2], [3, 4]];
         m[2][1] := 6;
         select 7 as f into r;
         r.f := r.f + 1;
         return "safe x" + "a:=b" + "c = d"[3] + "e""f"[2] + m[2][1] + r.f;
       end $b$`,
    'revoke execute on all functions in schema ripresa, ripresa_v1 from public',
  ];
  for (const [i, sql] of plant.entries()) {
    await db.query(sql).catch((error: Error) => {
      throw new Error(`planting statement ${i}: ${error.message}`);
    });
  }
  const dir = await mkdtemp(join(tmpdir(), 'ripresa-check-sql-'));
  try {
    const result = await checkSql(['--url', db.directUrl, '--sql-dir', dir]);
    expect(violations(result.out).sort()).toEqual(
      [
        'dynamic-sql ripresa_v1.evil_subscript(text)',
        'dynamic-sql ripresa.evil_slice(text)',
        'dynamic-sql ripresa.evil_equals(text)',
        'dynamic-sql ripresa.evil_quoted_target(text)',
      ].sort(),
    );
    expect(result.out).toMatch(/: 4 violations/);
    expect(result.code).toBe(1);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
  // The positive control is real code the server runs: 1 + 2 + 4 + 5 + 6 + 8.
  expect(await db.one('select ripresa.safe_targets() as n')).toEqual({ n: 26 });
});

// Review R10: PL/pgSQL computes a dynamic command as "SELECT <command>", so a FROM or WHERE after
// the literal runs before the command does, and the checker read only the literal. Each planted
// form runs the caller's SQL; a command must now be one bare literal.
test('check-sql refuses any clause around an EXECUTE command, in all four forms, each of which runs the caller\'s SQL', { timeout: 120_000 }, async ({ db }) => {
  const evil: Record<string, string> = {
    // The review's three: a FROM, a WHERE and a set-returning FROM.
    evil_from: `returns void language plpgsql as $b$
      begin execute 'select 1' from pg_catalog.query_to_xml(p, true, true, ''); end $b$`,
    evil_where: `returns void language plpgsql as $b$
      begin execute 'select 1' where pg_catalog.query_to_xml(p, true, true, '') is not null; end $b$`,
    evil_ts_stat: `returns void language plpgsql as $b$
      begin execute 'select 1' from pg_catalog.ts_stat(p); end $b$`,
    // The other three forms.
    evil_for: `returns int language plpgsql as $b$
      declare r record; n int := 0;
      begin for r in execute 'select 1 as x' from pg_catalog.query_to_xml(p, true, true, '') loop n := n + r.x; end loop; return n; end $b$`,
    evil_return_query: `returns setof int language plpgsql as $b$
      begin return query execute 'select 1' where pg_catalog.query_to_xml(p, true, true, '') is not null; end $b$`,
    evil_open: `returns int language plpgsql as $b$
      declare c refcursor; n int;
      begin open c for execute 'select 1' from pg_catalog.query_to_xml(p, true, true, ''); fetch c into n; close c; return n; end $b$`,
  };
  for (const [name, rest] of Object.entries(evil)) await db.query(`create function ripresa.${name}(p text) ${rest}`);
  // Positive control: each form with one bare literal.
  await db.query(`create function ripresa.safe_forms() returns setof int language plpgsql as $b$
    declare r record; n int; c refcursor;
    begin
      execute 'select 1' into n;
      return next n;
      for r in execute 'select 2 as x' loop return next r.x; end loop;
      open c for execute 'select 3';
      fetch c into n;
      close c;
      return next n;
      return query execute 'select 4';
    end $b$`);
  await db.query('revoke execute on all functions in schema ripresa, ripresa_v1 from public');

  // Each runs the SQL it's given, as the review showed: the caller's query sets a session setting.
  const s = await db.session();
  for (const name of Object.keys(evil)) {
    const set = `pg_catalog.set_config('rv.${name}', 'ran', false)`;
    // ts_stat runs a query returning one tsvector column.
    const sql = name === 'evil_ts_stat' ? `select pg_catalog.to_tsvector('simple', ${set})` : `select ${set}`;
    await s.query(`select * from ripresa.${name}($1)`, [sql]);
    expect((await s.query(`select current_setting('rv.${name}', true) as proof`)).rows[0]).toEqual({ proof: 'ran' });
  }
  expect((await s.query('select array_agg(n) as n from ripresa.safe_forms() as n')).rows[0]).toEqual({ n: [1, 2, 3, 4] });

  const dir = await mkdtemp(join(tmpdir(), 'ripresa-check-sql-'));
  try {
    const result = await checkSql(['--url', db.directUrl, '--sql-dir', dir]);
    expect(violations(result.out).sort()).toEqual(Object.keys(evil).map((name) => `dynamic-sql ripresa.${name}(text)`).sort());
    expect(result.out).toMatch(/: 6 violations/);
    expect(result.code).toBe(1);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

// The coordinator's decision after R10: an allow-list instead of a deny-list. Every function,
// procedure and operator in any clause, default, check, view, index or trigger, at any depth, is
// Ripresa's own or on scripts/check-sql.allow; anything the checker doesn't know fails closed; and
// set_privilege runs only its templates, bare, filled with its own variables of their types. The
// evaluators here are ones the deny-list missed. Each statement is one line of an install file,
// read as written and never run.
test('check-sql allows only listed functions and operators, in every clause, and fails closed on what it doesn\'t know', { timeout: 120_000 }, async ({ db }) => {
  const fn = (name: string, params: string, returns: string, body: string) =>
    `create function ripresa.${name}(${params}) returns ${returns} language sql as $$ ${body} $$;`;
  const privilege = (declare: string, command: string) =>
    'create or replace function ripresa.set_privilege(p_action text, p_kind text, p_object oid, p_privilege text, p_grantee oid) ' +
    `returns void language plpgsql as $$ declare ${declare} begin ${command}; end $$;`;
  const D = 'dynamic-sql';
  const U = 'uninspected';
  const cases: [string, string[]][] = [
    // An evaluator in each clause of a query ...
    [fn('rv_target', 'p text', 'text', 'select pg_catalog.pg_read_file(p)'), [D]],
    [fn('rv_from', 'p text', 'setof text', 'select * from pg_catalog.pg_ls_dir(p)'), [D]],
    [fn('rv_join', 'p text', 'bigint', 'select count(*) from ripresa.tasks as t join ripresa.tasks as u on pg_catalog.xpath(p, t.id::text::xml) is not null'), [D]],
    [fn('rv_where', 'p text', 'bigint', 'select count(*) from ripresa.tasks where pg_catalog.lo_import(p) > 0'), [D]],
    [fn('rv_group', 'p text', 'bigint', 'select count(*) from ripresa.tasks group by pg_catalog.pg_stat_file(p)'), [D]],
    [fn('rv_having', 'p text', 'bigint', "select count(*) from ripresa.tasks having pg_catalog.xpath_exists(p, '<a/>')"), [D]],
    [fn('rv_order', 'p text', 'setof uuid', 'select id from ripresa.tasks order by pg_catalog.pg_read_binary_file(p)'), [D]],
    [fn('rv_limit', 'p text', 'setof uuid', 'select id from ripresa.tasks limit pg_catalog.length(pg_catalog.pg_read_file(p))'), [D]],
    [fn('rv_window', 'p text', 'setof bigint', 'select count(*) over (partition by pg_catalog.pg_read_file(p)) from ripresa.tasks'), [D]],
    [fn('rv_cte', 'p text', 'setof text', 'with x as (select pg_catalog.pg_read_file(p) as f) select f from x'), [D]],
    [fn('rv_exists', 'p text', 'boolean', 'select exists (select 1 where pg_catalog.lo_export(1, p) = 1)'), [D]],
    [fn('rv_filter', 'p text', 'bigint', "select count(*) filter (where pg_catalog.pg_read_file(p) <> '') from ripresa.tasks"), [D]],
    [fn('rv_case', 'p text', 'text', "select case when p = '' then pg_catalog.pg_read_file(p) end"), [D]],
    // ... and of each write ...
    [fn('rv_values', 'p text', 'void', 'insert into ripresa.notify_settings values (pg_catalog.pg_read_file(p), true, true, pg_catalog.statement_timestamp())'), [D]],
    [fn('rv_set', 'p text', 'void', 'update ripresa.notify_settings set scope = pg_catalog.pg_read_file(p)'), [D]],
    [fn('rv_returning', 'p text', 'setof text', 'delete from ripresa.notify_settings where scope = p returning pg_catalog.pg_read_file(scope)'), [D]],
    [fn('rv_conflict', 'p text', 'void', "insert into ripresa.notify_settings (scope, updated_at) values (p, pg_catalog.statement_timestamp()) on conflict (scope) do update set wake = pg_catalog.pg_read_file(p) <> ''"), [D]],
    // ... in each place of PL/pgSQL an expression stands (a default, a cursor, IF, RAISE, ASSERT,
    // PERFORM, an EXECUTE literal, RETURN), and a procedure outside Ripresa's schemas ...
    [
      'create function ripresa.rv_plpgsql(p text) returns text language plpgsql as $$ declare v text := pg_catalog.pg_read_file(p); ' +
        'c cursor for select pg_catalog.pg_ls_dir(p); begin if pg_catalog.pg_stat_file(p) is null then raise notice \'%\', pg_catalog.lo_import(p); end if; ' +
        "assert pg_catalog.xpath_exists(p, '<a/>'); perform pg_catalog.lo_export(1, p); execute 'select pg_catalog.pg_read_binary_file($1)' using p; " +
        'return pg_catalog.pg_read_file(p); end $$;',
      [D, D, D, D, D, D, D, D],
    ],
    ['create function ripresa.rv_call(p text) returns void language plpgsql as $$ begin call public.rv_proc(p); end $$;', [D]],
    // ... in every expression of DDL ...
    [
      "create table ripresa.rv_table (a text default pg_catalog.pg_read_file('x'), b text check (pg_catalog.pg_stat_file(b) is not null), " +
        'c text generated always as (pg_catalog.pg_read_file(a)) stored);',
      [D, D, D],
    ],
    ['create index rv_index on ripresa.rv_table (pg_catalog.pg_read_file(a)) where pg_catalog.pg_stat_file(b) is not null;', [D, D]],
    ["create view ripresa.rv_view as select pg_catalog.pg_ls_dir('.') as f;", [D]],
    ['create domain ripresa.rv_domain as text check (pg_catalog.pg_stat_file(value) is not null);', [D]],
    ["create trigger rv_trigger after insert on ripresa.rv_table for each row when (pg_catalog.pg_read_file(new.a) <> '') execute function ripresa.rv_trigger();", [D]],
    ["create function ripresa.rv_default(p text default pg_catalog.pg_read_file('x')) returns text language sql as $$ select p $$;", [D]],
    // ... settings named at run time, a harmless function the engine doesn't call, operators off the
    // list or outside pg_catalog (in an expression, a subquery comparison and ORDER BY ... USING),
    // and a type and a relation outside Ripresa's schemas and pg_catalog ...
    [fn('rv_set_config', 'p text', 'text', "select pg_catalog.set_config(p, 'x', true)"), [D]],
    [fn('rv_current_setting', 'p text', 'text', 'select pg_catalog.current_setting(p)'), [D]],
    [fn('rv_unlisted', 'p int', 'int', 'select abs(p)'), [D]],
    [fn('rv_operator', 'p text', 'boolean', 'select p::tsvector @@ p::tsquery'), [D]],
    [fn('rv_qualified_operator', 'p int', 'boolean', 'select p operator(public.=) 1'), [D]],
    [fn('rv_sublink_operator', 'p text', 'boolean', 'select p::tsvector @@ any (select p::tsquery)'), [D]],
    [fn('rv_sort_operator', '', 'setof text', 'select scope from ripresa.notify_settings order by scope using operator(public.<)'), [D]],
    [fn('rv_type', 'p text', 'text', 'select p::public.rv_type::text'), [D]],
    [fn('rv_relation', '', 'bigint', 'select count(*) from information_schema.tables'), [D]],
    // ... syntax the checker doesn't know: XMLTABLE, XMLPARSE, a JSON constructor, SELECT INTO,
    // and LIKE another table ...
    [fn('rv_xmltable', 'p xml', 'setof text', "select x.a from xmltable('/a' passing p columns a text) as x"), [U]],
    [fn('rv_xmlparse', 'p text', 'xml', 'select xmlparse(document p)'), [U]],
    [fn('rv_json', 'p text', 'json', "select json_object('a' value p)"), [U]],
    [fn('rv_into', '', 'void', 'select 1 as a into ripresa.rv_copy'), [U]],
    ['create table ripresa.rv_like (like ripresa.tasks including defaults);', [U]],
    // ... set_privilege's command with a FROM, a variable or a template it doesn't list, or a
    // variable of another type ...
    [privilege('v_role text; v_target text;', "execute format('grant %s on %s to %s', p_privilege, v_target, v_role) from pg_catalog.query_to_xml(p_action, true, true, '')"), [D]],
    [privilege('v_role text; v_target text;', "execute format('grant %s on %s to %s', p_action, v_target, v_role)"), [D]],
    [privilege('v_role text; v_target text;', "execute format('grant %s on %s to %s cascade', p_privilege, v_target, v_role)"), [D]],
    [privilege('v_role int; v_target text;', "execute format('grant %s on %s to %s', p_privilege, v_target, v_role)"), [D]],
    // ... and, as positive controls, the same clauses with what the list allows, and set_privilege
    // as the install writes it.
    [fn('rv_safe', 'p text', 'text', "select pg_catalog.lower(p) where pg_catalog.length(p) > 0 and p ~ '^[a-z]' order by 1 limit 1"), []],
    // array_fill, as waits' cascade calls it (530_wait_jobs.sql): one value repeated.
    [fn('rv_safe_fill', 'p text[]', 'text[]', "select array_fill('abandoned'::text, array[cardinality(p)]) || p"), []],
    ["create index rv_safe_index on ripresa.rv_table (pg_catalog.lower(a)) where b <> '';", []],
    [privilege('v_role text; v_target text;', "execute format('revoke %s on %s from %s cascade', p_privilege, v_target, v_role)"), []],
  ];
  const dir = await mkdtemp(join(tmpdir(), 'ripresa-check-sql-'));
  try {
    await writeFile(join(dir, '999_planted.sql'), `${cases.map(([sql]) => sql).join('\n')}\n`);
    const expected = cases.flatMap(([, rules], i) => rules.map((rule) => `${rule} 999_planted.sql line ${i + 1}`));
    const result = await checkSql(['--url', db.directUrl, '--sql-dir', dir]);
    expect(violations(result.out).sort()).toEqual(expected.sort());
    expect(result.out).toMatch(new RegExp(`: ${expected.length} violations`));
    expect(result.code).toBe(1);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

// E18's provenance rule: an UPDATE of ripresa.tasks that sets state also sets entered_by and
// entered_at, a CTE's included; only end_running (and tick's running job) ends an attempt. The
// negative control reverts one writer, promote, to its body before E18 in the test's install.
test('check-sql catches a writer of a task state without its provenance, and an attempt ended outside end_running', { timeout: 120_000 }, async ({ db }) => {
  const plant = [
    `create or replace function ripresa.promote_rows(p_ids uuid[], p_now timestamptz) returns int language plpgsql as $$
     declare v_n int;
     begin
       update ripresa.tasks as t set state = 'ready'
       where t.id = any (p_ids) and (select t.state = 'scheduled' and t.run_at <= p_now);
       get diagnostics v_n = row_count;
       return v_n;
     end $$`,
    `create function ripresa.rv_cte_writer(p uuid) returns void language sql as $$
       with x as (update ripresa.tasks set state = 'ready', entered_by = 'k' where id = p returning 1) select from x $$`,
    `create function ripresa.rv_ender(p uuid) returns void language sql as $$
       update ripresa.attempts set outcome = 'failed', ended_at = now() where task_id = p $$`,
    // The update arms of a MERGE and of an upsert (GPT-6 Astra's S1 on 1a, her two planted
    // functions), and an attempt ended by a MERGE.
    `create function ripresa.rv_merge(p uuid) returns void language sql as $$
       merge into ripresa.tasks t using (select p as id) s on t.id = s.id
       when matched then update set state = 'quarantined' $$`,
    `create function ripresa.rv_upsert(p uuid) returns void language sql as $$
       insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, enqueued_at)
       select id, queue, task, state, run_at, payload, max_attempts, retry, enqueued_at from ripresa.tasks where id = p
       on conflict (id) do update set state = 'quarantined' $$`,
    `create function ripresa.rv_merge_ender(p uuid) returns void language sql as $$
       merge into ripresa.attempts a using (select p as id) s on a.task_id = s.id
       when matched then update set outcome = 'failed' $$`,
    // A TRUNCATE outside the reset of the counts (the truncate rule).
    `create function ripresa.rv_truncate() returns void language plpgsql as $$
       begin truncate ripresa.metric_deltas; end $$`,
    // Safe: no state, no outcome; an upsert and a MERGE whose update arms write provenance too.
    `create function ripresa.rv_safe(p uuid) returns void language sql as $$
       update ripresa.tasks set progress_at = now() where id = p;
       update ripresa.attempts set error = null where task_id = p;
       merge into ripresa.tasks t using (select p as id) s on t.id = s.id
       when matched then update set state = 'quarantined', entered_by = 'q', entered_at = now();
       insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, enqueued_at)
       select id, queue, task, state, run_at, payload, max_attempts, retry, enqueued_at from ripresa.tasks where id = p
       on conflict (id) do update set progress_at = now() $$`,
  ];
  for (const sql of plant) await db.query(sql);
  const result = await checkSql(['--url', db.directUrl]);
  const found = result.out
    .split('\n')
    .map((line) => /^check-sql: provenance (\S+?)\(/.exec(line)?.[1])
    .filter((m): m is string => m !== undefined)
    .sort();
  expect(found).toEqual(['ripresa.promote_rows', 'ripresa.rv_cte_writer', 'ripresa.rv_ender', 'ripresa.rv_merge', 'ripresa.rv_merge_ender', 'ripresa.rv_upsert']);
  expect(result.out).toMatch(/^check-sql: truncate ripresa\.rv_truncate\(/m);
  expect(result.out).not.toMatch(/^check-sql: (provenance|truncate) ripresa\.(rv_safe|metric_truncated)\(/m);
  expect(result.out).toContain('sets state without entered_by and entered_at');
  expect(result.out).toContain('sets state without entered_at:');
  expect(result.code).toBe(1);
});
