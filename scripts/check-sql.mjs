// Static checks on the engine's SQL (E20), run by scripts/check-sql.sh; docs/security/threat-model.md
// explains why each rule exists.
//
// Every function in ripresa and ripresa_v1, and every statement of the install files, is read with
// PostgreSQL's own parser: libpg-query, the server's grammar, lexer and PL/pgSQL compiler built to
// WASM (a dev dependency of e2e/). Nothing is tokenized by hand, so quoting, comments, dollar quotes
// and SQL-standard bodies read exactly as the server reads them. A body or statement the checker
// can't read completely is a violation, never a pass.
//
//   dynamic-sql  Nothing runs SQL text built at run time. Every dynamic command (EXECUTE,
//                FOR ... IN EXECUTE, RETURN QUERY EXECUTE, OPEN ... FOR EXECUTE) is one string
//                literal, values passed with USING, and the SQL inside the literal is checked
//                like any other. Nothing calls a function that runs SQL given to it, or reads a
//                relation, cursor, schema or database named by a value (EVALUATORS), or any
//                function outside pg_catalog and Ripresa's schemas; nothing prepares or executes
//                a prepared statement, or changes the search_path at run time. The functions in
//                ALLOW are the exceptions: each with its reason, and only for the exact command
//                templates listed, filled with variables.
//   uninspected  A function in another language than SQL and PL/pgSQL, a body or expression the
//                parser rejects, a PL/pgSQL statement kind this checker doesn't know, or a SQL
//                statement of a kind it doesn't read where it stands (EXECUTABLE, TOP_LEVEL):
//                above all a function or procedure created inside executable code, whose body
//                nothing would read. Functions are created only at the top level of an install
//                file, in ripresa or ripresa_v1, where the checker reads each body as written (so
//                one a later file replaces is read too) and again as installed; nothing drops,
//                renames or moves one.
//   definer      Every ripresa_v1 function is SECURITY DEFINER with
//                search_path = pg_catalog, ripresa, pg_temp; no ripresa function is.
//   public       PUBLIC holds no privilege on the schemas or anything in them, types included.
//                (The owner's default privileges are the deployment's: the install doesn't
//                change them unless asked to, so they aren't checked.)
//
// Usage: node scripts/check-sql.mjs [--url <database url>] [--sql-dir <dir>]
//   --url      check that database's engine; without it, install sql/ripresa into a scratch
//              database, check it and drop it
//   --sql-dir  the install files whose statements are checked (default sql/ripresa)
// Exit status: 0 clean, 1 violations (one line each), 2 the check couldn't run.

import { randomBytes } from 'node:crypto';
import { readdirSync, readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
// The e2e package has the PostgreSQL driver and the parser.
const requireE2e = createRequire(join(root, 'e2e', 'package.json'));
const pg = requireE2e('pg');
const parser = requireE2e('libpg-query');

const SCHEMAS = ['ripresa', 'ripresa_v1'];
const SEARCH_PATH = 'search_path=pg_catalog, ripresa, pg_temp';
/** Schemas whose functions engine code may call. */
const TRUSTED = new Set(['pg_catalog', 'ripresa', 'ripresa_v1']);

/**
 * Functions allowed to run dynamic SQL, by signature: why it's safe, and the only commands they
 * may run, as format() templates whose arguments must all be variables.
 */
const ALLOW = {
  'ripresa.set_privilege(text,text,oid,text,oid)': {
    why:
      'GRANT and REVOKE take no parameters, and nothing in the command comes from a client: the object ' +
      'is written by PostgreSQL from an OID (regnamespace, regprocedure, regclass, regtype), the privilege ' +
      'is checked against the fixed list of its object kind, the role is an existing role name quoted ' +
      "with %I or PUBLIC, and its one caller, apply_grants, passes what it read from the catalogs " +
      '(sql/ripresa/960_roles.sql). Only these templates pass: grant, revoke and revoke grant option.',
    templates: [/^grant %s on %s to %s$/, /^revoke %s on %s from %s cascade$/, /^revoke grant option for %s on %s from %s cascade$/],
  },
};

/**
 * pg_catalog functions that run SQL given as text (query_to_xml and its kin, ts_stat, ts_rewrite)
 * or read whatever relation, cursor, schema or database a value names (table_to_xml and the rest),
 * so a definer calling them with a client's value runs the client's query as the owner. dblink's
 * functions (any name starting dblink) count too.
 */
const EVALUATORS = new Set([
  'query_to_xml', 'query_to_xmlschema', 'query_to_xml_and_xmlschema',
  'table_to_xml', 'table_to_xmlschema', 'table_to_xml_and_xmlschema',
  'cursor_to_xml', 'cursor_to_xmlschema',
  'schema_to_xml', 'schema_to_xmlschema', 'schema_to_xml_and_xmlschema',
  'database_to_xml', 'database_to_xmlschema', 'database_to_xml_and_xmlschema',
  'ts_stat', 'ts_rewrite',
]);

/** The PL/pgSQL statements this checker reads; any other is uninspected. */
const STATEMENTS = new Set([
  'PLpgSQL_stmt_block', 'PLpgSQL_stmt_assign', 'PLpgSQL_stmt_if', 'PLpgSQL_stmt_case', 'PLpgSQL_stmt_loop',
  'PLpgSQL_stmt_while', 'PLpgSQL_stmt_fori', 'PLpgSQL_stmt_fors', 'PLpgSQL_stmt_forc', 'PLpgSQL_stmt_foreach_a',
  'PLpgSQL_stmt_exit', 'PLpgSQL_stmt_return', 'PLpgSQL_stmt_return_next', 'PLpgSQL_stmt_return_query',
  'PLpgSQL_stmt_raise', 'PLpgSQL_stmt_assert', 'PLpgSQL_stmt_execsql', 'PLpgSQL_stmt_dynexecute',
  'PLpgSQL_stmt_dynfors', 'PLpgSQL_stmt_getdiag', 'PLpgSQL_stmt_open', 'PLpgSQL_stmt_fetch', 'PLpgSQL_stmt_close',
  'PLpgSQL_stmt_perform', 'PLpgSQL_stmt_call', 'PLpgSQL_stmt_commit', 'PLpgSQL_stmt_rollback',
]);

/** Each PL/pgSQL statement's dynamic command, which must be one string literal. */
const DYNAMIC = { PLpgSQL_stmt_dynexecute: 'query', PLpgSQL_stmt_dynfors: 'query', PLpgSQL_stmt_return_query: 'dynquery', PLpgSQL_stmt_open: 'dynquery' };

/**
 * The SQL statement kinds the checker reads inside executable code (function bodies, DO blocks and
 * the SQL in EXECUTE literals): DML, whose every expression it walks, DO blocks, which it reads in
 * turn, and LOCK, GRANT, REVOKE and ALTER DEFAULT PRIVILEGES, which run nothing. Any other kind is
 * uninspected: CREATE FUNCTION and PROCEDURE above all (a DO block could create an evaluator, call
 * it and drop it, leaving nothing in pg_proc), and whatever binds a function to syntax or events
 * (operators, casts, aggregates, triggers, rules) or replaces, drops, renames or moves one.
 */
const EXECUTABLE = new Set([
  'SelectStmt', 'InsertStmt', 'UpdateStmt', 'DeleteStmt', 'MergeStmt', 'DoStmt', 'LockStmt', 'GrantStmt',
  'AlterDefaultPrivilegesStmt',
]);

/**
 * The kinds an install file may hold at its top level: those, and DDL whose every expression the
 * checker walks (defaults, checks, index expressions, views, a trigger's function and condition)
 * or that runs nothing. CREATE FUNCTION is read here only, under the rules in statement().
 */
const TOP_LEVEL = new Set([
  ...EXECUTABLE, 'CreateSchemaStmt', 'CreateStmt', 'CompositeTypeStmt', 'CreateEnumStmt', 'CreateDomainStmt',
  'CreateSeqStmt', 'IndexStmt', 'AlterTableStmt', 'ViewStmt', 'CommentStmt', 'CreateFunctionStmt', 'CreateTrigStmt',
]);

const sval = (node) => node?.String?.sval;

/** Reads one piece of SQL or PL/pgSQL and reports what breaks the rules, as "<rule> <where>: <what>". */
class Inspector {
  constructor(where, allow) {
    this.where = where;
    this.allow = allow;
    this.found = [];
  }

  report(rule, what) {
    this.found.push(`${rule} ${this.where}: ${what}`);
  }

  /** Parses SQL statements (the server's default parse mode), or reports why not. */
  parse(sql, context) {
    try {
      return parser.parseSync(sql);
    } catch (error) {
      this.report('uninspected', `${context} doesn't parse (${error.message}): ${sql.slice(0, 80)}`);
      return undefined;
    }
  }

  /** Reads parsed SQL statement by statement. */
  statements(tree, context, kinds = EXECUTABLE) {
    for (const raw of tree?.stmts ?? []) this.statement(raw.stmt, context, kinds);
  }

  /** Reads one statement, if it's of a kind the checker reads where it stands (EXECUTABLE, TOP_LEVEL). */
  statement(node, context, kinds = EXECUTABLE) {
    const [kind, stmt] = Object.entries(node ?? {})[0] ?? [];
    if (kind === 'CreateFunctionStmt' && kinds === TOP_LEVEL) {
      // Its body is read as written, so one that ran before a later file replaced it is read too
      // (and the installed one again, from pg_proc). Functions live only where the checker looks,
      // and nothing drops, renames or moves one, since no statement that does is read anywhere.
      const name = (stmt.funcname ?? []).map(sval);
      if (name.length !== 2 || !SCHEMAS.includes(name[0])) {
        this.report('uninspected', `${context}: creates ${name.join('.')} outside ${SCHEMAS.join(' and ')}, where the checker doesn't read functions`);
      }
      // Parameter defaults run in the calls that omit them.
      this.sql(stmt.parameters ?? [], context);
      const fn = writtenFunction(stmt);
      const language = sval((stmt.options ?? []).find((o) => o.DefElem?.defname === 'language')?.DefElem?.arg);
      const body = new Inspector(this.where, ALLOW[fn.signature]);
      inspectBody(body, stmt, language ?? (stmt.sql_body !== undefined ? 'sql' : undefined), fn, `${context}, the body of ${name.join('.')}`);
      this.found.push(...body.found);
      return;
    }
    if (!kinds.has(kind)) {
      const what =
        kind === 'CreateFunctionStmt'
          ? `creates a ${stmt.is_procedure ? 'procedure' : 'function'} inside executable code, where its body is never read`
          : `${kind ?? 'a statement without a kind'}, which the checker doesn't read ${kinds === TOP_LEVEL ? 'in an install file' : 'inside executable code'}`;
      this.report('uninspected', `${context}: ${what}`);
      return;
    }
    this.sql(node, context);
  }

  /** Walks a parse tree: function calls, DO blocks, triggers, prepared statements, SET search_path. */
  sql(node, context) {
    if (Array.isArray(node)) {
      for (const n of node) this.sql(n, context);
      return;
    }
    if (node === null || typeof node !== 'object') return;
    for (const [key, value] of Object.entries(node)) {
      if (key === 'FuncCall') this.call(value, context);
      else if (key === 'DoStmt') this.doBlock(value, context);
      else if (key === 'CreateTrigStmt') this.trigger(value, context);
      else if (key === 'PrepareStmt' || key === 'ExecuteStmt') this.report('dynamic-sql', `${context}: a prepared statement (${key})`);
      else if (key === 'VariableSetStmt' && value?.name === 'search_path') this.report('dynamic-sql', `${context}: SET search_path at run time`);
      this.sql(value, context);
    }
  }

  call(fc, context) {
    const names = (fc.funcname ?? []).map(sval);
    if (names.length === 0 || names.some((n) => typeof n !== 'string')) {
      this.report('uninspected', `${context}: a function call without a plain name`);
      return;
    }
    const name = names.at(-1);
    const schema = names.length > 1 ? names.at(-2) : undefined;
    if (schema !== undefined && !TRUSTED.has(schema)) {
      this.report('dynamic-sql', `${context}: calls ${names.join('.')}, outside pg_catalog and Ripresa's schemas`);
    } else if ((schema === undefined || schema === 'pg_catalog') && (EVALUATORS.has(name) || name.startsWith('dblink'))) {
      this.report('dynamic-sql', `${context}: calls ${name}, which runs SQL or reads data a value names`);
    } else if (name === 'set_config' && /^\s*search_path\s*$/i.test(fc.args?.[0]?.A_Const?.sval?.sval ?? '')) {
      this.report('dynamic-sql', `${context}: sets search_path at run time`);
    }
  }

  /** A trigger runs its function on the rows it fires for: checked as a call, and named with its schema. */
  trigger(stmt, context) {
    if ((stmt.funcname ?? []).length < 2) this.report('uninspected', `${context}: a trigger function named without its schema`);
    else this.call({ funcname: stmt.funcname }, context);
  }

  doBlock(stmt, context) {
    let body;
    let language = 'plpgsql';
    for (const arg of stmt.args ?? []) {
      const d = arg.DefElem;
      if (d?.defname === 'as') body = sval(d.arg);
      else if (d?.defname === 'language') language = sval(d.arg);
    }
    if (typeof body !== 'string' || language !== 'plpgsql') {
      this.report('uninspected', `${context}: a DO block in ${language ?? 'an unknown language'}`);
      return;
    }
    this.plpgsql(`create function pg_temp.ripresa_do_block() returns void language plpgsql as ${dollarQuote(body)}`, `${context}, DO block`);
  }

  /** Reads a CREATE FUNCTION ... LANGUAGE plpgsql statement with the PL/pgSQL compiler. */
  plpgsql(definition, context) {
    let parsed;
    try {
      parsed = parser.parsePlPgSQLSync(definition);
    } catch (error) {
      this.report('uninspected', `${context}: PL/pgSQL that doesn't compile (${error.message})`);
      return;
    }
    const funcs = parsed?.plpgsql_funcs ?? [];
    if (funcs.length !== 1) {
      this.report('uninspected', `${context}: expected one PL/pgSQL function, found ${funcs.length}`);
      return;
    }
    this.pl(funcs[0], context);
  }

  /** Walks a PL/pgSQL tree: every statement kind known, every expression parsed, dynamic commands checked. */
  pl(node, context) {
    if (Array.isArray(node)) {
      for (const n of node) this.pl(n, context);
      return;
    }
    if (node === null || typeof node !== 'object') return;
    for (const [key, value] of Object.entries(node)) {
      if (key.startsWith('PLpgSQL_stmt_') && !STATEMENTS.has(key)) {
        this.report('uninspected', `${context}: PL/pgSQL statement ${key} at line ${value?.lineno ?? '?'}`);
        continue;
      }
      if (key === 'PLpgSQL_expr') {
        this.expression(value, context);
        continue;
      }
      const dynamic = DYNAMIC[key];
      if (dynamic !== undefined && value?.[dynamic] !== undefined) {
        this.dynamic(value[dynamic], `${context}, line ${value.lineno ?? '?'}`);
        const { [dynamic]: _command, ...rest } = value;
        this.pl(rest, context);
        continue;
      }
      this.pl(value, context);
    }
  }

  /** A PL/pgSQL expression or statement, parsed the way the server parses it. */
  expression(expr, context) {
    const query = expr?.query;
    if (typeof query !== 'string') {
      this.report('uninspected', `${context}: a PL/pgSQL expression without text`);
      return;
    }
    let sql;
    switch (expr.parseMode ?? 0) {
      case 0: // a statement
        sql = query;
        break;
      case 2: // an expression: a SELECT without the keyword
        sql = `SELECT ${query}`;
        break;
      case 3: // assignments: target := expression
      case 4:
      case 5:
        this.assignment(query, context);
        return;
      default:
        this.report('uninspected', `${context}: a PL/pgSQL expression in parse mode ${expr.parseMode}`);
        return;
    }
    this.statements(this.parse(sql, `${context}: the expression`), context);
  }

  /**
   * An assignment, "target := expression" or "target = expression". PostgreSQL's lexer finds the
   * operator: the first := or = outside brackets, since a target is a name followed by fields and
   * subscripts. Each side is then parsed as an expression, so a subscript is checked like any other
   * expression, and a target that isn't a variable, field or element is unread, never skipped.
   */
  assignment(query, context) {
    let tokens;
    try {
      tokens = parser.scanSync(query).tokens;
    } catch (error) {
      this.report('uninspected', `${context}: an assignment the lexer rejects (${error.message}): ${query.slice(0, 80)}`);
      return;
    }
    let depth = 0;
    const op = tokens.find((t) => {
      if (t.text === '[' || t.text === '(') depth++;
      else if (t.text === ']' || t.text === ')') depth--;
      return depth === 0 && (t.text === ':=' || t.text === '=');
    });
    // Token offsets count UTF-8 bytes.
    const bytes = Buffer.from(query, 'utf8');
    const target = op === undefined ? undefined : this.parse(`SELECT ${bytes.subarray(0, op.start).toString('utf8')}`, `${context}: the assignment's target`);
    const select = target?.stmts?.length === 1 ? target.stmts[0].stmt?.SelectStmt : undefined;
    const only = select !== undefined && Object.keys(select).every((k) => ['targetList', 'limitOption', 'op'].includes(k));
    const res = only && select.targetList?.length === 1 ? select.targetList[0].ResTarget : undefined;
    const ref = res !== undefined && res.name === undefined ? (res.val?.A_Indirection?.arg ?? res.val) : undefined;
    if (ref?.ColumnRef === undefined && ref?.ParamRef === undefined) {
      // (A target that doesn't parse has been reported by parse().)
      if (op === undefined || target !== undefined) this.report('uninspected', `${context}: an assignment target the checker can't read: ${query.slice(0, 80)}`);
      return;
    }
    this.sql(target, context);
    this.statements(this.parse(`SELECT ${bytes.subarray(op.end).toString('utf8')}`, `${context}: the expression`), context);
  }

  /** A dynamic command: one string literal (whose SQL is checked), or an allowed template. */
  dynamic(node, context) {
    const query = node?.PLpgSQL_expr?.query;
    const tree = typeof query === 'string' ? this.parse(`SELECT ${query}`, `${context}: the dynamic command`) : undefined;
    if (tree === undefined) {
      if (typeof query !== 'string') this.report('uninspected', `${context}: a dynamic command without text`);
      return;
    }
    const targets = tree.stmts?.[0]?.stmt?.SelectStmt?.targetList;
    const value = tree.stmts?.length === 1 && targets?.length === 1 ? targets[0]?.ResTarget?.val : undefined;
    const literal = value?.A_Const?.sval?.sval;
    if (typeof literal === 'string') {
      this.statements(this.parse(literal, `${context}: the SQL in the EXECUTE literal`), `${context}, inside the EXECUTE literal`);
      return;
    }
    const fc = value?.FuncCall;
    const names = (fc?.funcname ?? []).map(sval);
    const template = fc?.args?.[0]?.A_Const?.sval?.sval;
    const allowed =
      this.allow !== undefined &&
      names.at(-1) === 'format' &&
      (names.length === 1 || (names.length === 2 && names[0] === 'pg_catalog')) &&
      typeof template === 'string' &&
      this.allow.templates.some((t) => t.test(template)) &&
      fc.args.slice(1).every((a) => a?.ColumnRef !== undefined);
    if (!allowed) this.report('dynamic-sql', `${context}: EXECUTE of ${query.replace(/\s+/g, ' ').trim()}`);
  }
}

/** Dollar-quotes a body with a tag it doesn't contain. */
function dollarQuote(body) {
  let tag = 'ripresa_body';
  while (body.includes(`$${tag}$`)) tag += '_';
  return `$${tag}$${body}$${tag}$`;
}

/**
 * The CREATE FUNCTION the PL/pgSQL compiler reads for a function: its body and its parameters'
 * names and modes. The compiler here has no catalog: it takes a type it doesn't know for a record,
 * which serves Ripresa's composites, but an array of records can't be returned or read INTO beside
 * other targets. So arrays of types outside pg_catalog become text[], in the signature and in the
 * body: types decide only what a value may hold at run time, never which statements or SQL the
 * body contains.
 */
function plpgsqlDefinition(fn) {
  const typeOf = (t) => (t.catalog || !t.array ? t.type : 'text[]');
  const modes = { i: '', o: 'out ', b: 'inout ', v: 'variadic ', t: 'out ' };
  const params = (fn.args ?? []).map((a) => `${modes[a.mode] ?? '?'}${a.name ? `"${a.name.replaceAll('"', '""')}" ` : ''}${typeOf(a)}`);
  const out = (fn.args ?? []).some((a) => ['o', 'b', 't'].includes(a.mode));
  const result = out ? 'record' : typeOf({ type: fn.rettype, catalog: fn.ret_catalog, array: fn.ret_array });
  return `create function pg_temp.ripresa_check(${params.join(', ')}) returns ${fn.retset ? 'setof ' : ''}${result} ` +
    `language plpgsql as ${dollarQuote(arraysAsText(fn.src ?? ''))}`;
}

/**
 * A PL/pgSQL body with every array of a schema-qualified type outside pg_catalog written as text[],
 * found with PostgreSQL's lexer, so strings and comments stay as they are. Empty brackets follow a
 * type, never an expression, so no call or SQL changes.
 */
function arraysAsText(body) {
  let tokens;
  try {
    tokens = parser.scanSync(body).tokens;
  } catch {
    return body; // the compiler reports it
  }
  const name = (t) => t !== undefined && /^([A-Za-z_][A-Za-z0-9_$]*|"([^"]|"")+")$/.test(t.text);
  const bytes = Buffer.from(body, 'utf8');
  const parts = [];
  let at = 0;
  for (let i = 0; i + 4 < tokens.length; i++) {
    const [schema, dot, type, open, close] = tokens.slice(i, i + 5);
    if (name(schema) && dot.text === '.' && name(type) && open.text === '[' && close.text === ']' && !/^"?pg_catalog"?$/i.test(schema.text)) {
      parts.push(bytes.subarray(at, schema.start), Buffer.from('text[]'));
      at = close.end;
      i += 4;
    }
  }
  parts.push(bytes.subarray(at));
  return Buffer.concat(parts).toString('utf8');
}

/** What plpgsqlDefinition needs, and the signature ALLOW is keyed by, from a CREATE FUNCTION as an install file writes it. */
function writtenFunction(create) {
  const modes = { FUNC_PARAM_IN: 'i', FUNC_PARAM_DEFAULT: 'i', FUNC_PARAM_OUT: 'o', FUNC_PARAM_INOUT: 'b', FUNC_PARAM_VARIADIC: 'v', FUNC_PARAM_TABLE: 't' };
  // pg_catalog's names for the types the signature shows otherwise (format_type's).
  const shown = { int2: 'smallint', int4: 'integer', int8: 'bigint', bool: 'boolean', float4: 'real', float8: 'double precision', varchar: 'character varying', bpchar: 'character', timestamptz: 'timestamp with time zone', timestamp: 'timestamp without time zone' };
  const typeOf = (t) => {
    const names = (t?.names ?? []).map(sval);
    const array = (t?.arrayBounds ?? []).length > 0;
    if (t?.pct_type) return { type: 'text', catalog: true, array: false, shown: '?' }; // a column's type
    const catalog = names.length === 1 || names[0] === 'pg_catalog';
    const base = catalog ? names.at(-1) : names.join('.');
    return { type: `${names.join('.')}${array ? '[]' : ''}`, catalog, array, shown: `${shown[base] ?? base}${array ? '[]' : ''}` };
  };
  const params = (create.parameters ?? []).map((p) => ({ mode: modes[p.FunctionParameter?.mode] ?? '?', name: p.FunctionParameter?.name ?? '', ...typeOf(p.FunctionParameter?.argType) }));
  const src = (create.options ?? []).find((o) => o.DefElem?.defname === 'as')?.DefElem?.arg?.List?.items?.map(sval);
  const ret = create.returnType === undefined ? { type: 'void', catalog: true, array: false } : typeOf(create.returnType);
  return {
    signature: `${(create.funcname ?? []).map(sval).join('.')}(${params.filter((a) => ['i', 'b', 'v'].includes(a.mode)).map((a) => a.shown).join(',')})`,
    args: params,
    rettype: ret.type,
    ret_catalog: ret.catalog,
    ret_array: ret.array,
    retset: create.returnType?.setof === true,
    src: src?.length === 1 ? src[0] : undefined,
  };
}

/**
 * Reads a function's body: PL/pgSQL with the compiler (fn holds what plpgsqlDefinition needs), SQL
 * statement by statement, a SQL-standard body as parsed with its CREATE FUNCTION.
 */
function inspectBody(ins, create, language, fn, context) {
  if (language === 'plpgsql') {
    if (typeof fn.src !== 'string') ins.report('uninspected', `${context}: a PL/pgSQL body the checker can't find`);
    else ins.plpgsql(plpgsqlDefinition(fn), context);
  } else if (language === 'sql') {
    const body = create.sql_body;
    if (body?.ReturnStmt !== undefined) {
      // A SQL-standard body, parsed with the definition: RETURN and an expression ...
      ins.sql(body, context);
    } else if (body !== undefined) {
      // ... or BEGIN ATOMIC and its statements.
      const lists = body.List?.items;
      if (!Array.isArray(lists) || !lists.every((l) => l?.List !== undefined)) {
        ins.report('uninspected', `${context}: a SQL-standard body the checker can't read`);
      } else {
        for (const list of lists) for (const s of list.List.items ?? []) ins.statement(s, context);
      }
    } else {
      const as = (create.options ?? []).find((o) => o.DefElem?.defname === 'as')?.DefElem?.arg;
      const src = as?.List?.items?.map(sval);
      if (src === undefined || src.length !== 1 || typeof src[0] !== 'string') {
        ins.report('uninspected', `${context}: a SQL body the checker can't find`);
      } else {
        ins.statements(ins.parse(src[0], context), context);
      }
    }
  } else {
    ins.report('uninspected', `${context}: language ${language ?? 'unknown'}, which this checker can't read`);
  }
}

/** Checks one installed function: its body, and its parameters' defaults. */
function inspectFunction(fn) {
  const ins = new Inspector(fn.signature, ALLOW[fn.signature]);
  if (fn.kind === 'a' || typeof fn.def !== 'string') {
    ins.report('uninspected', `an aggregate or a function without a definition`);
    return ins.found;
  }
  const tree = ins.parse(fn.def, 'the definition');
  if (tree === undefined) return ins.found;
  const create = tree.stmts?.length === 1 ? tree.stmts[0].stmt?.CreateFunctionStmt : undefined;
  if (create === undefined) {
    ins.report('uninspected', 'a definition that is not one CREATE FUNCTION');
    return ins.found;
  }
  // A parameter default runs in every call that omits the argument.
  ins.sql(create.parameters ?? [], 'a parameter default');
  inspectBody(ins, create, fn.language, fn, 'the body');
  return ins.found;
}

/** The line a statement starts on (offset in UTF-8 bytes, as the parser gives it), past the whitespace and line comments before it. */
function lineOf(text, offset) {
  let i = Buffer.from(text, 'utf8').subarray(0, offset).toString('utf8').length;
  for (;;) {
    while (i < text.length && /\s/.test(text[i])) i++;
    if (!text.startsWith('--', i)) break;
    const nl = text.indexOf('\n', i);
    i = nl < 0 ? text.length : nl + 1;
  }
  return text.slice(0, i).split('\n').length;
}

/**
 * Reads every statement of the install files (TOP_LEVEL): the DO blocks, code the install runs once
 * and pg_proc never keeps; the functions as written, a body a later file replaces included; and the
 * expressions in the DDL (defaults, checks, index expressions, views, triggers).
 */
function inspectFiles(dir) {
  const found = [];
  for (const file of readdirSync(dir).filter((f) => f.endsWith('.sql')).sort()) {
    const text = readFileSync(join(dir, file), 'utf8');
    const ins = new Inspector(file);
    const tree = ins.parse(text, 'the file');
    for (const raw of tree?.stmts ?? []) {
      ins.where = `${file} line ${lineOf(text, raw.stmt_location ?? 0)}`;
      ins.statement(raw.stmt, 'a statement', TOP_LEVEL);
    }
    found.push(...ins.found);
  }
  return found;
}

async function check(client, sqlDir) {
  const violations = [];
  // Every name written schema-qualified, whatever the role's default path.
  await client.query('set search_path = pg_catalog');
  const { rows: fns } = await client.query(
    `select p.oid::regprocedure::text as signature, n.nspname as schema, l.lanname as language, p.prokind as kind,
            case when p.prokind <> 'a' then pg_get_functiondef(p.oid) end as def, p.prosrc as src, p.proretset as retset,
            format_type(p.prorettype, null) as rettype, rt.typnamespace = 'pg_catalog'::regnamespace as ret_catalog,
            rt.typcategory = 'A' as ret_array,
            (select json_agg(json_build_object(
                      'mode', coalesce(p.proargmodes[a.i], 'i'), 'name', coalesce(p.proargnames[a.i], ''),
                      'type', format_type(t.oid, null), 'catalog', t.typnamespace = 'pg_catalog'::regnamespace,
                      'array', t.typcategory = 'A') order by a.i)
               from unnest(coalesce(p.proallargtypes, p.proargtypes::oid[])) with ordinality as a (type, i)
               join pg_type t on t.oid = a.type) as args,
            p.prosecdef as secdef, p.proconfig as config
       from pg_proc p join pg_namespace n on n.oid = p.pronamespace join pg_language l on l.oid = p.prolang
       join pg_type rt on rt.oid = p.prorettype
      where n.nspname = any ($1) order by 2, 1`,
    [SCHEMAS],
  );
  for (const fn of fns) {
    violations.push(...inspectFunction(fn));
    if (fn.schema === 'ripresa_v1' && !(fn.secdef && (fn.config ?? []).includes(SEARCH_PATH))) {
      violations.push(`definer ${fn.signature}: must be SECURITY DEFINER with SET ${SEARCH_PATH.replace('=', ' = ')}`);
    }
    if (fn.schema !== 'ripresa_v1' && fn.secdef) {
      violations.push(`definer ${fn.signature}: only ripresa_v1 functions may be SECURITY DEFINER`);
    }
  }
  violations.push(...inspectFiles(sqlDir));
  const { rows: grants } = await client.query(
    `select 'schema ' || n.nspname as object from pg_namespace n
      where n.nspname = any ($1) and (has_schema_privilege('public', n.oid, 'usage') or has_schema_privilege('public', n.oid, 'create'))
     union all
     select 'function ' || p.oid::regprocedure::text from pg_proc p join pg_namespace n on n.oid = p.pronamespace
      where n.nspname = any ($1) and has_function_privilege('public', p.oid, 'execute')
     union all
     select 'relation ' || c.oid::regclass::text from pg_class c join pg_namespace n on n.oid = c.relnamespace
      where n.nspname = any ($1)
        and case when c.relkind in ('r', 'p', 'v', 'm', 'f')
                 then has_table_privilege('public', c.oid, 'select,insert,update,delete,truncate,references,trigger') end
     union all
     select 'sequence ' || c.oid::regclass::text from pg_class c join pg_namespace n on n.oid = c.relnamespace
      where n.nspname = any ($1)
        and case when c.relkind = 'S' then has_sequence_privilege('public', c.oid, 'usage,select,update') end
     union all
     select 'type ' || t.oid::regtype::text from pg_type t join pg_namespace n on n.oid = t.typnamespace
      where n.nspname = any ($1) and has_type_privilege('public', t.oid, 'usage')
     order by 1`,
    [SCHEMAS],
  );
  for (const g of grants) violations.push(`public ${g.object}: PUBLIC must have no privilege here`);
  return { checked: fns.length, violations };
}

function engineFiles() {
  const dir = join(root, 'sql', 'ripresa');
  return readdirSync(dir).filter((f) => f.endsWith('.sql')).sort().map((f) => ({ name: f, text: readFileSync(join(dir, f), 'utf8') }));
}

async function connect(url) {
  const client = new pg.Client({ connectionString: url, application_name: 'ripresa-check-sql', connectionTimeoutMillis: 10_000 });
  client.on('error', () => {});
  await client.connect();
  return client;
}

function options(args) {
  const opts = {};
  for (let i = 0; i < args.length; i += 2) {
    const [flag, value] = [args[i], args[i + 1]];
    if (!['--url', '--sql-dir'].includes(flag) || value === undefined || value === '' || flag.slice(2) in opts) return undefined;
    opts[flag.slice(2)] = value;
  }
  return opts;
}

async function main() {
  const opts = options(process.argv.slice(2));
  if (opts === undefined) {
    console.error('usage: check-sql.sh [--url <database url>] [--sql-dir <dir>]');
    return 2;
  }
  const sqlDir = resolve(opts['sql-dir'] ?? join(root, 'sql', 'ripresa'));
  await parser.loadModule();
  let url = opts.url;
  let scratch;
  const admin = process.env.RIPRESA_TEST_ADMIN_URL ?? 'postgresql://ripresa:ripresa@127.0.0.1:55440/postgres';
  if (url === undefined) {
    // A name the e2e harness's stale cleanup recognises, in case this run dies before dropping it.
    scratch = `t_${Date.now()}_${randomBytes(4).toString('hex')}`;
    const a = await connect(admin);
    await a.query(`create database "${scratch}"`).finally(() => a.end());
    const u = new URL(admin);
    u.pathname = `/${scratch}`;
    url = u.toString();
    const installer = await connect(url);
    try {
      await installer.query('begin');
      for (const file of engineFiles()) {
        await installer.query(file.text).catch((e) => {
          throw new Error(`sql/ripresa/${file.name}: ${e.message}`);
        });
      }
      await installer.query('commit');
    } finally {
      await installer.end();
    }
  }
  try {
    const client = await connect(url);
    const { checked, violations } = await check(client, sqlDir).finally(() => client.end());
    const where = scratch === undefined ? new URL(url).pathname.slice(1) : 'a scratch install of sql/ripresa';
    for (const v of violations) console.log(`check-sql: ${v}`);
    console.log(`check-sql: ${checked} functions in ${where}: ${violations.length === 0 ? 'ok' : `${violations.length} violations`}`);
    for (const [fn, { why }] of Object.entries(ALLOW)) console.log(`check-sql: allowed dynamic SQL in ${fn}: ${why}`);
    return violations.length === 0 ? 0 : 1;
  } finally {
    if (scratch !== undefined) {
      const a = await connect(admin);
      await a.query(`drop database if exists "${scratch}" with (force)`).finally(() => a.end());
    }
  }
}

main().then(
  (code) => process.exit(code),
  (error) => {
    console.error(`check-sql: could not run: ${error.message}`);
    process.exit(2);
  },
);
