// Static checks on the engine's functions as PostgreSQL stores them (pg_proc), run by
// scripts/check-sql.sh; docs/security/threat-model.md explains why each rule exists.
//
//   dynamic-sql  No function runs SQL text built at run time: in PL/pgSQL, every EXECUTE (also
//                RETURN QUERY EXECUTE, OPEN ... FOR EXECUTE, FOR ... IN EXECUTE) takes exactly one
//                string literal, with values passed through USING; and no function calls one
//                that runs SQL given as text (query_to_xml and its kin, ts_stat, ts_rewrite,
//                dblink). The functions in ALLOW are the exceptions, each with its reason.
//   definer      Every ripresa_v1 function is SECURITY DEFINER with
//                search_path = pg_catalog, ripresa, pg_temp; no ripresa function is.
//   public       PUBLIC holds no privilege on the schemas or anything in them, and the owner's
//                default privileges give PUBLIC no EXECUTE on functions created later.
//
// Usage: node scripts/check-sql.mjs --url <database url>   check that database's engine
//        node scripts/check-sql.mjs                        install sql/ripresa into a scratch
//                                                          database, check it, drop it
// Exit status: 0 clean, 1 violations (one line each), 2 the check couldn't run.

import { randomBytes } from 'node:crypto';
import { readdirSync, readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
// The e2e package has the PostgreSQL driver.
const pg = createRequire(join(root, 'e2e', 'package.json'))('pg');

const SCHEMAS = ['ripresa', 'ripresa_v1'];
const SEARCH_PATH = 'search_path=pg_catalog, ripresa, pg_temp';

/** Functions allowed to run dynamic SQL, by signature, and why it's safe. */
const ALLOW = {
  'ripresa.set_privilege(text,text,oid,text,oid)':
    'GRANT and REVOKE take no parameters. The object is written from an OID by PostgreSQL ' +
    '(regnamespace, regprocedure, regclass, regtype), the privilege is checked against the fixed list ' +
    'of its object kind, the role is an existing role name quoted with %I, and every keyword comes ' +
    'from a fixed list (sql/ripresa/960_roles.sql).',
};

/** Functions that run SQL given to them as text. */
const EVALUATORS = new Set([
  'query_to_xml', 'query_to_xmlschema', 'query_to_xml_and_xmlschema', 'ts_stat', 'ts_rewrite',
  'dblink', 'dblink_exec', 'dblink_open', 'dblink_send_query',
]);

// --- A tokenizer for PL/pgSQL and SQL bodies: comments dropped, literals kept whole ----------

function scanQuoted(src, start, backslashes) {
  let j = start + 1;
  while (j < src.length) {
    const ch = src[j];
    if (backslashes && ch === '\\') {
      j += 2;
    } else if (ch === "'") {
      if (src[j + 1] !== "'") return j + 1;
      j += 2;
    } else {
      j++;
    }
  }
  return src.length;
}

export function tokenize(src) {
  const tokens = [];
  const n = src.length;
  let i = 0;
  while (i < n) {
    const c = src[i];
    if (/\s/.test(c)) {
      i++;
    } else if (c === '-' && src[i + 1] === '-') {
      const eol = src.indexOf('\n', i);
      i = eol === -1 ? n : eol + 1;
    } else if (c === '/' && src[i + 1] === '*') {
      let depth = 1;
      i += 2;
      while (i < n && depth > 0) {
        if (src[i] === '/' && src[i + 1] === '*') (depth++, (i += 2));
        else if (src[i] === '*' && src[i + 1] === '/') (depth--, (i += 2));
        else i++;
      }
    } else if (c === "'") {
      const end = scanQuoted(src, i, false);
      tokens.push({ type: 'string', text: src.slice(i, end), at: i });
      i = end;
    } else if (c === '$' && /^\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$/.test(src.slice(i, i + 65))) {
      const tag = /^\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$/.exec(src.slice(i, i + 65))[0];
      const close = src.indexOf(tag, i + tag.length);
      const end = close === -1 ? n : close + tag.length;
      tokens.push({ type: 'string', text: src.slice(i, end), at: i });
      i = end;
    } else if (c === '"') {
      let j = i + 1;
      while (j < n && !(src[j] === '"' && src[j + 1] !== '"')) j += src[j] === '"' ? 2 : 1;
      tokens.push({ type: 'quoted', text: src.slice(i, j + 1), at: i });
      i = j + 1;
    } else if (/[A-Za-z_]/.test(c)) {
      let j = i + 1;
      while (j < n && /[A-Za-z0-9_$]/.test(src[j])) j++;
      const word = src.slice(i, j);
      if (src[j] === "'" && /^[EeBbXxNn]$/.test(word)) {
        const end = scanQuoted(src, j, /^[Ee]$/.test(word));
        tokens.push({ type: 'string', text: src.slice(i, end), at: i });
        i = end;
      } else if (/^[Uu]$/.test(word) && src[j] === '&' && src[j + 1] === "'") {
        const end = scanQuoted(src, j + 1, false);
        tokens.push({ type: 'string', text: src.slice(i, end), at: i });
        i = end;
      } else {
        tokens.push({ type: 'word', text: word, lower: word.toLowerCase(), at: i });
        i = j;
      }
    } else if (c === '|' && src[i + 1] === '|') {
      tokens.push({ type: 'op', text: '||', at: i });
      i += 2;
    } else {
      tokens.push({ type: 'punct', text: c, at: i });
      i++;
    }
  }
  return tokens;
}

const isWord = (t, ...words) => t !== undefined && t.type === 'word' && words.includes(t.lower);
const isPunct = (t, p) => t !== undefined && t.type === 'punct' && t.text === p;

/** Each dynamic-SQL problem in one function body: { at, what }. */
export function dynamicSql(src) {
  const tokens = tokenize(src);
  const problems = [];
  for (let k = 0; k < tokens.length; k++) {
    const t = tokens[k];
    if (isWord(t, ...EVALUATORS) && isPunct(tokens[k + 1], '(')) {
      problems.push({ at: t.at, what: `calls ${t.lower}(), which runs SQL given as text` });
    }
    if (!isWord(t, 'execute')) continue;
    // Not a dynamic EXECUTE: a privilege in GRANT or REVOKE, or CREATE TRIGGER's EXECUTE FUNCTION.
    if (isWord(tokens[k - 1], 'grant', 'revoke') || isPunct(tokens[k - 1], ',')) continue;
    if (isWord(tokens[k + 1], 'function', 'procedure')) continue;
    const command = [];
    let depth = 0;
    for (let m = k + 1; m < tokens.length; m++) {
      const u = tokens[m];
      if (isPunct(u, '(')) depth++;
      if (isPunct(u, ')')) depth--;
      if (depth <= 0 && (isPunct(u, ';') || isWord(u, 'using', 'into'))) break;
      command.push(u);
    }
    if (command.length !== 1 || command[0].type !== 'string') {
      const text = command.map((u) => u.text).join(' ');
      problems.push({ at: t.at, what: `EXECUTE of ${text.length > 120 ? `${text.slice(0, 117)}...` : text || 'nothing'}` });
    }
  }
  return problems;
}

// --- The checks ------------------------------------------------------------------------------

async function check(client) {
  const violations = [];
  // Every name written schema-qualified, whatever the role's default path.
  await client.query('set search_path = pg_catalog');
  const { rows: fns } = await client.query(
    `select p.oid::regprocedure::text as signature, n.nspname as schema, l.lanname as language,
            p.prosrc as src, p.prosecdef as secdef, p.proconfig as config
       from pg_proc p join pg_namespace n on n.oid = p.pronamespace join pg_language l on l.oid = p.prolang
      where n.nspname = any ($1) order by 2, 1`,
    [SCHEMAS],
  );
  for (const fn of fns) {
    if ((fn.language === 'plpgsql' || fn.language === 'sql') && !(fn.signature in ALLOW)) {
      for (const p of dynamicSql(fn.src ?? '')) violations.push(`dynamic-sql ${fn.signature}: ${p.what}`);
    }
    if (fn.schema === 'ripresa_v1' && !(fn.secdef && (fn.config ?? []).includes(SEARCH_PATH))) {
      violations.push(`definer ${fn.signature}: must be SECURITY DEFINER with SET ${SEARCH_PATH.replace('=', ' = ')}`);
    }
    if (fn.schema !== 'ripresa_v1' && fn.secdef) {
      violations.push(`definer ${fn.signature}: only ripresa_v1 functions may be SECURITY DEFINER`);
    }
  }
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
     select 'default privileges of ' || n.nspowner::regrole::text from pg_namespace n
      where n.nspname = 'ripresa_v1' and not exists (
        select 1 from pg_default_acl d
         where d.defaclrole = n.nspowner and d.defaclnamespace = 0 and d.defaclobjtype = 'f'
           and not exists (select 1 from aclexplode(d.defaclacl) a where a.grantee = 0))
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

async function main() {
  const args = process.argv.slice(2);
  if (!(args.length === 0 || (args.length === 2 && args[0] === '--url' && args[1] !== ''))) {
    console.error('usage: check-sql.sh [--url <database url>]');
    return 2;
  }
  let url = args[1];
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
    const { checked, violations } = await check(client).finally(() => client.end());
    const where = scratch === undefined ? new URL(url).pathname.slice(1) : 'a scratch install of sql/ripresa';
    for (const v of violations) console.log(`check-sql: ${v}`);
    console.log(`check-sql: ${checked} functions in ${where}: ${violations.length === 0 ? 'ok' : `${violations.length} violations`}`);
    for (const [fn, why] of Object.entries(ALLOW)) console.log(`check-sql: allowed dynamic SQL in ${fn}: ${why}`);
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
