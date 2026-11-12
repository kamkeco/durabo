// Finds the ripresa_v1 calls in a recorded statement and gives each argument its parameter name
// and type, whatever way a runner wrote the call: positional or named arguments, $n parameters,
// casts, or inline literals in a simple query.

import type pg from 'pg';

import type { WireCall } from './wire.ts';

export interface Signature {
  fn: string;
  /** Input parameters in order: name and SQL type (uuid, bigint, jsonb, ...). */
  params: Array<{ name: string; type: string }>;
}

export type Signatures = Map<string, Signature[]>;

/** The ripresa_v1 functions of the installed engine, read from the catalog. */
export async function loadSignatures(client: pg.Client | pg.Pool): Promise<Signatures> {
  const { rows } = await client.query<{ fn: string; names: string[] | null; modes: string[] | null; types: string[] }>(`
    select p.proname as fn, p.proargnames as names, p.proargmodes::text[] as modes,
           array(select format_type(t, null) from unnest(p.proargtypes::oid[]) as t) as types
    from pg_proc as p join pg_namespace as n on n.oid = p.pronamespace
          where n.nspname = 'ripresa_v1'
      order by p.proname, p.pronargs, p.oid`);
  const out: Signatures = new Map();
  for (const row of rows) {
    const names = (row.names ?? []).filter((_, k) => row.modes === null || ['i', 'b', 'v'].includes(row.modes[k]!));
    const params = row.types.map((type, k) => ({ name: names[k] ?? `$${k + 1}`, type }));
    out.set(row.fn, [...(out.get(row.fn) ?? []), { fn: row.fn, params }]);
  }
  return out;
}

/** An argument's value as text, as PostgreSQL would receive it, or raw SQL we couldn't read. */
export type ArgText = { text: string | null } | { raw: string };

export interface ParsedCall {
  fn: string;
  args: Map<string, { type: string; value: ArgText }>;
}

/** Skips a string literal, quoted identifier, dollar quote or comment at `i`; returns the next index. */
function skipQuoted(sql: string, i: number): number {
  const c = sql[i];
  if (c === "'" || c === '"') {
    const escapes = c === "'" && i > 0 && /[eE]/.test(sql[i - 1]!) && !/\w/.test(sql[i - 2] ?? ' ');
    for (let j = i + 1; j < sql.length; j++) {
      if (escapes && sql[j] === '\\') j++;
      else if (sql[j] === c) {
        if (sql[j + 1] === c) j++;
        else return j + 1;
      }
    }
    return sql.length;
  }
  if (c === '-' && sql[i + 1] === '-') {
    const end = sql.indexOf('\n', i);
    return end < 0 ? sql.length : end + 1;
  }
  if (c === '/' && sql[i + 1] === '*') {
    const end = sql.indexOf('*/', i + 2);
    return end < 0 ? sql.length : end + 2;
  }
  if (c === '$') {
    const tag = /^\$([A-Za-z_][A-Za-z0-9_]*)?\$/.exec(sql.slice(i));
    if (tag !== null) {
      const end = sql.indexOf(tag[0], i + tag[0].length);
      return end < 0 ? sql.length : end + tag[0].length;
    }
  }
  return i;
}

/**
 * The statements of a simple Query, split at top-level semicolons as PostgreSQL splits them, with
 * empty ones (whitespace and comments only) dropped: the server answers each of the rest on its own.
 */
export function splitStatements(sql: string): string[] {
  const out: string[] = [];
  let from = 0;
  let depth = 0;
  for (let i = 0; i < sql.length;) {
    const skipped = skipQuoted(sql, i);
    if (skipped !== i) {
      i = skipped;
      continue;
    }
    const c = sql[i];
    if (c === '(') depth++;
    else if (c === ')' && depth > 0) depth--;
    else if (c === ';' && depth === 0) {
      out.push(sql.slice(from, i));
      from = i + 1;
    }
    i++;
  }
  out.push(sql.slice(from));
  return out.map((s) => s.trim()).filter((s) => s.replace(/--[^\n]*|\/\*[\s\S]*?\*\//g, '').trim() !== '');
}

/** Splits `sql` from `start` (just after an opening parenthesis) at top-level commas. */
function splitArgs(sql: string, start: number): { args: string[]; end: number } {
  const args: string[] = [];
  let depth = 0;
  let from = start;
  for (let i = start; i < sql.length;) {
    const skipped = skipQuoted(sql, i);
    if (skipped !== i) {
      i = skipped;
      continue;
    }
    const c = sql[i]!;
    if (c === '(' || c === '[') depth++;
    else if ((c === ')' || c === ']') && depth > 0) depth--;
    else if (c === ')') {
      const last = sql.slice(from, i).trim();
      if (last !== '' || args.length > 0) args.push(last);
      return { args, end: i + 1 };
    } else if (c === ',' && depth === 0) {
      args.push(sql.slice(from, i).trim());
      from = i + 1;
    }
    i++;
  }
  return { args, end: sql.length };
}

/** Reads one argument expression: $n, a literal, NULL, a boolean or a number, with casts. */
function readArg(expr: string, params: Array<string | null>): ArgText {
  let e = expr.trim();
  for (;;) {
    const cast = /^cast\s*\(([\s\S]*)\s+as\s+[\w\s."[\]()]+\)$/i.exec(e);
    if (cast !== null) e = cast[1]!.trim();
    else if (e.startsWith('(') && e.endsWith(')') && splitArgs(e, 1).end === e.length) e = e.slice(1, -1).trim();
    else break;
  }
  const strip = (rest: string): boolean => /^(\s*::\s*[\w\s."[\]()]+?)*\s*$/.test(rest);
  const param = /^\$([0-9]+)/.exec(e);
  if (param !== null && strip(e.slice(param[0].length))) {
    const index = Number(param[1]) - 1;
    return index < params.length ? { text: params[index]! } : { raw: expr };
  }
  if (e.startsWith("'") || /^[eE]'/.test(e)) {
    const at = e.startsWith("'") ? 0 : 1;
    const end = skipQuoted(e, at);
    if (strip(e.slice(end))) {
      let text = e.slice(at + 1, end - 1).replace(/''/g, "'");
      if (at === 1) text = text.replace(/\\(.)/g, (_, ch: string) => ({ n: '\n', t: '\t', r: '\r', b: '\b', f: '\f' })[ch] ?? ch);
      return { text };
    }
  }
  const word = /^(null|true|false|-?[0-9]+(\.[0-9]+)?([eE][+-]?[0-9]+)?)/i.exec(e);
  if (word !== null && strip(e.slice(word[0].length))) {
    return { text: word[0].toLowerCase() === 'null' ? null : word[0].toLowerCase() };
  }
  return { raw: expr };
}

/** Every ripresa_v1 call in the statement, with its arguments named by the engine's signatures. */
export function parseCalls(call: WireCall, signatures: Signatures): ParsedCall[] {
  const out: ParsedCall[] = [];
  const sql = call.sql;
  for (let i = 0; i < sql.length;) {
    const skipped = skipQuoted(sql, i);
    if (skipped !== i && sql[i] !== '"') {
      i = skipped;
      continue;
    }
    const m = /^"?ripresa_v1"?\s*\.\s*"?([a-z_][a-z0-9_]*)"?\s*\(/i.exec(sql.slice(i, i + 80));
    if (m === null || (i > 0 && /[\w.]/.test(sql[i - 1]!))) {
      i = skipped !== i ? skipped : i + 1;
      continue;
    }
    const fn = m[1]!.toLowerCase();
    const { args, end } = splitArgs(sql, i + m[0].length);
    const candidates = signatures.get(fn) ?? [];
    const signature = overload(candidates, args);
    const named = new Map<string, { type: string; value: ArgText }>();
    args.forEach((arg, k) => {
      const nm = /^([a-z_][a-z0-9_]*)\s*(=>|:=)\s*([\s\S]*)$/i.exec(arg);
      const name = nm !== null ? nm[1]!.toLowerCase() : (signature?.params[k]?.name ?? `$${k + 1}`);
      const type = signature?.params.find((p) => p.name === name)?.type ?? 'unknown';
      named.set(name, { type, value: readArg(nm !== null ? nm[3]! : arg, call.params) });
    });
    out.push({ fn, args: named });
    i = end;
  }
  return out;
}
/**
 * The overload a call means. A named argument picks the signature that has it; otherwise the one
 * with the fewest parameters that take every argument given, as PostgreSQL resolves a call by arity
 * before types here: `send($1, $2, $3)` is the producer's send, not the lease-owned send of eight,
 * whatever order the catalog lists them in (it differs across PostgreSQL versions and plans).
 */
export function overload(candidates: readonly Signature[], args: readonly string[]): Signature | undefined {
  const names = args
    .map((arg) => /^([a-z_][a-z0-9_]*)\s*(=>|:=)/i.exec(arg)?.[1]?.toLowerCase())
    .filter((name): name is string => name !== undefined);
  const fitting = candidates
    .filter((s) => s.params.length >= args.length && names.every((name) => s.params.some((p) => p.name === name)))
    .sort((a, b) => a.params.length - b.params.length);
  return fitting[0] ?? candidates.find((s) => s.params.length >= args.length) ?? candidates[0];
}
