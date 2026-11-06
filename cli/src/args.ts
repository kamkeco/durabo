// The command line: commands, their positional arguments and flags, and the global flags (--url,
// --json, --help), which may stand anywhere. No dependency: the grammar is small and strict, and
// every mistake is a usage error (exit 2) that says what was expected.

import { usage } from './errors.ts';

export type FlagType = 'string' | 'int' | 'bool';

export interface FlagSpec {
  readonly name: string;
  readonly type: FlagType;
  readonly help: string;
  /** The value's placeholder in help: `--limit <n>`. */
  readonly value?: string;
}

export interface ArgSpec {
  readonly name: string;
  readonly help: string;
  readonly optional?: boolean;
  /** The last argument only: given once or more (`<setting>=<value>...`). */
  readonly repeats?: boolean;
}

export type FlagValue = string | number | boolean;

export interface Invocation {
  readonly words: readonly string[];
  readonly flags: ReadonlyMap<string, FlagValue>;
  readonly url: string | undefined;
  readonly json: boolean;
  readonly help: boolean;
}

export interface CommandSpec<C> {
  /** The words that name it: ['tasks', 'list']. */
  readonly path: readonly string[];
  readonly summary: string;
  readonly args?: readonly ArgSpec[];
  readonly flags?: readonly FlagSpec[];
  /** Extra lines for `--help`: output, exit codes. */
  readonly details?: string;
  run(ctx: C): Promise<number | void>;
}

export const GLOBAL_FLAGS: readonly FlagSpec[] = [
  { name: 'url', type: 'string', value: '<url>', help: 'PostgreSQL URL (default: RIPRESA_URL, then the PG* variables)' },
  { name: 'json', type: 'bool', help: 'machine output: one JSON document on stdout; errors as JSON on stderr' },
  { name: 'help', type: 'bool', help: 'show help' },
];

interface RawFlag {
  readonly name: string;
  readonly value: string | undefined;
}

/**
 * Splits argv into words and flags. Whether a flag takes the next word as its value is known
 * before the command is: every command's flags (and the global ones) are named consistently.
 */
function tokenize(argv: readonly string[], valued: ReadonlySet<string>): { words: string[]; raw: RawFlag[] } {
  const words: string[] = [];
  const raw: RawFlag[] = [];
  for (let i = 0; i < argv.length; i++) {
    const token = argv[i] as string;
    if (token === '--') {
      words.push(...argv.slice(i + 1));
      break;
    }
    if (token === '-h') {
      raw.push({ name: 'help', value: undefined });
    } else if (token.startsWith('--') && token.length > 2) {
      const eq = token.indexOf('=');
      if (eq >= 0) {
        raw.push({ name: token.slice(2, eq), value: token.slice(eq + 1) });
      } else {
        const name = token.slice(2);
        const next = argv[i + 1];
        if (valued.has(name) && next !== undefined && !(next.startsWith('--') && next.length > 2)) {
          raw.push({ name, value: next });
          i++;
        } else {
          raw.push({ name, value: undefined });
        }
      }
    } else if (token.startsWith('-') && token.length > 1 && !/^-\d/.test(token)) {
      throw usage(`unknown option ${token}`, 'flags are written --name (or --name=value); run `ripresa help`');
    } else {
      words.push(token);
    }
  }
  return { words, raw };
}

export interface Resolved<C> {
  readonly command: CommandSpec<C> | undefined;
  readonly invocation: Invocation;
  /** Positional arguments after the command's words. */
  readonly args: readonly string[];
}

/** Finds the command argv names and types its flags. A bare group (`tasks`) resolves to nothing. */
export function resolve<C>(argv: readonly string[], commands: ReadonlyArray<CommandSpec<C>>): Resolved<C> {
  const valued = new Set<string>();
  for (const f of [...GLOBAL_FLAGS, ...commands.flatMap((c) => c.flags ?? [])]) if (f.type !== 'bool') valued.add(f.name);
  const { words, raw } = tokenize(argv, valued);
  let command: CommandSpec<C> | undefined;
  for (const c of commands) {
    if (c.path.length <= words.length && c.path.every((w, i) => words[i] === w)) {
      if (command === undefined || c.path.length > command.path.length) command = c;
    }
  }
  const specs = new Map<string, FlagSpec>([...GLOBAL_FLAGS, ...(command?.flags ?? [])].map((f) => [f.name, f]));
  const flags = new Map<string, FlagValue>();
  const where = command === undefined ? '' : ` for \`ripresa ${command.path.join(' ')}\``;
  for (const r of raw) {
    const spec = specs.get(r.name);
    if (spec === undefined) {
      const known = [...specs.keys()].map((n) => `--${n}`).join(', ');
      throw usage(`unknown flag --${r.name}${where}`, `known flags: ${known}`);
    }
    if (flags.has(spec.name)) throw usage(`--${spec.name} given twice`);
    const value = r.value;
    if (spec.type === 'bool') {
      if (value !== undefined && value !== 'true' && value !== 'false') throw usage(`--${spec.name} takes no value`);
      flags.set(spec.name, value !== 'false');
    } else if (value === undefined) {
      throw usage(`--${spec.name} needs a value${spec.value ? ` ${spec.value}` : ''}`);
    } else if (spec.type === 'int') {
      if (!/^-?\d{1,15}$/.test(value)) throw usage(`--${spec.name} must be an integer, not ${JSON.stringify(value)}`);
      flags.set(spec.name, Number(value));
    } else {
      flags.set(spec.name, value);
    }
  }
  const url = flags.get('url');
  return {
    command,
    args: words.slice(command?.path.length ?? 0),
    invocation: {
      words,
      flags,
      url: typeof url === 'string' ? url : undefined,
      json: flags.get('json') === true,
      help: flags.get('help') === true,
    },
  };
}

/** The positional arguments, checked against the command's spec. */
export function checkArgs<C>(command: CommandSpec<C>, args: readonly string[]): void {
  const specs = command.args ?? [];
  const required = specs.filter((a) => !a.optional).length;
  const name = `ripresa ${command.path.join(' ')}`;
  if (args.length < required) {
    throw usage(`\`${name}\` needs ${specs.slice(args.length, required).map((a) => `<${a.name}>`).join(' ')}`, `usage: ${synopsis(command)}`);
  }
  if (args.length > specs.length && specs[specs.length - 1]?.repeats !== true) throw usage(`unexpected argument ${JSON.stringify(args[specs.length])} for \`${name}\``, `usage: ${synopsis(command)}`);
}

export function synopsis<C>(command: CommandSpec<C>): string {
  const args = (command.args ?? []).map((a) => `${a.optional ? `[<${a.name}>]` : `<${a.name}>`}${a.repeats ? '...' : ''}`);
  const flags = (command.flags ?? []).map((f) => `[--${f.name}${f.type === 'bool' ? '' : ` ${f.value ?? '<value>'}`}]`);
  return ['ripresa', ...command.path, ...args, ...flags].join(' ');
}

function flagLines(flags: readonly FlagSpec[]): string[] {
  const left = flags.map((f) => `  --${f.name}${f.type === 'bool' ? '' : ` ${f.value ?? '<value>'}`}`);
  const width = Math.max(...left.map((l) => l.length)) + 2;
  return flags.map((f, i) => `${(left[i] as string).padEnd(width)}${f.help}`);
}

/** `ripresa <command> --help`. */
export function commandHelp<C>(command: CommandSpec<C>): string {
  const lines = [`usage: ${synopsis(command)}`, '', command.summary];
  if (command.args?.length) {
    lines.push('', 'arguments:', ...command.args.map((a) => `  <${a.name}>  ${a.help}${a.optional ? ' (optional)' : ''}`));
  }
  if (command.flags?.length) lines.push('', 'flags:', ...flagLines(command.flags));
  lines.push('', 'global flags:', ...flagLines(GLOBAL_FLAGS));
  if (command.details) lines.push('', command.details);
  return lines.join('\n');
}

function flagDoc(f: FlagSpec): Record<string, unknown> {
  return { name: f.name, type: f.type, value: f.value ?? null, help: f.help };
}

/** `ripresa <command> --help --json`: what commandHelp prints, as data. */
export function commandDoc<C>(command: CommandSpec<C>): Record<string, unknown> {
  return {
    command: command.path.join(' '),
    usage: synopsis(command),
    summary: command.summary,
    args: (command.args ?? []).map((a) => ({ name: a.name, help: a.help, optional: a.optional === true, repeats: a.repeats === true })),
    flags: (command.flags ?? []).map(flagDoc),
    details: command.details ?? null,
  };
}

/** `ripresa help --json`: the commands and the global flags, as data. */
export function helpDoc<C>(commands: ReadonlyArray<CommandSpec<C>>): Record<string, unknown> {
  return { commands: commands.map(commandDoc), global_flags: GLOBAL_FLAGS.map(flagDoc) };
}

/** `ripresa help`. */
export function overviewHelp<C>(commands: ReadonlyArray<CommandSpec<C>>, exits: string): string {
  const names = commands.map((c) => c.path.join(' '));
  const width = Math.max(...names.map((n) => n.length)) + 4;
  return [
    'usage: ripresa <command> [arguments] [flags]',
    '',
    'commands:',
    ...commands.map((c, i) => `  ${(names[i] as string).padEnd(width)}${c.summary}`),
    '',
    'global flags:',
    ...flagLines(GLOBAL_FLAGS),
    '',
    'Connection settings: --url, else RIPRESA_URL, else the standard PG* variables (PGHOST, PGPORT,',
    'PGDATABASE, PGUSER, PGPASSWORD, PGSSLMODE, PGOPTIONS) and ~/.pgpass.',
    '',
    exits,
    '',
    'Run `ripresa <command> --help` for a command\'s flags and output.',
  ].join('\n');
}
