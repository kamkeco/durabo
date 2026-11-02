// No stack trace ever reaches the user: every failure the tests can provoke ends with a message,
// a fix and its documented exit code (docs/cli.md), as text or, with --json, as one JSON object on
// stderr.

import { randomUUID } from 'node:crypto';
import { chmodSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { type AddressInfo, connect, createServer, type Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import type { Processes, TestDb } from '../../fixtures/index.ts';
import { withScratch } from '../security/helpers.ts';
import { cli, cliCommand, type CliOptions, enqueue, stackTraceIn, withLoginRoles } from './helpers.ts';

/** Runs the CLI, expecting a failure with this exit code, a message and a fix, and no stack trace. */
async function fails(procs: Processes, db: TestDb | null, args: readonly string[], exit: number, message: RegExp, options: CliOptions = {}): Promise<string> {
  const run = await cli(procs, db, args, options);
  const all = `${run.stdout}\n${run.stderr}`;
  expect({ args, code: run.code, stack: stackTraceIn(all) }, all).toEqual({ args, code: exit, stack: null });
  expect(run.stderr, all).toMatch(/^ripresa: [\s\S]+\n {2}fix: .+$/);
  expect(run.stderr).toMatch(message);
  return run.stderr;
}

test('usage errors: exit 2, saying what was expected', async ({ db, procs }) => {
  const id = randomUUID();
  const cases: Array<[string[], RegExp]> = [
    [['frobnicate'], /unknown command `frobnicate`/],
    [['tasks'], /`ripresa tasks` needs a subcommand: tasks list, tasks show, tasks find, tasks cancel, tasks resume, tasks rerun/],
    [['tasks', 'rerun'], /`ripresa tasks rerun` needs <task-id>/],
    [['tasks', 'rerun', 'not-a-uuid'], /task id "not-a-uuid" is not a UUID/],
    [['tasks', 'list', '--bogus'], /unknown flag --bogus for `ripresa tasks list`/],
    [['tasks', 'list', '-q'], /unknown option -q/],
    [['tasks', 'list', '--limit', 'ten'], /--limit must be an integer, not "ten"/],
    [['tasks', 'list', '--limit', '0'], /--limit must be an integer from 1 to 1000/],
    [['tasks', 'list', '--state', 'stuck'], /--state "stuck" is not a task state/],
    [['tasks', 'list', '--after', 'not a cursor!'], /--after "not a cursor!" is not a cursor from `ripresa tasks list`/],
    [['tasks', 'list', '--queue', 'bad queue'], /queue: must match/],
    // Item 11's filters (CLI slice 6).
    [['tasks', 'list', '--parent', 'nope'], /--parent "nope" is not a task id \(a UUID\)/],
    [['tasks', 'list', '--worker', 'nope'], /--worker "nope" is not a worker id \(a UUID\)/],
    [['tasks', 'list', '--worker', id, '--state', 'failed'], /--worker lists running tasks only, and --state is failed/],
    [['tasks', 'list', '--version', '0'], /--version must be an integer from 1 to 2147483647/],
    [['tasks', 'list', '--error-type', ''], /--error-type must be 1 to 255 bytes/],
    [['tasks', 'list', '--enqueued-before', '2026-11-01'], /--enqueued-before "2026-11-01" is not an ISO 8601 time with Z or an offset/],
    [['tasks', 'show'], /`ripresa tasks show` needs <task-id>/],
    [['tasks', 'show', 'not-a-uuid'], /task id "not-a-uuid" is not a UUID/],
    [['tasks', 'show', id, 'extra'], /unexpected argument "extra"/],
    [['tasks', 'cancel', id, '--reason', ''], /options\.reason: must be text of 1 to 1000 bytes/],
    [['schedules', 'preview'], /give a schedule name or --spec/],
    [['schedules', 'preview', '--spec', '{not json'], /--spec is not JSON/],
    [['schedules', 'preview', '--spec', '{"cron": "61 * * * *"}'], /spec\.cron/],
  ];
  for (const [args, message] of cases) await fails(procs, db, args, 2, message);
  // A cursor from another listing is refused by the engine, as a usage error too.
  const page = await cli(procs, db, ['tasks', 'list', '--json', '--limit', '1']);
  await enqueue(db, 'q', 'job', 3);
  const next = JSON.parse((await cli(procs, db, ['tasks', 'list', '--json', '--limit', '1'])).stdout).next as string;
  expect(page.code).toBe(0);
  await fails(procs, db, ['tasks', 'list', '--state', 'ready', '--after', next], 2, /after: must be the cursor of a page of this listing/);
  await fails(procs, null, ['status'], 2, /--url: not a PostgreSQL URL/, { url: 'postgresql://ripresa:x@[bad/x' });
  await fails(procs, null, ['version'], 2, /RIPRESA_SQL_DIR \(\/nonexistent\/sql\) has no engine files/, { url: null, env: { RIPRESA_SQL_DIR: '/nonexistent/sql' } });
});

test('connection errors: exit 3, saying where it connected and from which settings', async ({ db, procs }) => {
  const url = new URL(db.directUrl);
  const refused = new URL(url);
  refused.port = '1';
  await fails(procs, null, ['status'], 3, /cannot connect to PostgreSQL at 127\.0\.0\.1:1, database \S+, user \S+ \(settings from --url\): connection refused/, { url: refused.toString() });
  const unknownHost = new URL(url);
  unknownHost.hostname = 'no-such-host.invalid';
  await fails(procs, null, ['status'], 3, /cannot connect to PostgreSQL at no-such-host\.invalid:\d+.*: (unknown host|the host name could not be resolved)/, { url: unknownHost.toString() });
  const badPassword = new URL(url);
  badPassword.password = 'wrong';
  const auth = await fails(procs, null, ['status'], 3, /authentication failed/, { url: badPassword.toString() });
  expect(auth).not.toContain('wrong');
  const noDb = new URL(url);
  noDb.pathname = '/no_such_database_for_ripresa';
  await fails(procs, null, ['status'], 3, /no such database/, { url: noDb.toString() });
  // From the PG* variables, which the message names.
  await fails(procs, null, ['status'], 3, /settings from the PG\* variables \(PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD\)/, {
    url: null, env: { PGHOST: '127.0.0.1', PGPORT: '1', PGDATABASE: db.name, PGUSER: 'ripresa', PGPASSWORD: 'ripresa' },
  });
  // RIPRESA_URL, when there's no --url.
  await fails(procs, null, ['status'], 3, /settings from RIPRESA_URL/, { url: null, env: { RIPRESA_URL: refused.toString() } });
});

test('a statement cut short, by a lock it waits for or a terminated backend: exit 3', async ({ db, procs }) => {
  const [id] = await enqueue(db, 'q', 'job', 1);
  const holder = await db.session();
  await holder.query('begin');
  await holder.query('select 1 from ripresa.tasks where id = $1 for update', [id]);
  await fails(procs, db, ['tasks', 'cancel', id as string], 3, /a lock it needs is held.*lock timeout/, { env: { PGOPTIONS: '-c lock_timeout=300' } });
  // The same wait, ended by an administrator.
  const command = await cliCommand();
  const waiting = await procs.spawn('ripresa-cancel', [...command, 'tasks', 'cancel', id as string, '--url', db.directUrl]);
  let pid: number | undefined;
  for (let i = 0; i < 200 && pid === undefined; i++) {
    const rows = await db.query<{ pid: number }>("select pid from pg_stat_activity where datname = current_database() and application_name = 'ripresa-cli' and wait_event_type = 'Lock'");
    pid = rows[0]?.pid;
    if (pid === undefined) await new Promise((resolve) => setTimeout(resolve, 50));
  }
  expect(pid).toBeDefined();
  await db.query('select pg_terminate_backend($1)', [pid]);
  const exit = await waiting.waitForExit({ timeoutMs: 30_000 });
  await waiting.settle(5_000);
  const out = waiting.output();
  expect({ code: exit.code, stack: stackTraceIn(out) }, out).toEqual({ code: 3, stack: null });
  expect(waiting.output('err')).toMatch(/^ripresa: (PostgreSQL .* is unavailable|lost the connection to PostgreSQL).*\n {2}fix: /);
  await holder.query('rollback');
});

test('no engine, another protocol, no privileges, not found, refused and an engine error: exits 4, 5, 6, 7 and 70', async ({ db, procs }) => {
  await withScratch(async (scratch) => {
    await fails(procs, null, ['status'], 4, /no usable Ripresa engine.*schema "ripresa_v1" does not exist/, { url: scratch.directUrl });
    await fails(procs, null, ['tasks', 'list'], 4, /fix: install the engine with `ripresa migrate`/, { url: scratch.directUrl });
  });
  const [ready] = await enqueue(db, 'q', 'job', 1);
  await fails(procs, db, ['tasks', 'show', randomUUID()], 6, /no task [0-9a-f-]{36}/);
  await fails(procs, db, ['tasks', 'cancel', randomUUID()], 6, /no task/);
  await fails(procs, db, ['schedules', 'pause', 'nope'], 6, /no schedule "nope"/);
  const refused = await cli(procs, db, ['tasks', 'resume', ready as string]);
  expect({ code: refused.code, stack: stackTraceIn(refused.stdout + refused.stderr) }).toEqual({ code: 7, stack: null });

  await withLoginRoles(db, { nobody: [], app: ['producer'] }, async (urls, roles) => {
    await fails(procs, null, ['status'], 5, new RegExp(`permission denied.*\\n  fix: map the role to a Ripresa role.*"observer": \\["${roles.nobody}"\\]`), { url: urls.nobody as string });
    await fails(procs, null, ['tasks', 'list'], 5, /permission denied for function list_tasks/, { url: urls.app as string });
  });

  // An engine error the CLI can't expect: reported with its SQLSTATE, exit 70.
  await db.query('drop view ripresa.cli_task_rows cascade');
  await fails(procs, db, ['tasks', 'list'], 70, /PostgreSQL reported an error .*\(SQLSTATE 42P01\)/);
  await db.query(`create or replace function ripresa_v1.protocol_range() returns table (min int, max int)
                  language sql stable security definer set search_path = pg_catalog, ripresa, pg_temp as $$ select 2, 2 $$`);
  await fails(procs, db, ['status'], 4, /incompatible Ripresa engine.*this installation speaks protocols 2 to 2, not 1/);
});

test('with --json, errors are one JSON object on stderr, and stdout stays empty', async ({ db, procs }) => {
  const usage = await cli(procs, db, ['tasks', 'show', 'nope', '--json']);
  expect({ code: usage.code, stdout: usage.stdout, error: JSON.parse(usage.stderr) }).toEqual({
    code: 2, stdout: '', error: { error: { kind: 'usage', message: 'task id "nope" is not a UUID', fix: expect.any(String), exit: 2 } },
  });
  const missing = await cli(procs, db, ['tasks', 'show', randomUUID(), '--json']);
  expect(JSON.parse(missing.stderr)).toMatchObject({ error: { kind: 'not_found', exit: 6 } });
  const refused = new URL(db.directUrl);
  refused.port = '1';
  const conn = await cli(procs, null, ['--json', 'status'], { url: refused.toString() });
  expect({ code: conn.code, error: JSON.parse(conn.stderr) }).toMatchObject({ code: 3, error: { error: { kind: 'connection', exit: 3 } } });
  expect(conn.stderr).not.toContain('ripresa:ripresa@');
});

test('warnings and the password file\'s problems go through the CLI\'s output: with --json, stderr is one JSON object', async ({ db, procs }) => {
  // CLI review 1, F3: node-postgres and its pgpass module wrote to stderr past the CLI's handler.
  const warningLines = (stderr: string) => stderr.split('\n').filter((l) => l.startsWith('ripresa: warning: '));
  const dir = mkdtempSync(join(tmpdir(), 'ripresa-cli-pgpass-'));
  try {
    await withLoginRoles(db, { watcher: ['observer'] }, async (urls, roles) => {
      const url = new URL(urls.watcher as string);
      url.password = '';
      const file = join(dir, 'pgpass');
      writeFileSync(file, `# the watcher\n127.0.0.1:${url.port}:${db.name}:${roles.watcher}:secret\n`, { mode: 0o600 });
      const run = (args: string[]) => cli(procs, null, args, { url: url.toString(), env: { PGPASSFILE: file } });
      // Private and readable: its password is used, and nothing is said.
      const used = await run(['status', '--json']);
      expect({ code: used.code, stderr: used.stderr }).toEqual({ code: 0, stderr: '' });

      chmodSync(file, 0o000);
      const unreadable = await run(['status', '--json']);
      const problem = `password file ${file} can't be read (EACCES), so its passwords aren't used`;
      expect({ code: unreadable.code, stdout: unreadable.stdout, stderr: JSON.parse(unreadable.stderr) }).toEqual({
        code: 3, stdout: '',
        stderr: { error: expect.objectContaining({ kind: 'connection', message: expect.stringContaining('authentication failed'), fix: expect.stringContaining(problem) }), warnings: [problem] },
      });

      chmodSync(file, 0o644);
      const open = await run(['status', '--json']);
      const tooOpen = `password file ${file} has group or world access (mode 0644), so its passwords aren't used`;
      expect({ code: open.code, stderr: JSON.parse(open.stderr) }).toEqual({
        code: 3, stderr: { error: expect.objectContaining({ kind: 'connection', fix: expect.stringContaining(`${tooOpen}: chmod 0600 ${file}`) }), warnings: [tooOpen] },
      });
      const text = await run(['status']);
      expect({ code: text.code, warnings: warningLines(text.stderr) }).toEqual({ code: 3, warnings: [`ripresa: warning: ${tooOpen}`] });
      expect(text.stderr).toMatch(/\nripresa: authentication failed[^\n]*\n {2}fix: [^\n]*chmod 0600/);
    });
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }

  // sslmode has libpq's meaning now (CLI Astra review 1, S1), read by the CLI, so node-postgres's
  // warning that it treats require as verify-full is gone. The test server may or may not have TLS:
  // require encrypts, or fails saying the server has none.
  const tls = new URL(db.directUrl);
  tls.searchParams.set('sslmode', 'require');
  const ssl = await cli(procs, null, ['status', '--json'], { url: tls.toString() });
  expect([0, 3]).toContain(ssl.code);
  if (ssl.code === 0) expect(ssl.stderr).toBe('');
  else expect(JSON.parse(ssl.stderr)).toEqual({ error: expect.objectContaining({ kind: 'connection', message: expect.stringContaining("doesn't support TLS, and sslmode=require (sslmode in --url) needs it") }) });
  const sslText = await cli(procs, null, ['status'], { url: tls.toString() });
  expect(warningLines(sslText.stderr)).toEqual([]);
  expect(sslText.stderr).not.toMatch(/\(node:\d+\)|SECURITY WARNING/);
});

test('with --json, a missing command is a usage error on stderr, and help is JSON', async ({ procs }) => {
  // CLI review 1, F5.
  const none = await cli(procs, null, ['--json'], { url: null });
  expect({ code: none.code, stdout: none.stdout, error: JSON.parse(none.stderr) }).toEqual({
    code: 2, stdout: '', error: { error: { kind: 'usage', message: 'no command given', fix: expect.stringContaining('ripresa help'), exit: 2 } },
  });
  const all = await cli(procs, null, ['help', '--json'], { url: null });
  const doc = JSON.parse(all.stdout) as { commands: Array<{ command: string }>; global_flags: Array<{ name: string }> };
  expect({ code: all.code, stderr: all.stderr, global: doc.global_flags.map((f) => f.name) }).toEqual({ code: 0, stderr: '', global: ['url', 'json', 'help'] });
  expect(doc.commands.map((c) => c.command)).toEqual(expect.arrayContaining(['doctor', 'status', 'tasks list', 'tasks show', 'schedules preview', 'migrate', 'version', 'help']));
  for (const argv of [['help', 'tasks', 'list', '--json'], ['tasks', 'list', '--help', '--json']]) {
    const one = await cli(procs, null, argv, { url: null });
    expect({ code: one.code, doc: JSON.parse(one.stdout) }, argv.join(' ')).toMatchObject({
      code: 0, doc: { command: { command: 'tasks list', usage: expect.stringMatching(/^ripresa tasks list /), flags: ['queue', 'state', 'task', 'parent', 'worker', 'error-type', 'version', 'enqueued-after', 'enqueued-before', 'limit', 'after'].map((name) => ({ name })) } },
    });
  }
  const group = JSON.parse((await cli(procs, null, ['tasks', '--help', '--json'], { url: null })).stdout) as { commands: Array<{ command: string }> };
  expect(group.commands.map((c) => c.command)).toEqual(['tasks list', 'tasks show', 'tasks find', 'tasks cancel', 'tasks resume', 'tasks rerun']);
});

test('a --url or RIPRESA_URL that isn\'t a postgres:// URL is refused before node-postgres reads it, and isn\'t shown: exit 2', async ({ db, procs }) => {
  // CLI review 1, F6: node-postgres read a keyword/value string as a database on host "base".
  const words = `host=127.0.0.1 port=${new URL(db.directUrl).port} user=ripresa password = hunter2 dbname=${db.name}`;
  const cases: Array<[CliOptions, string]> = [[{ url: words }, '--url'], [{ url: null, env: { RIPRESA_URL: words } }, 'RIPRESA_URL']];
  for (const [options, source] of cases) {
    const stderr = await fails(procs, null, ['status'], 2, new RegExp(`^ripresa: ${source} isn't a PostgreSQL URL: it must start with postgresql:// or postgres://`), options);
    expect(stderr).not.toMatch(/hunter2|at base:/);
  }
});

test('a setting in the URL\'s options that PostgreSQL refuses at connect is a usage error naming the options: exit 2', async ({ db, procs }) => {
  // CLI review 1, F7: 22023 at connect was exit 70, "this is unexpected".
  const cases: Array<[string, RegExp]> = [
    ['-c statement_timeout=bogus', /invalid value for parameter "statement_timeout"/],
    ['-c ripresanosuchsetting=1', /unrecognized configuration parameter "ripresanosuchsetting"/],
  ];
  for (const [option, message] of cases) {
    // %20 for the space: URLSearchParams would write '+', which libpq (and the CLI, B1) reads as a '+'.
    const url = `${db.directUrl}${db.directUrl.includes('?') ? '&' : '?'}options=${encodeURIComponent(option)}`;
    const stderr = await fails(procs, null, ['status'], 2, message, { url });
    expect(stderr).toMatch(/^ripresa: PostgreSQL refused a setting at \S+, database \S+, user \S+ \(settings from --url\): /);
    expect(stderr).toContain('fix: check the options parameter of the URL (options=-c name=value) and PGOPTIONS');
  }
});

/** A TCP proxy to the test server that cuts a connection, both ways, when its client sends `trigger`. */
async function cuttingProxy(directUrl: string, trigger: string): Promise<{ url: string; cuts(): number; close(): Promise<void> }> {
  const upstream = new URL(directUrl);
  const sockets = new Set<Socket>();
  let cuts = 0;
  const server = createServer((client) => {
    const pg = connect(Number(upstream.port), upstream.hostname);
    for (const s of [client, pg]) {
      sockets.add(s);
      s.on('error', () => undefined);
      s.on('close', () => sockets.delete(s));
    }
    let tail = Buffer.alloc(0);
    client.on('data', (chunk: Buffer) => {
      const seen = Buffer.concat([tail, chunk]);
      if (seen.includes(trigger)) {
        cuts += 1;
        client.destroy();
        pg.destroy();
        return;
      }
      tail = seen.subarray(Math.max(0, seen.length - trigger.length));
      pg.write(chunk);
    });
    client.on('end', () => pg.end());
    pg.pipe(client);
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const url = new URL(directUrl);
  url.port = String((server.address() as AddressInfo).port);
  return {
    url: url.toString(),
    cuts: () => cuts,
    async close() {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

test('a connection cut during a command says the connection was lost, not that the CLI can\'t connect', async ({ db, procs }) => {
  const [id] = (await enqueue(db, 'q', 'job', 1)) as [string];
  const proxy = await cuttingProxy(db.directUrl, 'ripresa_v1.cancel(');
  try {
    const text = await fails(procs, null, ['tasks', 'cancel', id], 3, /^ripresa: lost the connection to PostgreSQL at 127\.0\.0\.1:\d+, database \S+, user \S+ during the command: /, { url: proxy.url });
    expect(text).not.toContain('cannot connect');
    const json = await cli(procs, null, ['tasks', 'cancel', id, '--json'], { url: proxy.url });
    expect({ code: json.code, error: JSON.parse(json.stderr) }).toMatchObject({ code: 3, error: { error: { kind: 'connection', message: expect.stringMatching(/^lost the connection to PostgreSQL/) } } });
    expect(proxy.cuts()).toBe(2);
  } finally {
    await proxy.close();
  }
  // The call never reached the engine.
  expect((await db.one<{ state: string }>('select state from ripresa.tasks where id = $1', [id])).state).toBe('ready');
});

test('a reader that closes the pipe early stops the CLI quietly', async ({ db, procs }) => {
  await enqueue(db, 'q', 'job', 2000);
  const command = (await cliCommand()).map((a) => `'${a.replaceAll("'", "'\\''")}'`).join(' ');
  const proc = await procs.spawn('ripresa-pipe', ['bash', '-c', `set -o pipefail; ${command} tasks list --limit 1000 --url '${db.directUrl}' | head -n 2`]);
  const exit = await proc.waitForExit({ timeoutMs: 30_000 });
  await proc.settle(5_000);
  expect({ code: exit.code, lines: proc.output('out').split('\n').length, stack: stackTraceIn(proc.output()) }).toEqual({ code: 0, lines: 2, stack: null });
  expect(proc.output('err')).toBe('');
});
