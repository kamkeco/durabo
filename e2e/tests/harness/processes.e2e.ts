// The procs fixture: launching, watching and signalling process groups, and cleaning them up.

import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { SCRIPTS_DIR } from '../../support/paths.ts';
import { type ManagedProcess, Processes } from '../../support/processes.ts';
import { rejection, sleep, waitUntil } from '../../support/wait.ts';

const TICKER = join(SCRIPTS_DIR, 'ticker.ts');
const SPAWNER = join(SCRIPTS_DIR, 'spawner.ts');

function alive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

/** The pids of a ticker's children, once each is ticking (so its signal handlers are installed). */
async function childPids(proc: ManagedProcess, count: number): Promise<number[]> {
  const pids: number[] = [];
  let after = 0;
  while (pids.length < count) {
    const line = await proc.waitForLine(/^child (\d+)$/, { after });
    pids.push(Number(line.match[1]));
    after = line.seq + 1;
  }
  for (const pid of pids) await proc.waitForLine(new RegExp(`^tick \\d+ ${pid}$`));
  return pids;
}

test('a process streams its output, waits for readiness and keeps both streams', async ({ procs }) => {
  const ticker = await procs.node('ticker', TICKER, ['--interval', '20'], {
    ready: 'ready',
    env: { TICKER_GREETING: 'hello' },
  });
  expect(ticker.running).toBe(true);
  expect(ticker.output()).toContain(`pid ${ticker.pid}`);
  expect(ticker.output()).toContain('greeting hello');

  const sixth = await ticker.waitForLine(/^tick 6 (\d+)$/);
  expect(Number(sixth.match[1])).toBe(ticker.pid);
  expect(sixth.stream).toBe('out');
  await ticker.waitForLine(/^warn \d+ /);
  expect(ticker.output('err')).toMatch(/^warn 3 \d+$/m);
  expect(ticker.lines.some((line) => line.stream === 'err')).toBe(true);
  expect(ticker.output('out')).not.toContain('warn');

  // `after` waits for a line printed from now on, even when an older one matches.
  const cursor = ticker.cursor;
  const next = await ticker.waitForLine(/^tick /, { after: cursor });
  expect(next.seq).toBeGreaterThanOrEqual(cursor);
});

test('pause stops the whole process group and resume restarts it', async ({ procs }) => {
  const family = await procs.node('family', TICKER, ['--interval', '25', '--children', '1'], { ready: 'ready' });
  const [child] = (await childPids(family, 1)) as [number];
  await family.waitForLine(new RegExp(`^tick \\d+ ${child}$`));

  family.pause();
  expect(family.paused).toBe(true);
  await sleep(150); // what was written before the stop drains
  const frozen = family.cursor;
  await sleep(600);
  expect(family.cursor).toBe(frozen);
  const members = await family.members();
  expect(members.map((m) => m.pid).sort((a, b) => a - b)).toEqual([family.pid, child].sort((a, b) => a - b));
  expect(members.every((m) => m.state.startsWith('T'))).toBe(true);

  family.resume();
  await family.waitForLine(new RegExp(`^tick \\d+ ${family.pid}$`), { after: frozen });
  await family.waitForLine(new RegExp(`^tick \\d+ ${child}$`), { after: frozen });
});

test('terminate sends SIGTERM to the group and waits until it is gone', async ({ procs }) => {
  const family = await procs.node('family', TICKER, ['--children', '1'], { ready: 'ready' });
  const [child] = (await childPids(family, 1)) as [number];
  family.pause(); // a paused group still gets to handle SIGTERM: terminate sends SIGCONT too

  const result = await family.terminate({ timeoutMs: 5_000 });
  expect(result).toEqual({ code: 0, signal: null, forced: false });
  expect(family.output()).toContain(`terminating ${family.pid}`);
  expect(family.output()).toContain(`terminating ${child}`);
  expect(alive(child)).toBe(false);
  expect(family.gone).toBe(true);
});

test('terminate escalates to SIGKILL when the group ignores SIGTERM', async ({ procs }) => {
  const stubborn = await procs.node('stubborn', TICKER, ['--ignore-term', '--children', '1'], { ready: 'ready' });
  const [child] = (await childPids(stubborn, 1)) as [number];

  const result = await stubborn.terminate({ timeoutMs: 300 });
  expect(result).toEqual({ code: null, signal: 'SIGKILL', forced: true });
  expect(stubborn.output()).toContain(`ignoring SIGTERM ${child}`);
  expect(alive(child)).toBe(false);
});

test('kill takes down a paused process group, children included', async ({ procs }) => {
  const family = await procs.node('family', TICKER, ['--children', '2'], { ready: 'ready' });
  const children = await childPids(family, 2);
  family.pause();

  const status = await family.kill();
  expect(status).toEqual({ code: null, signal: 'SIGKILL' });
  for (const pid of [family.pid, ...children]) expect(alive(pid)).toBe(false);
  expect(family.status()).toBe('killed by SIGKILL');
  expect(family.signals.map((entry) => entry.split(' ')[1])).toEqual(['SIGSTOP', 'SIGKILL']);
});

test('a process that exits by itself reports its exit code', async ({ procs }) => {
  const short = await procs.node('short', TICKER, ['--exit-after', '100', '--code', '7'], { ready: 'ready' });
  expect(await short.waitForExit()).toEqual({ code: 7, signal: null });
  expect(short.running).toBe(false);
});

test('a process that dies before it is ready fails spawn with its output', async ({ procs }) => {
  const error = await rejection(procs.node('doomed', TICKER, ['--die-early'], { ready: 'ready' }));
  expect(error.message).toContain('doomed (pid');
  expect(error.message).toContain('ended without printing a line matching "ready"');
  expect(error.message).toContain('exited with code 3');
  expect(error.message).toContain('err| boom');
});

test('a readiness line that never comes times out and the process is killed, whatever it printed', async ({ procs }) => {
  // It starts late, as on a loaded host: nothing printed by the deadline, which changes nothing.
  const error = await rejection(
    procs.node('silent', TICKER, ['--no-ready', '--start-after', '700'], { ready: 'ready', readyTimeoutMs: 400 }),
  );
  expect(error.message).toContain('printed no line matching "ready" within 400 ms');
  expect(procs.get('silent').gone).toBe(true);
});

test('a line that never comes times out with the output kept so far', async ({ procs }) => {
  // No readiness line asked for: however late it starts, the tick awaited first is in the output.
  const quiet = await procs.node('quiet', TICKER, ['--no-ready', '--interval', '30', '--start-after', '700']);
  const tick = await quiet.waitForLine(/^tick \d+ /);
  const error = await rejection(quiet.waitForLine('ready', { timeoutMs: 400, after: tick.seq }));
  expect(error.message).toContain('printed no line matching "ready" within 400 ms; it is running');
  expect(error.message).toMatch(/out\| tick \d+ /);
  await quiet.kill();
  expect(quiet.gone).toBe(true);
});

test('a command that cannot start fails clearly', async ({ procs }) => {
  const error = await rejection(procs.spawn('ghost', ['/nonexistent/ripresa-command', '--flag']));
  expect(error.message).toContain('cannot start ghost (/nonexistent/ripresa-command --flag)');
  expect(error.message).toContain('ENOENT');
});

test('restarting under the same name keeps both processes apart', async ({ procs }) => {
  const first = await procs.node('worker', TICKER, [], { ready: 'ready' });
  await first.kill();
  const second = await procs.node('worker', TICKER, [], { ready: 'ready' });
  expect(second.name).toBe('worker#2');
  expect(procs.get('worker')).toBe(second);
  expect(procs.list()).toEqual([first, second]);
});

test('killAll, the teardown, leaves no process group behind', async () => {
  const local = new Processes();
  const family = await local.node('family', TICKER, ['--children', '2'], { ready: 'ready' });
  const children = await childPids(family, 2);
  const stubborn = await local.node('stubborn', TICKER, ['--ignore-term'], { ready: 'ready' });
  stubborn.pause();

  await local.killAll();
  for (const pid of [family.pid, stubborn.pid, ...children]) expect(alive(pid)).toBe(false);
  expect(local.list().every((p) => p.gone)).toBe(true);
});

test('the reaper kills process groups when the e2e worker that started them dies', async ({ procs }) => {
  const spawner = await procs.node('spawner', SPAWNER, [], { ready: /^family \d+ \d+$/ });
  const [, parent, child] = (await spawner.waitForLine(/^family (\d+) (\d+)$/)).match.map(Number) as [number, number, number];
  expect(alive(parent) && alive(child)).toBe(true);

  await spawner.kill(); // no teardown runs in the spawner: only its reaper can clean up
  await waitUntil(
    () => (!alive(parent) && !alive(child) ? true : undefined),
    `the reaper should have killed the family (pids ${parent}, ${child})`,
    { timeoutMs: 5_000 },
  );
});

let leftBehind: number[] = [];

test.describe('teardown', { serial: true }, () => {
  test('a test leaves a paused process group running', async ({ procs }) => {
    const family = await procs.node('family', TICKER, ['--children', '1'], { ready: 'ready' });
    const children = await childPids(family, 1);
    family.pause();
    leftBehind = [family.pid, ...children];
  });

  test('the next test finds it gone', async () => {
    expect(leftBehind).toHaveLength(2);
    for (const pid of leftBehind) expect(alive(pid)).toBe(false);
  });
});
