// E20's canary test for the Python SDK (E20, "Done when": "a workload with a canary value in every
// payload, and finds it in no notification, log line or span"; Python round 13, Part 3 item 6). The
// workload of e2e/workers/python/secret_values.py, without encryption, carries a canary in every
// payload, step and transaction value, result and message: a step, a transactional step, a failed
// attempt and its retry, a sleep, a child, sends and receives, continue-as-new, and a schedule's
// occurrences. The canary is then in no notification, in no line any process logs, at any level
// from DEBUG up with debug_values off, and in no body of the worker's health endpoints.
// Spans (E18, E20's line 4): every process exports every span it ends through the tests'
// OpenTelemetry SDK (e2e/workers/python/otel_export.py, one JSON line each), and the canary is in no
// span name, attribute, event, link or status either.

import { randomBytes } from 'node:crypto';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import type { ManagedProcess } from '../../support/processes.ts';
import { ALL_WAKE_CHANNELS, Listener, resultChannel } from '../notify/helpers.ts';
import { taskState } from './support.ts';
import { REPO_ROOT } from "../../fixtures/db.ts";

function last(stdout: string): Record<string, unknown> {
  return JSON.parse(stdout.trim().split('\n').at(-1) ?? '{}') as Record<string, unknown>;
}

test.describe('python sdk: the canary (E20)', () => {
  test('a canary in every payload, value, result and message reaches no notification, no log line at any level and no health body', { timeout: 180_000 }, async ({ db, python }) => {
    const CANARY = `CANARY-${randomBytes(8).toString('hex')}`;
    const env = { LOG_LEVEL: 'DEBUG' };
    const processes: ManagedProcess[] = [];
    const dir = mkdtempSync(join(tmpdir(), 'durabo-canary-'));
    const spanFiles: string[] = [];
    const spans = (): string => {
      spanFiles.push(join(dir, `${spanFiles.length}.jsonl`));
      return spanFiles.at(-1) as string;
    };
    const run = async (...args: string[]): Promise<Record<string, unknown>> => {
      const done = await python.run('secret_values.py', ['-', '-', ...args], { name: `canary-${args[0] ?? ''}`, env: { ...env, SPANS: spans() }, timeoutMs: 90_000 });
      expect(done.code, done.process.output()).toBe(0);
      processes.push(done.process);
      return last(done.stdout);
    };
    // Every wake channel, without arming: the worker's listener arms its own shard, and its
    // notifications reach this session too.
    const listener = await Listener.open(db, ALL_WAKE_CHANNELS, { arm: false });
    const flow = String((await run('enqueue', 'enc', 'enc_flow', CANARY)).task_id);
    const again = String((await run('enqueue', 'enc', 'enc_again', CANARY)).task_id);
    // Result notifications are opt-in. Listen and watch before the worker can finish either task,
    // even if it processes both without ever arming a wake channel.
    const resultChannels = await Promise.all([flow, again].map((id) => resultChannel(db, id)));
    await listener.listen(resultChannels);
    for (const id of [flow, again]) await db.query('select durabo_v1.watch_result($1)', [id]);

    const worker = await python.spawn('secret_values.py', ['-', '-', 'work', 'enc'], {
      name: 'canary-worker',
      env: { ...env, HEALTH: '1', MARKER: CANARY, SPANS: spans() }, // and enc_every's occurrences, every second, carry it too
      ready: /durabo\.worker: worker \S+ started/,
    });
    processes.push(worker);

    for (const id of [flow, again]) await expect.poll(() => taskState(db, id), { timeout: 90_000 }).toBe('succeeded');
    await expect.poll(async () => (await db.query("select 1 from durabo_test.tasks where task = 'enc_tick' and state = 'succeeded'")).length, { timeout: 30_000 }).toBeGreaterThan(0);
    await expect.poll(() => worker.output('out').split('\n').filter((l) => l.startsWith('health: ')).length, { timeout: 30_000 }).toBeGreaterThan(10);

    // The workload carried it: in the values the database stores, and in what the producer reads.
    expect((await run('result', flow)).value).toMatchObject({ secret: CANARY, step: { step: CANARY }, tx: { tx: CANARY }, child: { child: CANARY }, note: { secret: CANARY }, hello: { secret: CANARY } });
    const stored = await db.one<{ n: number }>("select count(*)::int as n from durabo_test.tasks where strpos(payload::text, $1) > 0 and strpos(result::text, $1) > 0", [CANARY]);
    expect(stored.n).toBeGreaterThanOrEqual(4); // enc_flow, enc_child, enc_again, enc_tick
    const failed = await db.one<{ failures: number }>('select failures from durabo_test.tasks where id = $1', [flow]);
    expect(failed.failures).toBe(1); // the retry ran

    const notes = await listener.drain(db);
    expect((await worker.terminate({ timeoutMs: 30_000 })).forced).toBe(false); // its shutdown's lines too
    const health = worker.output('out').split('\n').filter((l) => l.startsWith('health: '));
    // Logs: every process's stderr, where logging writes; stdout holds each script's own answer (the
    // result script prints the value it read) and the health bodies, checked apart.
    const logs = processes.flatMap((p) => p.output('err').split('\n')).filter((l) => l.trim() !== '');
    console.log(`canary workload: ${notes.length} notifications, ${logs.length} log lines, ${health.length} health bodies`);
    expect(notes.map((n) => n.channel)).toEqual(expect.arrayContaining(resultChannels));
    expect(logs.filter((l) => / DEBUG /.test(l)).length).toBeGreaterThan(10); // DEBUG was on
    expect(logs.some((l) => /enc_flow.*failed|first attempt fails/.test(l))).toBe(true); // the failure was logged
    expect(health.some((l) => l.startsWith('health: /readyz {'))).toBe(true);
    const spanLines = spanFiles.flatMap((f) => (existsSync(f) ? readFileSync(f, 'utf8').split('\n') : [])).filter((l) => l.trim() !== '');
    rmSync(dir, { recursive: true, force: true });
    console.log(`canary spans: ${spanLines.length}`);
    const spanNames = new Set(spanLines.map((l) => (JSON.parse(l) as { name: string }).name));
    for (const name of ['send enc', 'process enc', 'step remember', 'transaction record', 'sleep sleep', 'send enc', 'wait wait', 'receive', 'message']) expect(spanNames.has(name), name).toBe(true);
    // S10: every span the workload ends is named, and keyed, as the stable inventory lists them
    // (docs/stable/observability.md, from .ael/catalog.k): nothing emitted that 1.x doesn't promise.
    const inventory = readFileSync(join(REPO_ROOT, 'docs', 'stable', 'observability.md'), 'utf8');
    const listed = (label: string) => new Set([...(new RegExp(`^${label}: (.*)$`, 'm').exec(inventory)?.[1] ?? '').matchAll(/`([^`]+)`/g)].map((m) => m[1] as string));
    const words = new Set([...listed('Span names')].map((n) => n.split(' ')[0]));
    const keys = listed('Attribute keys');
    const ours = spanLines.map((l) => JSON.parse(l) as { name: string; scope: string; attributes: Record<string, unknown>; events: Array<{ attributes: Record<string, unknown> }> }).filter((s) => s.scope === 'durabo');
    expect(ours.length).toBeGreaterThan(0);
    expect({
      names: [...new Set(ours.map((s) => s.name.split(' ')[0]))].filter((w) => !words.has(w)),
      keys: [...new Set(ours.flatMap((s) => [...Object.keys(s.attributes), ...s.events.flatMap((e) => Object.keys(e.attributes))]))].filter((k) => !keys.has(k)),
    }).toEqual({ names: [], keys: [] });
    const leaks = [
      ...notes.map((n) => `notification ${JSON.stringify(n)}`),
      ...logs.map((l) => `log ${l}`),
      ...health.map((l) => `health ${l}`),
      ...spanLines.map((l) => `span ${l}`),
    ].filter((text) => text.includes(CANARY) || text.includes(CANARY.slice(7)));
    expect(leaks).toEqual([]);
  });
});
