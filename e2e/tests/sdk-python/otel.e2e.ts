// OpenTelemetry in the Python SDK (docs/design/observability.md, 2.6; the tests of 2.9; E18's
// Done-when 1, its line 4 for spans, and E20's line 4 for spans). Every process runs
// e2e/workers/python/otel_trace.py with the tests' OpenTelemetry SDK (otel_export.py, a test dependency
// only), which writes each span it ends as one JSON line to the process's own file; the SDK under test
// sees opentelemetry-api alone.

import { randomBytes } from 'node:crypto';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import type { ManagedProcess } from '../../support/processes.ts';
import { attempts, enqueue, taskState } from './support.ts';

interface SpanLine {
  readonly name: string;
  readonly kind: string;
  readonly trace_id: string;
  readonly span_id: string;
  readonly parent_id: string | null;
  readonly links: Array<{ trace_id: string; span_id: string; attributes: Record<string, unknown> }>;
  readonly attributes: Record<string, unknown>;
  readonly events: Array<{ name: string; attributes: Record<string, unknown> }>;
  readonly status: { code: string; description: string | null };
  readonly scope: string | null;
  readonly schema_url: string | null;
  readonly pid: number;
}

const READY = /ripresa\.worker: worker \S+ started/;
const SCHEMA_URL = 'https://opentelemetry.io/schemas/1.45.0';
// 2.8's lists: every span name and attribute key the SDK may emit.
const SPAN_NAMES = [/^send( \S+)?$/, /^process \S+$/, /^step \S+$/, /^sleep \S+$/, /^receive( \S+)?$/, /^wait \S+$/, /^transaction \S+$/, /^message( \S+)?$/];
const ATTRIBUTE_KEYS = new Set([
  'messaging.system', 'messaging.destination.name', 'messaging.operation.type', 'messaging.operation.name',
  'messaging.message.id', 'messaging.batch.message_count', 'error.type', 'ripresa.error.code',
  'ripresa.task.id', 'ripresa.task.name', 'ripresa.task.version', 'ripresa.task.epoch', 'ripresa.task.run',
  'ripresa.task.failures', 'ripresa.worker.id', 'ripresa.attempt.outcome', 'ripresa.enqueue.outcome',
  'ripresa.enqueue.created', 'ripresa.enqueue.existing', 'ripresa.step.seq', 'ripresa.step.replayed',
  'ripresa.step.retry', 'ripresa.sleep.wake_at', 'ripresa.wait.topic', 'ripresa.wait.mode', 'ripresa.wait.children',
  'ripresa.wait.deadline_at', 'ripresa.wait.outcome', 'ripresa.transaction.isolation', 'ripresa.transaction.outcome',
]);

/** What otel_trace.py's enqueue prints: the task, and the producer's own span. */
interface Produced {
  readonly task_id: string;
  readonly trace_id: string;
  readonly span_id: string;
}

function last<T = Record<string, unknown>>(stdout: string): T {
  return JSON.parse(stdout.trim().split('\n').at(-1) ?? '{}') as T;
}

function lines(path: string): string[] {
  return existsSync(path) ? readFileSync(path, 'utf8').split('\n').filter((l) => l.trim() !== '') : [];
}

function spansOf(...paths: string[]): SpanLine[] {
  return paths.flatMap((p) => lines(p).map((l) => JSON.parse(l) as SpanLine));
}

/** Ripresa's spans only (the producer's own "producer" span is the test's). */
function ripresa(spans: SpanLine[]): SpanLine[] {
  return spans.filter((s) => s.scope === 'ripresa');
}

/** The checks every Ripresa span passes: 2.8's names and keys, the scope's schema URL, and B5's failure shape. */
function checkVocabulary(spans: SpanLine[]): void {
  for (const span of ripresa(spans)) {
    expect(SPAN_NAMES.some((re) => re.test(span.name)), span.name).toBe(true);
    expect(Object.keys(span.attributes).filter((k) => !ATTRIBUTE_KEYS.has(k)), span.name).toEqual([]);
    expect(span.schema_url).toBe(SCHEMA_URL);
    expect(span.attributes['messaging.system']).toBe('ripresa');
    expect(span.status.description ?? null, span.name).toBeNull();
    if (span.status.code === 'ERROR') {
      expect(typeof span.attributes['error.type'], span.name).toBe('string');
      expect(span.events, span.name).toEqual([{ name: 'exception', attributes: { 'exception.type': span.attributes['error.type'] } }]);
    } else {
      expect(span.events, span.name).toEqual([]);
    }
  }
}

function leaks(paths: string[], canary: string): string[] {
  return paths.flatMap(lines).filter((l) => l.includes(canary) || l.includes(canary.slice(7)));
}

test.describe('python sdk: OpenTelemetry (E18)', () => {
  let dir = '';
  test.beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), 'ripresa-otel-'));
  });
  test.afterEach(() => {
    rmSync(dir, { recursive: true, force: true });
  });
  const file = (name: string): string => join(dir, `${name}.jsonl`);

  test('a workflow with a retried step, a sleep and a child is one connected trace across a producer and three workers, its replays marked, with no value in any span', { timeout: 240_000 }, async ({ clock, db, python }) => {
    const CANARY = `CANARY-${randomBytes(8).toString('hex')}`;
    await clock.set('2030-01-01T00:00:00.000Z');
    await clock.followDatabase();
    const work = (name: string, queues: string): Promise<ManagedProcess> =>
      python.spawn('otel_trace.py', ['work', queues], { name, env: { SPANS: file(name) }, ready: READY });

    const w1 = await work('w1', 'otel');
    const produced = await python.run('otel_trace.py', ['enqueue', 'otel_flow', 'otel', CANARY], { name: 'producer', env: { SPANS: file('producer') } });
    expect(produced.code, produced.process.output()).toBe(0);
    const { task_id: id, trace_id: traceId, span_id: producerSpan } = last<Produced>(produced.stdout);
    // Attempt 1 fails in its step "flaky"; attempt 2 runs it and sleeps an hour.
    await expect.poll(async () => (await attempts(db, id)).filter((a) => a.outcome !== null).length, { timeout: 60_000 }).toBe(2);
    await expect.poll(() => taskState(db, id)).toBe('scheduled');
    expect((await w1.terminate({ timeoutMs: 30_000 })).forced).toBe(false);

    await clock.advance(3_601_000);
    const w2 = await work('w2', 'otel');
    const w3 = await work('w3', 'otel_child');
    await expect.poll(() => taskState(db, id), { timeout: 120_000 }).toBe('succeeded');
    for (const w of [w2, w3]) expect((await w.terminate({ timeoutMs: 30_000 })).forced).toBe(false);

    const paths = ['producer', 'w1', 'w2', 'w3'].map(file);
    const all = spansOf(...paths);
    const pids = Object.fromEntries(['producer', 'w1', 'w2', 'w3'].map((n) => [n, new Set(spansOf(file(n)).map((s) => s.pid))]));
    console.log(`connected trace: ${all.length} spans: ${all.map((s) => s.name).join(', ')}`);
    checkVocabulary(all);
    expect(new Set(all.map((s) => s.trace_id))).toEqual(new Set([traceId])); // one trace

    const childrenOf = (span: SpanLine): SpanLine[] => all.filter((s) => s.parent_id === span.span_id);
    const one = (spans: SpanLine[], name: string): SpanLine => {
      const found = spans.filter((s) => s.name === name);
      expect(found.map((s) => s.name), name).toEqual([name]);
      return found[0] as SpanLine;
    };
    // The producer's send span: a child of the caller's current span.
    const send = one(ripresa(spansOf(file('producer'))), 'send otel');
    expect(send).toMatchObject({ kind: 'PRODUCER', parent_id: producerSpan, links: [], status: { code: 'UNSET' } });
    expect(send.attributes).toEqual({
      'messaging.system': 'ripresa', 'messaging.destination.name': 'otel', 'messaging.operation.type': 'send',
      'messaging.operation.name': 'send', 'messaging.message.id': id, 'ripresa.task.id': id,
      'ripresa.task.name': 'otel_flow', 'ripresa.task.version': 1, 'ripresa.enqueue.outcome': 'created',
    });

    // Every attempt of the workflow is a child of it, across the worker processes, numbered by epoch.
    const processes = all.filter((s) => s.name === 'process otel').sort((a, b) => Number(a.attributes['ripresa.task.epoch']) - Number(b.attributes['ripresa.task.epoch']));
    expect(processes.length).toBeGreaterThanOrEqual(3);
    expect(processes.map((p) => p.attributes['ripresa.task.epoch'])).toEqual(processes.map((_, i) => i + 1));
    for (const p of processes) {
      expect(p).toMatchObject({ kind: 'CONSUMER', parent_id: send.span_id, links: [] });
      expect(p.attributes).toMatchObject({
        'messaging.operation.type': 'process', 'messaging.operation.name': 'process', 'messaging.message.id': id,
        'ripresa.task.id': id, 'ripresa.task.name': 'otel_flow', 'ripresa.task.version': 1, 'ripresa.task.run': 1,
        'messaging.destination.name': 'otel',
      });
      expect(typeof p.attributes['ripresa.worker.id']).toBe('string');
    }
    expect(processes.slice(0, 2).every((p) => pids.w1?.has(p.pid))).toBe(true);
    expect(processes.slice(2).every((p) => pids.w2?.has(p.pid))).toBe(true);
    expect(processes.map((p) => p.attributes['ripresa.attempt.outcome'])).toEqual(['failed', ...processes.slice(1, -1).map(() => 'suspended'), 'completed']);
    expect(processes.map((p) => p.attributes['ripresa.task.failures'])).toEqual([0, ...processes.slice(1).map(() => 1)]);

    // Attempt 1: step "a" runs; "flaky" fails, and so does the attempt: their types only.
    const [p1, p2, p3] = processes as [SpanLine, SpanLine, SpanLine];
    const replayed = (span: SpanLine): unknown => span.attributes['ripresa.step.replayed'];
    expect(replayed(one(childrenOf(p1), 'step a'))).toBe(false);
    const flaky1 = one(childrenOf(p1), 'step flaky');
    expect(flaky1).toMatchObject({ kind: 'INTERNAL', status: { code: 'ERROR' } });
    expect(flaky1.attributes).toMatchObject({ 'error.type': 'RuntimeError', 'ripresa.step.replayed': false, 'ripresa.step.retry': 1, 'ripresa.step.seq': 1 });
    expect(p1.status.code).toBe('ERROR');
    expect(p1.attributes['error.type']).toBe('RuntimeError');
    expect(p1.attributes['ripresa.error.code']).toBeUndefined();
    // Attempt 2 replays "a", runs "flaky" and the transaction, and sleeps.
    expect(replayed(one(childrenOf(p2), 'step a'))).toBe(true);
    expect(one(childrenOf(p2), 'step flaky')).toMatchObject({ status: { code: 'UNSET' }, attributes: { 'ripresa.step.replayed': false } });
    expect(one(childrenOf(p2), 'transaction record').attributes).toMatchObject({ 'ripresa.step.replayed': false, 'ripresa.transaction.isolation': 'read committed', 'ripresa.transaction.outcome': 'committed' });
    const nap = one(childrenOf(p2), 'sleep nap');
    expect(nap).toMatchObject({ kind: 'INTERNAL', status: { code: 'UNSET' } });
    expect(nap.attributes).toMatchObject({ 'ripresa.step.replayed': false, 'ripresa.step.seq': 3 });
    expect(String(nap.attributes['ripresa.sleep.wake_at'])).toMatch(/^2030-01-01T01:00:00/);
    expect(p2.status.code).toBe('UNSET');
    // Attempt 3 replays everything before the spawn, after the sleep; then spawns the child and waits.
    for (const name of ['step a', 'step flaky', 'transaction record', 'sleep nap']) expect(replayed(one(childrenOf(p3), name)), name).toBe(true);
    const spawn = one(childrenOf(p3), 'send otel_child');
    expect(spawn).toMatchObject({ kind: 'PRODUCER' });
    expect(spawn.attributes).toMatchObject({ 'messaging.destination.name': 'otel_child', 'ripresa.task.name': 'otel_child', 'ripresa.enqueue.outcome': 'created', 'messaging.operation.type': 'send' });
    expect(one(childrenOf(p3), 'wait children').attributes).toMatchObject({ 'ripresa.step.replayed': false, 'ripresa.wait.mode': 'all', 'ripresa.wait.children': 1 });
    // A replayed spawn enqueues nothing and makes no span: the child keeps pointing at the original one.
    expect(all.filter((s) => s.name === 'send otel_child')).toHaveLength(1);
    // The last attempt replays the wait and receives the child's note.
    const lastAttempt = processes.at(-1) as SpanLine;
    if (lastAttempt !== p3) expect(one(childrenOf(lastAttempt), 'wait children').attributes).toMatchObject({ 'ripresa.step.replayed': true, 'ripresa.wait.outcome': 'children' });
    expect(one(childrenOf(lastAttempt), 'receive inbox').attributes).toMatchObject({ 'ripresa.wait.topic': 'note', 'ripresa.wait.outcome': 'message' });

    // The child: its attempts are children of the spawn's send span, in the third worker.
    const childProcesses = all.filter((s) => s.name === 'process otel_child');
    expect(childProcesses.length).toBeGreaterThanOrEqual(1);
    for (const c of childProcesses) {
      expect(c).toMatchObject({ kind: 'CONSUMER', parent_id: spawn.span_id });
      expect(pids.w3?.has(c.pid)).toBe(true);
    }
    const childFirst = childProcesses[0] as SpanLine;
    // A receive named by its topic is named "receive" alone: the topic is an attribute, never a name.
    expect(one(childrenOf(childFirst), 'receive').attributes).toMatchObject({ 'ripresa.wait.topic': 'nothing', 'ripresa.wait.outcome': 'timeout', 'ripresa.step.replayed': false });
    expect(one(childrenOf(childFirst), 'message tell').attributes).toMatchObject({ 'ripresa.step.replayed': false, 'ripresa.step.seq': 1 });

    // No value anywhere: the canary was in every payload, value, result and message, and in the error.
    expect(leaks(paths, CANARY)).toEqual([]);

    // 2.6's SDK metrics, as the second worker's in-memory reader saw them.
    type Point = { attributes: Record<string, unknown>; unit: string; value?: number; count?: number };
    const metrics = last(w2.output('out')).metrics as Record<string, Point[]>;
    expect(Object.keys(metrics)).toEqual(expect.arrayContaining([
      'ripresa.client.operation.duration', 'ripresa.step.duration', 'ripresa.worker.slots.used',
      'ripresa.worker.slots.limit', 'ripresa.worker.ready', 'ripresa.tick.duration',
    ]));
    const operations = new Set(metrics['ripresa.client.operation.duration']?.map((p) => p.attributes['ripresa.operation']));
    for (const op of ['claim', 'complete', 'tick', 'spawn', 'wait_tasks']) expect(operations.has(op), op).toBe(true);
    expect(metrics['ripresa.client.operation.duration']?.every((p) => p.unit === 's' && (p.count ?? 0) > 0)).toBe(true);
    const steps = metrics['ripresa.step.duration'] ?? [];
    expect(steps.some((p) => p.attributes['ripresa.step.kind'] === 'step' && p.attributes['ripresa.step.outcome'] === 'replayed' && p.attributes['ripresa.task.name'] === 'otel_flow')).toBe(true);
    expect(steps.some((p) => p.attributes['ripresa.step.kind'] === 'sleep' && p.attributes['ripresa.step.outcome'] === 'replayed')).toBe(true);
    expect(steps.some((p) => p.attributes['ripresa.step.kind'] === 'wait')).toBe(true);
    expect(steps.every((p) => !('ripresa.step.name' in p.attributes))).toBe(true); // step names stay out of metrics
    expect(metrics['ripresa.worker.slots.used']).toEqual([expect.objectContaining({ value: 0, unit: '{slot}' })]);
    expect(metrics['ripresa.worker.slots.limit']).toEqual([expect.objectContaining({ value: 4, unit: '{slot}' })]);
    expect(metrics['ripresa.worker.ready']?.[0]?.attributes['ripresa.worker.id']).toEqual(expect.any(String));
    expect(metrics['ripresa.tick.duration']?.[0]?.count).toBeGreaterThan(0);
  });

  test('a run after continue-as-new and a task with an invalid traceparent start roots: the first linked to the run before', { timeout: 120_000 }, async ({ db, python }) => {
    const w = await python.spawn('otel_trace.py', ['work', 'otel_roots'], { name: 'roots', env: { SPANS: file('roots') }, ready: READY });
    const produced = await python.run('otel_trace.py', ['enqueue', 'otel_again', 'otel_roots', 'x'], { name: 'producer', env: { SPANS: file('producer') } });
    expect(produced.code, produced.process.output()).toBe(0);
    const { task_id: again, trace_id: traceId } = last<Produced>(produced.stdout);
    const invalid = await enqueue(db, 'otel_roots', 'otel_plain', {}, { headers: { traceparent: '00-not-a-trace-context-01', tracestate: 'a=b' } });
    for (const id of [again, invalid]) await expect.poll(() => taskState(db, id), { timeout: 60_000 }).toBe('succeeded');
    expect((await w.terminate({ timeoutMs: 30_000 })).forced).toBe(false);

    const all = spansOf(file('producer'), file('roots'));
    checkVocabulary(all);
    const send = ripresa(spansOf(file('producer'))).find((s) => s.name === 'send otel_roots') as SpanLine;
    const runs = all.filter((s) => s.name === 'process otel_roots' && s.attributes['ripresa.task.id'] === again);
    const byRun = (n: number): SpanLine[] => runs.filter((s) => s.attributes['ripresa.task.run'] === n);
    expect(byRun(1)).toHaveLength(1);
    expect(byRun(1)[0]).toMatchObject({ parent_id: send.span_id, trace_id: traceId, links: [], attributes: { 'ripresa.attempt.outcome': 'completed' } });
    expect(byRun(2)).toHaveLength(1);
    const second = byRun(2)[0] as SpanLine;
    expect(second.parent_id).toBeNull(); // a root, so one long-lived workflow doesn't grow one endless trace
    expect(second.trace_id).not.toBe(traceId);
    expect(second.links.map((l) => [l.trace_id, l.span_id])).toEqual([[traceId, send.span_id]]);
    const plain = all.filter((s) => s.name === 'process otel_roots' && s.attributes['ripresa.task.id'] === invalid);
    expect(plain).toHaveLength(1);
    expect(plain[0]).toMatchObject({ parent_id: null, links: [] }); // an invalid traceparent is ignored
  });

  test('no value in a span, whatever fails: a handler error, a database error quoting the canary, a validator refusing it; with and without debug_values', { timeout: 180_000 }, async ({ db, python }) => {
    const CANARY = `CANARY-${randomBytes(8).toString('hex')}`;
    await db.query('create table public.otel_unique (v text unique)');
    const paths: string[] = [];
    for (const debug of ['0', '1']) {
      const name = `fail-debug-${debug}`;
      paths.push(file(name));
      const w = await python.spawn('otel_trace.py', ['work', 'otel_fail'], { name, env: { SPANS: file(name), DEBUG_VALUES: debug }, ready: READY });
      const ids: Record<string, string> = {};
      for (const task of ['otel_raise', 'otel_dberror', 'otel_invalid']) ids[task] = await enqueue(db, 'otel_fail', task, { secret: CANARY }, { max_attempts: 1 });
      await expect.poll(() => taskState(db, ids.otel_raise as string), { timeout: 60_000 }).toBe('failed');
      await expect.poll(() => taskState(db, ids.otel_dberror as string), { timeout: 60_000 }).toBe('failed');
      await expect.poll(() => taskState(db, ids.otel_invalid as string), { timeout: 60_000 }).toBe('quarantined');
      expect((await w.terminate({ timeoutMs: 30_000 })).forced).toBe(false);

      const spans = spansOf(file(name));
      checkVocabulary(spans);
      const attempt = (task: string): SpanLine => spans.find((s) => s.name === 'process otel_fail' && s.attributes['ripresa.task.id'] === ids[task]) as SpanLine;
      expect(attempt('otel_raise')).toMatchObject({ status: { code: 'ERROR' }, attributes: { 'error.type': 'ValueError', 'ripresa.attempt.outcome': 'failed' } });
      expect(attempt('otel_raise').attributes['ripresa.error.code']).toBeUndefined();
      const tx = spans.find((s) => s.name === 'transaction twice' && s.parent_id === attempt('otel_dberror').span_id) as SpanLine;
      // A database error reaches the handler as a StepError with its SQLSTATE, on the first run as on replay.
      expect(tx).toMatchObject({ status: { code: 'ERROR' }, attributes: { 'error.type': 'StepError', 'ripresa.error.code': '23505', 'ripresa.transaction.outcome': 'rolled_back' } });
      expect(attempt('otel_dberror')).toMatchObject({ status: { code: 'ERROR' }, attributes: { 'error.type': 'StepError', 'ripresa.error.code': '23505' } });
      expect(attempt('otel_invalid')).toMatchObject({ status: { code: 'ERROR' }, attributes: { 'error.type': 'Quarantined', 'ripresa.error.code': 'undecodable_checkpoint', 'ripresa.attempt.outcome': 'quarantined' } });
    }
    expect(leaks(paths, CANARY)).toEqual([]);
  });

  test('trace headers near the limit: dropped whole, tracestate first, never cut, with a warning and a count; the caller\'s headers untouched', { timeout: 120_000 }, async ({ db, python }) => {
    const done = await python.run('otel_trace.py', ['headers', 'otel_hdr'], { name: 'headers', env: { SPANS: file('headers') } });
    expect(done.code, done.process.output()).toBe(0);
    const out = last(done.stdout) as { cases: Record<string, unknown>; warnings: string[]; dropped: Array<{ attributes: Record<string, string>; value: number }> };
    const cases = out.cases as Record<string, string>;
    const headers = async (id: string): Promise<{ h: Record<string, string>; size: number }> =>
      db.one('select headers as h, octet_length(headers::text) as size from ripresa.tasks where id = $1', [id]);
    const STATE = `vendor=${'v'.repeat(193)}`;
    const both = await headers(cases.both as string);
    expect(Object.keys(both.h).sort()).toEqual(['traceparent', 'tracestate', 'x-fill']);
    expect(both.h.tracestate).toBe(STATE);
    expect(both.size).toBe(16_384); // the limit exactly, measured as the engine does
    const parentOnly = await headers(cases.parent_only as string);
    expect(Object.keys(parentOnly.h).sort()).toEqual(['traceparent', 'x-fill']);
    expect(parentOnly.size).toBe(16_384);
    const neither = await headers(cases.neither as string);
    expect(Object.keys(neither.h)).toEqual(['x-fill']);
    for (const c of [both, parentOnly, neither]) expect(c.h.traceparent ?? '').toMatch(/^(00-0af7651916cd43dd8448eb211c80319c-[0-9a-f]{16}-0[13])?$/);
    expect((await headers(cases.own_parent as string)).h).toEqual({ traceparent: '00-11111111111111111111111111111111-2222222222222222-01', 'x-mine': 'kept' });
    const none = await headers(cases.none as string);
    expect(none.h.tracestate).toBe(STATE);
    expect(none.h.traceparent).toMatch(/^00-0af7651916cd43dd8448eb211c80319c-[0-9a-f]{16}-0[13]$/); // sampled (and random, as the SDK sets it)
    expect((await headers(cases.noop as string)).h).toEqual({}); // an invalid current context injects nothing
    expect(out.cases.over).toEqual({ field: 'headers' }); // over the limit on its own: refused, as today

    expect(out.warnings).toHaveLength(2);
    expect(out.warnings[0]).toMatch(/task 'otel_plain' on queue 'otel_hdr'.*dropped tracestate$/);
    expect(out.warnings[1]).toMatch(/dropped tracestate and traceparent$/);
    const dropped = Object.fromEntries(out.dropped.map((p) => [p.attributes['ripresa.header'], p.value]));
    expect(dropped).toEqual({ tracestate: 2, traceparent: 1 });

    // Each send span's context is what its task carries; outside any span, the send span is a root.
    const spans = ripresa(spansOf(file('headers')));
    checkVocabulary(spans);
    const sendFor = (id: string): SpanLine => spans.find((s) => s.attributes['ripresa.task.id'] === id) as SpanLine;
    expect(none.h.traceparent?.slice(0, 52)).toBe(`00-${sendFor(cases.none as string).trace_id}-${sendFor(cases.none as string).span_id}`);
    const outside = await headers(cases.outside as string);
    expect(sendFor(cases.outside as string).parent_id).toBeNull();
    expect(Object.keys(outside.h)).toEqual(['traceparent']);
    expect(outside.h.traceparent).toMatch(new RegExp(`^00-${sendFor(cases.outside as string).trace_id}-${sendFor(cases.outside as string).span_id}-0[13]$`));
    // A batch of two queues: one send span, without a destination or a task id; both tasks carry it.
    const batch = spans.filter((s) => s.name === 'send');
    expect(batch).toHaveLength(1);
    expect(batch[0]?.attributes).toEqual({
      'messaging.system': 'ripresa', 'messaging.operation.type': 'send', 'messaging.operation.name': 'send',
      'messaging.batch.message_count': 2, 'ripresa.task.name': 'otel_plain', 'ripresa.task.version': 1,
      'ripresa.enqueue.created': 2, 'ripresa.enqueue.existing': 0,
    });
    for (const id of cases.batch as unknown as string[]) expect((await headers(id)).h.traceparent).toContain(`-${batch[0]?.span_id}-`);
  });

  test('without the package, the SDK imports and calls nothing of OpenTelemetry, and works', { timeout: 120_000 }, async ({ python }) => {
    const done = await python.run('otel_trace.py', ['noext', 'otel_noext'], { name: 'noext' });
    expect(done.code, done.process.output()).toBe(0);
    const out = last(done.stdout) as { enabled: boolean; tries: [number, number]; loaded: string[]; result: unknown };
    expect(out.enabled).toBe(false);
    expect(out.loaded).toEqual([]);
    expect(out.tries[0]).toBeGreaterThanOrEqual(1); // the one check, at import
    expect(out.tries[1]).toBe(out.tries[0]); // and none since, through an enqueue and an attempt
    expect(out.result).toEqual({ plain: true });
  });
});
