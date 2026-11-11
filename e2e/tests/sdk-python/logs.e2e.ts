// Structured logs (docs/design/observability.md, 2.7; S1): every record of a Ripresa logger carries the
// current span's ids as OpenTelemetry's logging instrumentation names them, set by a filter on each
// emitting logger (a filter on `ripresa` alone never sees its children's records), never overriding
// what a record factory set (a hand-written one with values of its own, and OpenTelemetry's real
// logging instrumentation, opentelemetry-instrumentation-logging); an attempt's records carry its
// task's ids and routing key, a worker's its id; enable_logging(json=True) writes one JSON object a
// line. e2e/workers/python/otel_logs.py.

import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';

type LogRecord = Record<string, unknown> & { logger: string; message: string };

test.describe('python sdk: structured logs (E18)', () => {
  test('records carry the span ids on every emitting logger, keep a record factory\'s (OpenTelemetry\'s logging instrumentation\'s too), and carry the attempt\'s and the worker\'s ids; JSON lines on request', { timeout: 120_000 }, async ({ python }) => {
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-logs-'));
    try {
      const done = await python.run('otel_logs.py', ['otel_logs'], { name: 'logs', env: { SPANS: join(dir, 'spans.jsonl') } });
      expect(done.code, done.process.output()).toBe(0);
      const out = JSON.parse(done.stdout.trim().split('\n').at(-1) ?? '{}') as {
        span: { trace_id: string; span_id: string }; json_span: { trace_id: string; span_id: string };
        instrumented_span: { trace_id: string; span_id: string };
        worker_id: string; task_id: string; records: LogRecord[];
      };
      const withMessage = (m: string): LogRecord[] => out.records.filter((r) => r.message === m);

      const inSpan = withMessage('in a span');
      expect(inSpan.map((r) => r.logger)).toEqual(['ripresa', 'ripresa.worker', 'ripresa.client', 'ripresa.listener', 'ripresa.migrate']);
      for (const r of inSpan) expect(r).toMatchObject({ otelTraceID: out.span.trace_id, otelSpanID: out.span.span_id, otelTraceSampled: true });
      // A valid context that isn't recording still gives its ids, unsampled; none gives "0".
      expect(withMessage('not recording')[0]).toMatchObject({ otelTraceID: '11111111111111111111111111111111', otelSpanID: '2222222222222222', otelTraceSampled: false });
      expect(withMessage('no span')[0]).toMatchObject({ otelTraceID: '0', otelSpanID: '0', otelTraceSampled: false });
      // The record factory's values are kept (and logging raised no KeyError).
      expect(withMessage('factory')[0]).toMatchObject({ otelTraceID: 'f'.repeat(32), otelSpanID: 'e'.repeat(16), otelTraceSampled: true });
      expect(withMessage('factory')[0]?.otelServiceName).toBeUndefined();
      // Under OpenTelemetry's logging instrumentation: its factory ran (otelServiceName, which the
      // SDK never sets), its ids are the span's, and logging raised no KeyError.
      expect(withMessage('instrumented')[0]).toMatchObject({
        logger: 'ripresa.client', otelTraceID: out.instrumented_span.trace_id, otelSpanID: out.instrumented_span.span_id,
        otelTraceSampled: true, otelServiceName: 'unknown_service:python',
      });

      // An attempt's records: its task's ids and routing key, the worker's id, its process span's ids.
      const spans = readFileSync(join(dir, 'spans.jsonl'), 'utf8').split('\n').filter((l) => l !== '').map((l) => JSON.parse(l) as { name: string; trace_id: string; span_id: string; attributes: Record<string, unknown> });
      const attempt = spans.find((s) => s.name === 'process otel_logs' && s.attributes['ripresa.task.id'] === out.task_id);
      expect(attempt).toBeDefined();
      const succeeded = out.records.find((r) => r.message.startsWith(`task ${out.task_id} (otel_logged) succeeded`));
      expect(succeeded).toMatchObject({
        logger: 'ripresa.worker', ripresa_task_id: out.task_id, ripresa_epoch: 1, ripresa_queue: 'otel_logs',
        ripresa_task: 'otel_logged', ripresa_version: 1, ripresa_worker_id: out.worker_id,
        otelTraceID: attempt?.trace_id, otelSpanID: attempt?.span_id, otelTraceSampled: true,
        otelServiceName: 'unknown_service:python',
      });
      // The worker's own records: its id, no task's.
      const started = out.records.find((r) => r.message.startsWith(`worker ${out.worker_id} started`));
      expect(started).toMatchObject({ logger: 'ripresa.worker', ripresa_worker_id: out.worker_id, otelTraceID: '0' });
      expect(started?.ripresa_task_id).toBeUndefined();
      // Records outside a worker carry no worker id.
      expect(withMessage('no span')[0]?.ripresa_worker_id).toBeUndefined();

      // enable_logging(json=True): one JSON object a line on stderr.
      const json = done.process.output('err').split('\n').filter((l) => l.startsWith('{')).map((l) => JSON.parse(l) as LogRecord);
      expect(json.find((r) => r.message === 'as JSON')).toMatchObject({ level: 'WARNING', logger: 'ripresa.client', otelTraceID: out.json_span.trace_id, otelSpanID: out.json_span.span_id, otelTraceSampled: true });
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
