# ADR 0012 · Observability: transitions counted in an insert-only table, a one-statement scrape, explain over task_detail, OpenTelemetry from the SDK

**Status:** proposed (E18): the design passed GPT-6 Astra's focused review of round 4 on 2026-11-06, and is accepted once its build rounds merge · **Date:** 2026-11-02 · **Epic:** E18 · **Design:** [telemetry](../.ael/telemetry.k) and [catalog](../.ael/catalog.k) · **Contract:** "Observability (E18)" (draft)

## Context

E18 makes every workflow visible without scanning the backlog: metrics maintained incrementally, a
scrape under 5 ms with 1M pending and 10M finished tasks, `ripresa_v1.explain(task)`, OpenTelemetry
traces that join a producer's trace, structured logs and a demand metric for autoscalers. Ripresa
1.0 ships the engine, the Python SDK and the CLI; the TypeScript SDK follows in 1.1 with the same
names. Absurd aggregates every queue on each scrape and has no tracing; pgtask counted its backlog
on every heartbeat (199 ms at 100k pending). Today the operator reads count to a cap (10,000 index
entries), and `task_detail` gathers a task's causes for the CLI to interpret.

Counting in the transition's own transaction is the only way to be exact at every isolation level
without scanning, but a counter row that every transition of a queue updates serializes them: on
the shared machine, 32 claimers spent 91–95% of their time waiting on such rows, and a producer in a
REPEATABLE READ transaction failed with `40001` whenever another enqueue into its queue committed
first.

## Decision

- **Count transitions, not states, in an insert-only table.** An `AFTER ... FOR EACH ROW` trigger on
  `ripresa.tasks` writes one row to `ripresa.metric_deltas` per transition (an insert, an update of
  `state` or the routing key, the delete of a live task): routing key, from and to state, the
  operation, a cause from a fixed vocabulary, and a latency (schedule-to-start on a claim, the
  attempt's duration on its end). A `tick` job, `metrics` (lock 80, last), folds them into
  per-queue transitions, per-routing-key gauges and per-queue histograms. Gauges are what entered a
  state less what left it.
- **Each transition carries its provenance in its own row version.** Every writer changes a task's
  state in one `UPDATE` that also writes `tasks.entered_by` (the ended attempt's outcome, as
  `attempts.outcome` records it, or the operation) and `tasks.entered_at` (its time, which replaces
  the decided `claimed_at`), with the failures, error, run and routing key it changes. So a retry,
  a zero-delay sleep and a release are told apart, a routing-key move or a repair is never an
  enqueue, and the attempt's duration needs no read of `attempts`.
- **The writer decides nothing**, so it never waits and meets no write conflict; its row commits or
  rolls back with the transition.
- **The fold works in rounds and publishes consistent cuts.** A round seals a snapshot, folds exactly
  the deltas visible in it (by the top-level transaction id each delta records) over as many
  batches as it takes into one live cumulative pending row per key, applies those into cut rows of
  its generation, each written once, and publishes the generation, every batch within `tick`'s 500
  rows however hot a key. A late commit goes to the next round. The folding transaction counts
  among those in flight, since a tick's earlier jobs write tasks: its own deltas wait for a round
  that sees it committed, and the low-water mark never passes them before.
- **One scrape, `ripresa_v1.metrics(p_queue, p_histograms, p_fresh)`**, one row per sample,
  VOLATILE PL/pgSQL with a cached generic plan and the operator reads' planner settings, at READ
  COMMITTED only, as every E18 read: REPEATABLE READ and SERIALIZABLE, and so an imported snapshot,
  get `25000` before anything is read. By default it reads the published cut alone, one index entry
  per queue and routing key whatever other sessions pin, and no delta; `p_fresh` adds the open round and the deltas from a low-water mark within a
  physical bound of 20,000 index entries, and says it can't answer past it. E11 gets the same
  exact-now read per routing key. **`ripresa_v1.demand(p_queue)`** gives an autoscaler ready plus
  running plus due work, falling back to capped index counts when the cut is stale, each field
  with its own time; due work its global due-order walks can't rule out past their cap is reported
  unknown, never an exact 0, and the KEDA example wakes one worker on it.
  **`ripresa_v1.recount_metrics(p_queue)`** repairs drift at READ COMMITTED: its first statement
  writes a per-queue witness row, which a concurrent repair waits on, and its second inserts
  corrections computed from one later snapshot against everything the counts hold in it.
- **`ripresa_v1.explain(p_task_id)`** classifies a task by a reason code per state and cause, with
  its facts and what happens next, from `task_detail`'s reads plus four bounded probes; it holds no
  values.
- **The engine computes schedule-to-start and attempt duration; the SDK computes claim latency and
  step durations.** The Python SDK emits spans and metrics through `opentelemetry-api` only, an
  optional extra; it propagates W3C `traceparent` and `tracestate` in task headers, follows the
  messaging conventions of a pinned semantic-conventions release (at least 1.27.0) for enqueue and
  processing, marks replayed steps, and puts no value in any span: a failure records the
  exception's type and a Ripresa error's code, never its message or traceback, and `debug_values`
  never applies to spans. Its log records carry the task, the epoch, the worker and, under a span,
  the trace and span ids; their redaction is unchanged.
- **Every metric, label, span, attribute, log attribute and explain reason is a 1.0 name** under the
  versioning policy, with closed vocabularies that a minor release may extend and histogram buckets
  fixed for 1.x.

## Consequences

- Each transition costs one insert: +4 buffers on an enqueue, +6 on a claim, a release or a sleep;
  a completion, a failure and a quarantine cost 5 to 7 fewer than today, since their two updates of
  the task become one (remeasured in round 2 and by Astra; today's count varies by two between runs). No worker call waits on anything new.
- Every writer of a task's state, now and in later epics, sets `entered_by` and `entered_at` in the
  update that changes it; one that forgets is counted with outcome `unknown`, which the tests
  refuse.
- The default scrape's counts lag by about a round (a second while workers call `tick`). E18's
  reads refuse REPEATABLE READ and SERIALIZABLE, so no reader's snapshot is older than its own
  statement; a horizon another session pins costs them its dead versions, as it costs any read,
  never more than one live index entry per queue and routing key. When
  nothing calls `tick`, the default counts grow old (their age says so), an exact-now read says it
  can't answer once 20,000 deltas wait, as it does while a write transaction of the database older
  than those deltas runs, and the demand read falls back to counting.
- Each delta records its writer's top-level transaction id (8 bytes), and each round reads this
  database's running transactions once, as E11's barrier reads them, adding its own. The low-water
  mark moves at most once per tick transaction that wrote before the job ran.
- Finished counts are monotonic totals: retention and `purge` delete without touching a counter.
- E11's version inventory can read exact per-version gauges for every live state but "sleeping".
- Counts drift only if a transition bypasses the trigger (owner or superuser actions); the repair is
  explicit and costs the queue's live tasks.
- E17's layout (ADR 0010), once finished tasks move out of `ripresa.tasks`, must keep a final
  transition counted as one: the move sets the final state before it deletes the row (the delete of
  a final task isn't counted), or the history tables carry the trigger.
- Links between a task's attempts need an engine change (protocol 2), proposed for 1.1; in 1.0 the
  attempts are siblings under the producer's span, one connected trace.

## Alternatives

- A counter row per (queue, state), or sharded N ways, updated in place: waits and `40001`
  (measured), and one write per shape the readers want.
- Adaptive shards (a row the writer can lock at once, or a new one, as flow control's admission count
  does): no waits and bounded rows without `tick`, but +8 to +9 buffers a transition, `40001` at
  REPEATABLE READ unless it inserts there, a miss when it updates by `ctid`, and a probe that walks
  the versions a long transaction keeps. The recorded alternative if the scrape must stay exact
  without `tick`.
- No counters, bounded probes only: can't count 1M ready tasks in 5 ms; kept for the oldest ready
  task's age and the demand read's fallback.
- Latencies only in the SDK: invisible without its exporter and blind to attempts whose worker died.
