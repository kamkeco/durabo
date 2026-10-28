// The invariants of docs/spec/invariants.md that a SQL query can check on one snapshot, written for
// the workbench's `invariants` fixture (branch ws/workbench, e2e/support/invariants.ts). This file
// is a drop-in replacement for e2e/support/invariant-catalog.ts once the engine and the
// specification are merged: copy it there unchanged.
//
// Each query returns the violating rows, so no rows means the invariant holds. Table and column
// names are the engine's (ws/engine-core 93add9e, sql/ripresa/050_tables.sql). Left out on purpose:
//   - checks that need the workbench's own records (I2 immutability, I6, I1's call log);
//   - checks that compare with the checking session's clock (a `ready` task's run_at), which give
//     false alarms when the scenario runs on virtual time (ripresa.fake_now) and the checker doesn't;
//   - I7, whose tables E09 hasn't designed yet.
// I2r and I3 are E06's, provisional: written against ws/waits (27478fd), skipped (requires) on an
// engine without its tables. Columns that only a later engine has (written_by, reset_epoch) are
// read through to_jsonb, so every query also runs on the core engine.
// Timestamp comparisons (I2, I4) compare ripresa.fence_now() samples taken under each task's row
// lock, so they hold on a database clock that doesn't run backwards, with every session of a
// scenario on the same clock; a backward jump can make them report rows that were written correctly.
//
// Keep this file and the SQL in docs/spec/invariants.md in step: the ids and queries are the same.

import type { Invariant } from './invariants.ts';

const spec = 'docs/spec/invariants.md';

export const INVARIANTS: readonly Invariant[] = [
  {
    id: 'I1',
    title: "at most one running attempt per task, at the task's epoch, exactly while the task runs",
    violations: [
      `SELECT task_id, count(*) AS running_attempts
         FROM ripresa.attempts
        WHERE outcome = 'running'
        GROUP BY task_id
       HAVING count(*) > 1`,
      `SELECT coalesce(t.id, a.task_id) AS task_id, t.state, t.epoch, a.epoch AS attempt_epoch
         FROM ripresa.tasks t
         FULL JOIN (SELECT * FROM ripresa.attempts WHERE outcome = 'running') a ON a.task_id = t.id
        WHERE (t.state = 'running') IS DISTINCT FROM (a.task_id IS NOT NULL)
           OR a.epoch IS DISTINCT FROM CASE WHEN t.state = 'running' THEN t.epoch END`,
    ],
    requires: ['ripresa.tasks', 'ripresa.attempts'],
    source: `${spec}#i1--one-live-lease-and-only-the-current-epoch-writes`,
  },
  {
    // written_by is E06's column: read through to_jsonb so the query also runs on the core engine,
    // where every row is a holder row. Timestamps are fence_now() samples taken under the task's
    // row lock, so they are in commit order on a database clock that doesn't run backwards.
    id: 'I2',
    title: 'every holder checkpoint was written by an attempt of its task, while that attempt was running',
    violations: [
      `SELECT c.task_id, c.seq, c.epoch, c.created_at, a.started_at, a.ended_at
         FROM ripresa.checkpoints c
         LEFT JOIN ripresa.attempts a ON a.task_id = c.task_id AND a.epoch = c.epoch
        WHERE coalesce(to_jsonb(c) ->> 'written_by', 'holder') = 'holder'
          AND (a.task_id IS NULL
               OR c.created_at < a.started_at
               OR c.created_at > coalesce(a.ended_at, 'infinity'))`,
      `SELECT c.task_id, c.seq, to_jsonb(c) ->> 'written_by' AS written_by
         FROM ripresa.checkpoints c
        WHERE coalesce(to_jsonb(c) ->> 'written_by', 'holder') NOT IN ('holder', 'resolver')`,
    ],
    requires: ['ripresa.checkpoints', 'ripresa.attempts'],
    source: `${spec}#i2--checkpoints-are-fenced-or-resolve-one-registered-wait`,
  },
  {
    // E06, provisional: needs ripresa.waits, which holds a wait exactly while it is open.
    id: 'I2r',
    title: 'every resolver checkpoint resolves exactly one registration of its epoch, after that attempt ended',
    violations: `
      SELECT c.task_id, c.seq, c.epoch, c.created_at, a.outcome, a.ended_at
        FROM ripresa.checkpoints c
        LEFT JOIN ripresa.attempts a ON a.task_id = c.task_id AND a.epoch = c.epoch
       WHERE to_jsonb(c) ->> 'written_by' = 'resolver'
         AND (a.task_id IS NULL
              OR a.outcome IS DISTINCT FROM 'waiting'
              OR c.created_at < a.ended_at
              OR EXISTS (SELECT 1 FROM ripresa.checkpoints h
                          WHERE h.task_id = c.task_id AND h.epoch = c.epoch AND h.seq >= c.seq
                            AND coalesce(to_jsonb(h) ->> 'written_by', 'holder') = 'holder')
              OR EXISTS (SELECT 1 FROM ripresa.checkpoints r
                          WHERE r.task_id = c.task_id AND r.epoch = c.epoch AND r.seq <> c.seq
                            AND to_jsonb(r) ->> 'written_by' = 'resolver')
              OR EXISTS (SELECT 1 FROM ripresa.waits w
                          WHERE w.task_id = c.task_id AND (w.epoch = c.epoch OR w.seq = c.seq)))`,
    requires: ['ripresa.checkpoints', 'ripresa.attempts', 'ripresa.waits'],
    source: `${spec}#i2--checkpoints-are-fenced-or-resolve-one-registered-wait`,
  },
  {
    id: 'I4',
    title: 'no attempt starts before run_at, and nothing after a durable sleep commits before its wake time',
    violations: [
      `SELECT t.id AS task_id, t.run_at, a.started_at
         FROM ripresa.tasks t
         JOIN ripresa.attempts a ON a.task_id = t.id AND a.epoch = t.epoch
        WHERE t.state = 'running' AND a.started_at < t.run_at`,
      `SELECT s.task_id, s.seq AS sleep_seq, c.seq, c.created_at, s.value->>'wake_at' AS wake_at
         FROM ripresa.checkpoints s
         JOIN ripresa.checkpoints c ON c.task_id = s.task_id AND c.seq > s.seq
        WHERE s.kind = 'sleep' AND c.created_at < (s.value->>'wake_at')::timestamptz`,
      `SELECT s.task_id, s.seq AS sleep_seq, t.finished_at, s.value->>'wake_at' AS wake_at
         FROM ripresa.checkpoints s
         JOIN ripresa.tasks t ON t.id = s.task_id
        WHERE s.kind = 'sleep' AND t.state = 'succeeded'
          AND t.finished_at < (s.value->>'wake_at')::timestamptz`,
    ],
    requires: ['ripresa.tasks', 'ripresa.attempts', 'ripresa.checkpoints'],
    source: `${spec}#i4--nothing-runs-before-its-time`,
  },
  {
    id: 'I5',
    title: 'attempts are numbered 1..epoch, and only failed or lost attempts use up the budget',
    violations: [
      `SELECT t.id AS task_id, t.epoch, a.n, a.lo, a.hi
         FROM ripresa.tasks t
         LEFT JOIN (SELECT task_id, count(*) AS n, min(epoch) AS lo, max(epoch) AS hi
                      FROM ripresa.attempts GROUP BY task_id) a ON a.task_id = t.id
        WHERE coalesce(a.n, 0) <> t.epoch OR coalesce(a.hi, 0) <> t.epoch OR (a.n > 0 AND a.lo <> 1)`,
      // Today: failures = failed and lost attempts, less the counts each resume cleared (its audit
      // row records them). Planned (revised OI-14, when tasks has reset_epoch): failures and losses
      // each count their own outcome above reset_epoch.
      `SELECT t.id AS task_id, t.failures, t.r ->> 'losses' AS losses, t.r ->> 'reset_epoch' AS reset_epoch
         FROM (SELECT x.*, to_jsonb(x) AS r FROM ripresa.tasks x) t
        WHERE CASE WHEN t.r ? 'reset_epoch' THEN
                t.failures <> (SELECT count(*) FROM ripresa.attempts a WHERE a.task_id = t.id
                                AND a.outcome = 'failed' AND a.epoch > (t.r ->> 'reset_epoch')::bigint)
                OR (t.r ->> 'losses')::bigint <> (SELECT count(*) FROM ripresa.attempts a WHERE a.task_id = t.id
                                AND a.outcome = 'lost' AND a.epoch > (t.r ->> 'reset_epoch')::bigint)
              ELSE
                t.failures <> (SELECT count(*) FROM ripresa.attempts a
                                WHERE a.task_id = t.id AND a.outcome IN ('failed', 'lost'))
                            - (SELECT coalesce(sum((r.details ->> 'failures')::bigint), 0) FROM ripresa.audit r
                                WHERE r.task_id = t.id AND r.action = 'resume')
              END`,
      `SELECT id AS task_id, state, failures, max_attempts
         FROM (SELECT x.*, to_jsonb(x) AS r FROM ripresa.tasks x) t
        WHERE state IN ('scheduled', 'ready', 'held', 'running', 'waiting')
          AND (failures >= max_attempts
               OR coalesce((r ->> 'losses')::bigint >= (r ->> 'max_losses')::bigint, false))`,
    ],
    requires: ['ripresa.tasks', 'ripresa.attempts', 'ripresa.audit'],
    source: `${spec}#i5--epochs-only-increase-suspensions-are-free`,
  },
  {
    // E06, provisional: ripresa.waits holds a wait exactly while it is open; ripresa.messages the
    // messages not yet received. Message cardinality is a history check (docs/spec/invariants.md I3).
    id: 'I3',
    title: 'a waiting task has exactly its open wait, nothing is left to wake it, and every wait outcome is recorded',
    violations: [
      `SELECT coalesce(t.id, w.task_id) AS task_id, t.state, w.seq, w.epoch, a.outcome
         FROM ripresa.tasks t
         FULL JOIN ripresa.waits w ON w.task_id = t.id
         LEFT JOIN ripresa.attempts a ON a.task_id = w.task_id AND a.epoch = w.epoch
        WHERE (t.state = 'waiting') IS DISTINCT FROM (w.task_id IS NOT NULL)
           OR (w.task_id IS NOT NULL
               AND (w.epoch IS DISTINCT FROM t.epoch OR a.outcome IS DISTINCT FROM 'waiting'))`,
      `SELECT w.task_id, w.seq, w.kind, w.topic FROM ripresa.waits w
        WHERE EXISTS (SELECT 1 FROM ripresa.checkpoints c WHERE c.task_id = w.task_id AND c.seq = w.seq)
           OR (w.kind = 'receive'
               AND EXISTS (SELECT 1 FROM ripresa.messages m WHERE m.task_id = w.task_id AND m.topic = w.topic))`,
      `SELECT task_id, seq, value FROM ripresa.checkpoints
        WHERE kind IN ('receive', 'wait')
          AND (jsonb_typeof(value) IS DISTINCT FROM 'object'
               OR value ->> 'outcome' IS NULL
               OR value ->> 'outcome' NOT IN ('value', 'timeout', 'cancelled')
               OR (value ->> 'outcome' = 'value') <> (value ? 'value'))`,
      `SELECT a.task_id, a.epoch, t.state FROM ripresa.attempts a
         JOIN ripresa.tasks t ON t.id = a.task_id
        WHERE a.outcome = 'waiting'
          AND NOT EXISTS (SELECT 1 FROM ripresa.waits w WHERE w.task_id = a.task_id AND w.epoch = a.epoch)
          AND NOT EXISTS (SELECT 1 FROM ripresa.checkpoints c
                           WHERE c.task_id = a.task_id AND c.epoch = a.epoch
                             AND to_jsonb(c) ->> 'written_by' = 'resolver')
          AND t.state NOT IN ('quarantined', 'failed', 'cancelled')
          AND NOT EXISTS (SELECT 1 FROM ripresa.audit r
                           WHERE r.task_id = a.task_id AND r.action = 'resume' AND r.at > a.ended_at)
          AND NOT EXISTS (SELECT 1 FROM ripresa.attempts s
                           WHERE s.task_id = a.task_id AND s.outcome = 'succeeded' AND s.epoch > a.epoch)`,
    ],
    requires: ['ripresa.tasks', 'ripresa.attempts', 'ripresa.checkpoints', 'ripresa.audit', 'ripresa.waits', 'ripresa.messages'],
    source: `${spec}#i3--waits-resolve-exactly-once-e06-provisional`,
  },
  {
    // The JSON rules are common to every JSON value: depth <= 64 containers; every number, integer
    // or not, within +-(2^53 - 1); the field's size limit on jsonb's rendering. Headers are read in
    // strict mode, so an array value is not unwrapped.
    id: 'I8',
    title: 'every stored value is inside the value profile',
    violations: [
      `WITH vals (field, row_id, val, max_bytes) AS (
         SELECT 'tasks.payload', id::text, payload, 1048576 FROM ripresa.tasks
         UNION ALL SELECT 'tasks.result', id::text, result, 1048576 FROM ripresa.tasks WHERE result IS NOT NULL
         UNION ALL SELECT 'tasks.headers', id::text, headers, 16384 FROM ripresa.tasks
         UNION ALL SELECT 'tasks.error', id::text, error, 65536 FROM ripresa.tasks WHERE error IS NOT NULL
         UNION ALL SELECT 'attempts.error', task_id::text || '/' || epoch, error, 65536
           FROM ripresa.attempts WHERE error IS NOT NULL
         UNION ALL SELECT 'checkpoints.value', task_id::text || '/' || seq, value, 1048576 FROM ripresa.checkpoints
       )
       SELECT field, row_id FROM vals
        WHERE octet_length(val::text) > max_bytes
           OR jsonb_path_exists(val, 'strict $.**{64 to last} ? (@.type() == "object" || @.type() == "array")')
           OR jsonb_path_exists(val, 'strict $.** ? (@.type() == "number" && (@ > 9007199254740991 || @ < -9007199254740991))')`,
      `SELECT id AS task_id, headers FROM ripresa.tasks
        WHERE jsonb_typeof(headers) IS DISTINCT FROM 'object'
           OR jsonb_path_exists(headers, 'strict $.* ? (@.type() != "string")', '{}', true)`,
      `SELECT 'tasks.error' AS field, id::text AS row_id FROM ripresa.tasks
        WHERE error IS NOT NULL AND (jsonb_typeof(error -> 'type') IS DISTINCT FROM 'string'
                                     OR jsonb_typeof(error -> 'message') IS DISTINCT FROM 'string')
       UNION ALL
       SELECT 'attempts.error', task_id::text || '/' || epoch FROM ripresa.attempts
        WHERE error IS NOT NULL AND (jsonb_typeof(error -> 'type') IS DISTINCT FROM 'string'
                                     OR jsonb_typeof(error -> 'message') IS DISTINCT FROM 'string')`,
      `WITH pol (field, row_id, p) AS (
         SELECT 'tasks.retry', id::text, retry FROM ripresa.tasks
         UNION ALL SELECT 'queues.default_retry', name, default_retry FROM ripresa.queues
       )
       SELECT field, row_id, p FROM pol
        WHERE NOT CASE
          WHEN jsonb_typeof(p) IS DISTINCT FROM 'object' THEN false
          WHEN p = '{"kind": "none"}' THEN true
          WHEN p ->> 'kind' = 'fixed' THEN
            p ?& array['kind', 'delay_ms'] AND (SELECT count(*) FROM jsonb_object_keys(p)) = 2
            AND jsonb_path_exists(p, 'strict $ ? (@.delay_ms == @.delay_ms.floor()
                  && @.delay_ms >= 0 && @.delay_ms <= 604800000)', '{}', true)
          WHEN p ->> 'kind' = 'exponential' THEN
            p ?& array['kind', 'base_ms', 'factor', 'max_ms', 'jitter']
            AND (SELECT count(*) FROM jsonb_object_keys(p)) = 5
            AND jsonb_path_exists(p, 'strict $ ? (@.base_ms == @.base_ms.floor()
                  && @.base_ms >= 0 && @.base_ms <= 604800000 && @.factor >= 1 && @.factor <= 10
                  && @.max_ms == @.max_ms.floor() && @.max_ms >= 0 && @.max_ms <= 604800000
                  && @.jitter >= 0 && @.jitter <= 1)', '{}', true)
          ELSE false END`,
      `SELECT name, retention_ms, default_max_attempts, default_lease_ms FROM ripresa.queues
        WHERE name !~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'
           OR NOT retention_ms BETWEEN 0 AND 3153600000000
           OR NOT default_max_attempts BETWEEN 1 AND 1000
           OR NOT default_lease_ms BETWEEN 1000 AND 3600000`,
      `SELECT id AS task_id, queue, task, max_attempts, handler_version, run_at
         FROM ripresa.tasks
        WHERE queue !~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'
           OR task !~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'
           OR NOT max_attempts BETWEEN 1 AND 1000
           OR NOT handler_version BETWEEN 1 AND 2147483647
           OR NOT isfinite(run_at) OR run_at < '1970-01-01T00:00:00Z' OR run_at > '9999-12-31T00:00:00Z'
           OR (idempotency_key IS NOT NULL AND octet_length(idempotency_key) NOT BETWEEN 1 AND 512)
           OR NOT coalesce(run_ms, 0) BETWEEN 0 AND 3153600000000
           OR NOT coalesce(progress_ms, 0) BETWEEN 0 AND 3153600000000`,
      `SELECT task_id, seq, kind, name FROM ripresa.checkpoints
        WHERE octet_length(name) NOT BETWEEN 1 AND 255`,
    ],
    requires: ['ripresa.tasks', 'ripresa.attempts', 'ripresa.checkpoints', 'ripresa.queues'],
    source: `${spec}#i8--whatever-the-engine-accepts-every-sdk-can-process`,
  },
  {
    id: 'S',
    title: 'each task state has its predicate: finish time, lease columns, pending cancellation, error',
    violations: `
      SELECT t.id AS task_id, t.state, t.cancel_requested, t.finished_at IS NOT NULL AS finished,
             t.lease_token IS NOT NULL AS has_token, t.worker_id IS NOT NULL AS has_worker,
             l.task_id IS NOT NULL AS has_lease, t.error IS NOT NULL AS has_error
        FROM ripresa.tasks t
        LEFT JOIN ripresa.leases l ON l.task_id = t.id
       WHERE (t.state IN ('succeeded', 'failed', 'cancelled')) <> (t.finished_at IS NOT NULL)
          OR (t.cancel_requested AND t.state IN ('scheduled', 'ready', 'held', 'waiting'))
          OR (t.state = 'running') <> (t.lease_token IS NOT NULL)
          OR (t.state = 'running') <> (t.worker_id IS NOT NULL)
          OR (t.state = 'running') <> (l.task_id IS NOT NULL)
          OR (t.state IN ('failed', 'quarantined') AND t.error IS NULL)`,
    requires: ['ripresa.tasks', 'ripresa.leases'],
    source: `${spec}#s1s6--state-predicates`,
  },
];
