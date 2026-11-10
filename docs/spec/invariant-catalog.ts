// The invariants of docs/spec/invariants.md that a SQL query can check on one snapshot, written for
// the workbench's `invariants` fixture (e2e/support/invariants.ts). This file is the one source of
// truth: e2e/support/invariant-catalog.ts re-exports it, and the fixture checks every test's
// database against it at teardown (a test that corrupts data on purpose opts out, saying why).
//
// Each query returns the violating rows, so no rows means the invariant holds, and none raises on
// stored data, however corrupt: a malformed value is a violation row. Table and column names are
// the engine core's (main, sql/ripresa/050_tables.sql and 055_attempt_responses.sql). Left out on
// purpose:
//   - checks that need the workbench's own records (I2 immutability, I6, I1's call log);
//   - checks that compare with the checking session's clock (a `ready` task's run_at), which give
//     false alarms when the scenario runs on virtual time (ripresa.fake_now) and the checker doesn't;
//   - I7's checks that hold only while no limit was set after the running tasks' claims, or only
//     between a free and the next claim (invariants.md, I7);
// I2r, I3 and I8w are E06's, checked against main's E06 (merged in 7e510b7), and skipped (requires)
// on an engine without its tables. Columns that only a later engine has (written_by, reset_epoch,
// E17's expire_at) are read through to_jsonb, so every query also runs on the core engine.
// Timestamp comparisons (I2, I4) compare ripresa.fence_now() samples taken under each task's row
// lock, so they hold on a database clock that doesn't run backwards, with every session of a
// scenario on the same clock; a backward jump can make them report rows that were written correctly.
// Nothing compares an audit row's time (the statement's start) with them: resets and drops are
// placed by epochs and counts. docs/spec/catalog-evidence.sh runs every query against real installs.
// E17's history layout moves a finished task and its history out of ripresa.tasks and the members
// (checkpoints, attempts, messages, wait_results) into ripresa.finished, its overflow table and the
// twins. The queries name the live relations; the e2e harness (overBothPlaces in
// e2e/support/invariants.ts) reads each one that has a test view through it (ripresa_test.tasks,
// ripresa_test.checkpoints, ...: both places, e2e/fixtures/db.ts), so every teardown check covers
// moved tasks too. Each query is written to hold over both places: a finished task has no open wait,
// lease or running attempt, and its history moves with it in one transaction.
//
// Keep this file and the SQL in docs/spec/invariants.md in step: the ids and queries are the same.

import type { Invariant } from '../../e2e/support/invariants.ts';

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
    // E06: needs ripresa.waits, which holds a wait exactly while it is open. A partial
    // check: once a wait resolves, its registration's seq and name are kept nowhere but the row
    // itself, so this can't confirm the row sits at the registered seq under the registered name.
    // What it checks: a wait kind, written for the attempt of its epoch, which ended waiting on the
    // operation that registers that kind, at or after that end, the only resolver row of its epoch,
    // with no wait open at its epoch or seq. Holder rows of the same epoch may sit at any seq:
    // concurrent durable calls commit in any order (STATUS, concurrent durable calls).
    id: 'I2r',
    title: 'every resolver checkpoint is a wait outcome for an attempt that ended waiting on that kind, written after it ended, one per epoch (partial)',
    violations: `
      SELECT c.task_id, c.seq, c.kind, c.epoch, c.created_at, a.outcome, a.operation, a.ended_at
        FROM ripresa.checkpoints c
        LEFT JOIN (SELECT x.task_id, x.epoch, x.outcome, x.ended_at, to_jsonb(x) ->> 'operation' AS operation
                     FROM ripresa.attempts x) a ON a.task_id = c.task_id AND a.epoch = c.epoch
       WHERE to_jsonb(c) ->> 'written_by' = 'resolver'
         AND (c.kind NOT IN ('receive', 'wait')
              OR a.task_id IS NULL
              OR a.outcome IS DISTINCT FROM 'waiting'
              OR a.operation IS DISTINCT FROM CASE c.kind WHEN 'receive' THEN 'receive' ELSE 'wait_tasks' END
              OR c.created_at < a.ended_at
              OR EXISTS (SELECT 1 FROM ripresa.checkpoints r
                          WHERE r.task_id = c.task_id AND r.epoch = c.epoch AND r.seq <> c.seq
                            AND to_jsonb(r) ->> 'written_by' = 'resolver')
              OR EXISTS (SELECT 1 FROM ripresa.waits w
                          WHERE w.task_id = c.task_id AND (w.epoch = c.epoch OR w.seq = c.seq)))`,
    requires: ['ripresa.checkpoints', 'ripresa.attempts', 'ripresa.waits'],
    source: `${spec}#i2--checkpoints-are-fenced-or-resolve-one-registered-wait`,
  },
  {
    // Checks 2 to 4 read a sleep's wake time with one expression, which yields NULL for a malformed
    // value and never raises: it accepts the engine's reader's form (ripresa.json_timestamp: ISO 8601
    // with a T or a space, Z or an offset) and checks each field's range before the cast. PostgreSQL's
    // 24:00 and leap-second extensions, which the engine never writes, count as malformed. Not
    // jsonpath's datetime(): before PostgreSQL 17 it doesn't read the engine's form, so on 15 and 16
    // every stored sleep read as malformed and checks 2 and 3 compared nothing. Checks 2 and 3 compare
    // only well-formed values, and check 4 reports every malformed one as a violation.
    // Check 1 is sound with a claim that samples started_at after its row lock, as main's has since
    // the hot path merged; the engine core's earlier claim used the statement's start (invariants.md I4).
    // Check 2 looks only at checkpoints of later attempts: durable calls made beside a sleep may
    // commit before it in its own attempt, and in an attempt that a resume let start before the
    // wake time (T8, a replayed sleep suspends again), so a task ever resumed is left out. Check 3
    // leaves it out too: a resumed task's next attempt may finish without replaying the sleep (the
    // generative run found one, a sleeping task cancelled, resumed and completed, once the check read
    // finished tasks: E17 B2c).
    id: 'I4',
    title: 'no attempt starts before run_at, nothing after a durable sleep commits before its wake time, and every stored sleep is well formed',
    violations: [
      `SELECT t.id AS task_id, t.run_at, a.started_at
         FROM ripresa.tasks t
         JOIN ripresa.attempts a ON a.task_id = t.id AND a.epoch = t.epoch
        WHERE t.state = 'running' AND a.started_at < t.run_at`,
      `SELECT s.task_id, s.seq AS sleep_seq, s.epoch AS sleep_epoch, c.seq, c.epoch, c.created_at, s.wake_at
         FROM (SELECT task_id, seq, epoch, (SELECT CASE
                             WHEN r.m IS NULL THEN NULL
                             WHEN r.m[1]::int < 1 OR r.m[2]::int NOT BETWEEN 1 AND 12 THEN NULL
                             WHEN r.m[3]::int NOT BETWEEN 1
                                  AND extract(day FROM make_date(r.m[1]::int, r.m[2]::int, 1) + interval '1 month' - interval '1 day') THEN NULL
                             WHEN r.m[4]::int > 23 OR r.m[5]::int > 59 OR coalesce(r.m[6]::int, 0) > 59
                                  OR coalesce(r.m[7]::int, 0) > 15 OR coalesce(r.m[8]::int, 0) > 59 THEN NULL
                             ELSE (value ->> 'wake_at')::timestamptz END
                        FROM regexp_match(CASE WHEN jsonb_typeof(value -> 'wake_at') = 'string' THEN value ->> 'wake_at' END,
                               '^([0-9]{4})-([0-9]{2})-([0-9]{2})[Tt ]([0-9]{2}):([0-9]{2})(?::([0-9]{2})(?:[.][0-9]{1,9})?)?(?:[Zz]|[+-]([0-9]{2})(?::?([0-9]{2}))?)$') AS r(m)) AS wake_at
                 FROM ripresa.checkpoints WHERE kind = 'sleep') s
         JOIN ripresa.checkpoints c ON c.task_id = s.task_id AND c.seq > s.seq AND c.epoch > s.epoch
        WHERE c.created_at < s.wake_at
          AND NOT EXISTS (SELECT 1 FROM ripresa.audit r WHERE r.task_id = s.task_id AND r.action = 'resume')`,
      `SELECT s.task_id, s.seq AS sleep_seq, t.finished_at, s.wake_at
         FROM (SELECT task_id, seq, (SELECT CASE
                             WHEN r.m IS NULL THEN NULL
                             WHEN r.m[1]::int < 1 OR r.m[2]::int NOT BETWEEN 1 AND 12 THEN NULL
                             WHEN r.m[3]::int NOT BETWEEN 1
                                  AND extract(day FROM make_date(r.m[1]::int, r.m[2]::int, 1) + interval '1 month' - interval '1 day') THEN NULL
                             WHEN r.m[4]::int > 23 OR r.m[5]::int > 59 OR coalesce(r.m[6]::int, 0) > 59
                                  OR coalesce(r.m[7]::int, 0) > 15 OR coalesce(r.m[8]::int, 0) > 59 THEN NULL
                             ELSE (value ->> 'wake_at')::timestamptz END
                        FROM regexp_match(CASE WHEN jsonb_typeof(value -> 'wake_at') = 'string' THEN value ->> 'wake_at' END,
                               '^([0-9]{4})-([0-9]{2})-([0-9]{2})[Tt ]([0-9]{2}):([0-9]{2})(?::([0-9]{2})(?:[.][0-9]{1,9})?)?(?:[Zz]|[+-]([0-9]{2})(?::?([0-9]{2}))?)$') AS r(m)) AS wake_at
                 FROM ripresa.checkpoints WHERE kind = 'sleep') s
         JOIN ripresa.tasks t ON t.id = s.task_id
        WHERE t.state = 'succeeded' AND t.finished_at < s.wake_at
          AND NOT EXISTS (SELECT 1 FROM ripresa.audit r WHERE r.task_id = s.task_id AND r.action = 'resume')`,
      `SELECT s.task_id, s.seq, s.value
         FROM (SELECT task_id, seq, value, (SELECT CASE
                             WHEN r.m IS NULL THEN NULL
                             WHEN r.m[1]::int < 1 OR r.m[2]::int NOT BETWEEN 1 AND 12 THEN NULL
                             WHEN r.m[3]::int NOT BETWEEN 1
                                  AND extract(day FROM make_date(r.m[1]::int, r.m[2]::int, 1) + interval '1 month' - interval '1 day') THEN NULL
                             WHEN r.m[4]::int > 23 OR r.m[5]::int > 59 OR coalesce(r.m[6]::int, 0) > 59
                                  OR coalesce(r.m[7]::int, 0) > 15 OR coalesce(r.m[8]::int, 0) > 59 THEN NULL
                             ELSE (value ->> 'wake_at')::timestamptz END
                        FROM regexp_match(CASE WHEN jsonb_typeof(value -> 'wake_at') = 'string' THEN value ->> 'wake_at' END,
                               '^([0-9]{4})-([0-9]{2})-([0-9]{2})[Tt ]([0-9]{2}):([0-9]{2})(?::([0-9]{2})(?:[.][0-9]{1,9})?)?(?:[Zz]|[+-]([0-9]{2})(?::?([0-9]{2}))?)$') AS r(m)) AS wake_at
                 FROM ripresa.checkpoints WHERE kind = 'sleep') s
        WHERE s.wake_at IS NULL
           OR CASE WHEN jsonb_typeof(s.value) = 'object' THEN s.value - 'wake_at' <> '{}'::jsonb ELSE true END
           OR s.wake_at < '1970-01-01T00:00:00Z' OR s.wake_at > '9999-12-31T00:00:00Z'`,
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
      // Today: failures = the failed and lost attempts since the last reset: E06's continue_as_new
      // (its attempt ends succeeded, records the operation continue_as_new, and resets failures) or
      // a resume (each resume's audit row records the count it cleared).
      // A lease reaped after a cancellation request isn't charged (contract section 2, expire: the
      // reaper ends the task cancelled), so a cancelled task's last attempt, lost with its request
      // still set, isn't counted, unless cancel ended the task (E18's entered_by 'X'): a lease reaped
      // and charged, the task ready again, then cancelled, also leaves the request set (request_cancel).
      // The generative run found it once the check read finished tasks (E17 B2c); on an engine
      // without entered_by the old reading stands.
      // Segment-exact (E17 B2c, revised OI-14's provenance): resume's audit row also records the
      // task's epoch, read under its row lock, so each reset has its place among the attempts, and
      // failures must equal the charged attempts above the later of the last continue_as_new and the
      // last resume's epoch. Above both, the only loss that may be uncharged is the task's current
      // one: an earlier one ended the task cancelled, and only a resume, which records that epoch or
      // a later one, runs it again. An engine whose resume records the epoch (its source names it:
      // an uncorrelated EXISTS on pg_proc, an InitPlan evaluated once) writes it on every resume row,
      // so a row without it is a violation, never a fall back to the range below; so is an epoch
      // that isn't a whole number from 0 to the task's (malformed).
      // Range (an engine before it, whose resume rows carry no epoch; Ripresa installs fresh before
      // 0.1, so no upgraded install mixes the two): a task resumed from cancelled may have ended with
      // such an uncharged loss too, but once it has run again its request, state and entered_by are
      // gone, and its resume row records only what it cleared (0 for that loss): so each resume
      // from cancelled allows one lost attempt the counter never charged, below the exact count
      // (uncharged; the generative run's seed 475167406 with buckets, E17 B2c's resume: a loss
      // reaped after a cancel request, a resume, three charged losses, a resume, three more).
      // Never more than the lost attempts counted (each loss is uncharged once at most: an
      // acknowledged cancellation ends its attempt cancelled, not lost, and allows none). Without
      // the epoch a charge too many after such a resume isn't distinguishable from durable records:
      // the same rows arise when the cancel came before any claim and every loss after the resume
      // was charged. Audit rows carry the statement's time, not a post-lock sample, so which resumes
      // came after the continue_as_new isn't derived from time either: the count is checked against
      // the range every placement allows (exact when the task has no continue_as_new or no resume).
      // Planned (revised OI-14, when tasks has reset_epoch, which continue_as_new must set too):
      // failures and losses each count their own outcome above reset_epoch.
      // The planned columns are read through to_jsonb(x), which runs on an engine without them,
      // only when tasks has one: the uncorrelated EXISTS on pg_attribute is an InitPlan, evaluated
      // once, so today's engine pays nothing per row for them (round 6's report, decided).
      `SELECT t.id AS task_id, t.failures, k.counted, k.sure, k.maybe, k.malformed, k.bare, k.last_epoch,
              t.r ->> 'losses' AS losses, t.r ->> 'reset_epoch' AS reset_epoch
         FROM (SELECT x.*,
                      CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                                         WHERE attrelid = 'ripresa.tasks'::regclass AND attname IN ('losses', 'reset_epoch')
                                           AND attnum > 0 AND NOT attisdropped)
                           THEN to_jsonb(x) END AS r,
                      CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                                          WHERE attrelid = 'ripresa.tasks'::regclass AND attname = 'entered_by'
                                            AND attnum > 0 AND NOT attisdropped)
                            THEN to_jsonb(x) ->> 'entered_by' END AS entered_code,
                      EXISTS (SELECT 1 FROM pg_catalog.pg_proc p
                               WHERE p.oid = to_regprocedure('ripresa_v1.resume(uuid, jsonb)')
                                 AND p.prosrc LIKE '%''epoch''%') AS epoch_audited,
                      (SELECT max(s.epoch) FROM ripresa.attempts s
                        WHERE s.task_id = x.id AND s.outcome = 'succeeded'
                          AND to_jsonb(s) ->> 'operation' = 'continue_as_new') AS cut
                 FROM ripresa.tasks x) t
        CROSS JOIN LATERAL (
          SELECT (SELECT count(*) FROM ripresa.attempts a WHERE a.task_id = t.id
                    AND a.outcome IN ('failed', 'lost') AND a.epoch > coalesce(t.cut, 0)
                    AND NOT (a.outcome = 'lost' AND a.epoch = t.epoch AND t.state = 'cancelled'
                             AND t.cancel_requested AND t.entered_code IS DISTINCT FROM 'X')) AS counted,
                 coalesce(sum(z.cleared) FILTER (WHERE t.cut IS NULL OR z.epoch >= t.cut), 0) AS sure,
                 coalesce(sum(z.cleared) FILTER (WHERE t.cut IS NOT NULL AND z.epoch IS NULL), 0) AS maybe,
                 coalesce(bool_or(z.cleared IS NULL
                                  OR (z.placed AND (z.epoch IS NULL OR z.epoch < 0 OR z.epoch > t.epoch
                                                    OR z.epoch <> trunc(z.epoch)))), false) AS malformed,
                 (SELECT count(*) FROM ripresa.attempts a WHERE a.task_id = t.id
                     AND a.outcome = 'lost' AND a.epoch > coalesce(t.cut, 0)
                     AND NOT (a.epoch = t.epoch AND t.state = 'cancelled'
                              AND t.cancel_requested AND t.entered_code IS DISTINCT FROM 'X')) AS lost,
                  count(*) FILTER (WHERE z.from_state = 'cancelled' AND (t.cut IS NULL OR z.epoch IS NULL OR z.epoch >= t.cut)
                                     AND (z.epoch IS NULL OR EXISTS (SELECT 1 FROM ripresa.attempts a WHERE a.task_id = t.id
                                                                       AND a.epoch = z.epoch AND a.outcome = 'lost'))) AS uncharged,
                 count(*) FILTER (WHERE NOT z.placed) AS bare,
                 max(z.epoch) AS last_epoch
            FROM (SELECT CASE WHEN jsonb_typeof(r.details -> 'failures') = 'number'
                              THEN (r.details ->> 'failures')::numeric END AS cleared,
                         CASE WHEN jsonb_typeof(r.details -> 'epoch') = 'number'
                              THEN (r.details ->> 'epoch')::numeric END AS epoch,
                         r.details ? 'epoch' AS placed,
                         r.details ->> 'from' AS from_state
                    FROM ripresa.audit r WHERE r.task_id = t.id AND r.action = 'resume') z) k
        WHERE k.malformed
           OR (t.epoch_audited AND k.bare > 0)
           OR CASE WHEN t.r ? 'reset_epoch' THEN
                t.failures <> (SELECT count(*) FROM ripresa.attempts a WHERE a.task_id = t.id
                                AND a.outcome = 'failed' AND a.epoch > (t.r ->> 'reset_epoch')::bigint)
                OR (t.r ->> 'losses')::bigint <> (SELECT count(*) FROM ripresa.attempts a WHERE a.task_id = t.id
                                AND a.outcome = 'lost' AND a.epoch > (t.r ->> 'reset_epoch')::bigint
                                AND NOT (a.epoch = t.epoch AND t.state = 'cancelled' AND t.cancel_requested
                                         AND t.entered_code IS DISTINCT FROM 'X'))
              WHEN k.bare = 0 AND k.last_epoch IS NULL THEN t.failures <> k.counted
              WHEN k.bare = 0 THEN
                t.failures <> (SELECT count(*) FROM ripresa.attempts a WHERE a.task_id = t.id
                                AND a.outcome IN ('failed', 'lost') AND a.epoch > greatest(coalesce(t.cut, 0), k.last_epoch)
                                AND NOT (a.outcome = 'lost' AND a.epoch = t.epoch AND t.state = 'cancelled'
                                         AND t.cancel_requested AND t.entered_code IS DISTINCT FROM 'X'))
              ELSE t.failures > k.counted - k.sure OR t.failures < k.counted - k.sure - k.maybe - least(k.uncharged, k.lost)
              END`,
      `SELECT id AS task_id, state, failures, max_attempts
         FROM (SELECT x.*,
                      CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                                         WHERE attrelid = 'ripresa.tasks'::regclass AND attname IN ('losses', 'max_losses')
                                           AND attnum > 0 AND NOT attisdropped)
                           THEN to_jsonb(x) END AS r
                 FROM ripresa.tasks x) t
        WHERE state IN ('scheduled', 'ready', 'held', 'running', 'waiting')
          AND (failures >= max_attempts
               OR coalesce((r ->> 'losses')::bigint >= (r ->> 'max_losses')::bigint, false))`,
    ],
    requires: ['ripresa.tasks', 'ripresa.attempts', 'ripresa.audit'],
    source: `${spec}#i5--epochs-only-increase-suspensions-are-free`,
  },
  {
    // E06: ripresa.waits holds a wait exactly while it is open; ripresa.messages the
    // messages not yet received; ripresa.wait_results what each child wait recorded per child.
    // Message cardinality is a history check (docs/spec/invariants.md I3).
    id: 'I3',
    title: 'a waiting task has exactly its open wait, nothing is left to wake it, every wait outcome is recorded, and child waits record exactly their children',
    violations: [
      `SELECT coalesce(t.id, w.task_id) AS task_id, t.state, w.seq, w.epoch, a.outcome
         FROM ripresa.tasks t
         FULL JOIN ripresa.waits w ON w.task_id = t.id
         LEFT JOIN ripresa.attempts a ON a.task_id = w.task_id AND a.epoch = w.epoch
        WHERE (t.state = 'waiting') IS DISTINCT FROM (w.task_id IS NOT NULL)
           OR (w.task_id IS NOT NULL
               AND (w.epoch IS DISTINCT FROM t.epoch OR a.outcome IS DISTINCT FROM 'waiting'))`,
      // A lost wake-up: a queued message on the topic of an open receive, or an open child wait
      // whose condition holds (all: every child is a final task; first: some child is). A child
      // retention deleted counts as unfinished here, so it never raises a false alarm.
      `SELECT w.task_id, w.seq, w.kind, w.topic, w.mode FROM ripresa.waits w
        WHERE EXISTS (SELECT 1 FROM ripresa.checkpoints c WHERE c.task_id = w.task_id AND c.seq = w.seq)
           OR (w.kind = 'receive'
               AND EXISTS (SELECT 1 FROM ripresa.messages m WHERE m.task_id = w.task_id AND m.topic = w.topic))
           OR (w.kind = 'wait' AND w.mode = 'all'
               AND NOT EXISTS (SELECT 1 FROM unnest(w.children) AS ch(id)
                                 LEFT JOIN ripresa.tasks c ON c.id = ch.id
                                WHERE c.state IS NULL OR c.state NOT IN ('succeeded', 'failed', 'cancelled')))
           OR (w.kind = 'wait' AND w.mode = 'first'
               AND EXISTS (SELECT 1 FROM unnest(w.children) AS ch(id)
                             JOIN ripresa.tasks c ON c.id = ch.id
                            WHERE c.state IN ('succeeded', 'failed', 'cancelled')))`,
      `SELECT task_id, seq, value FROM ripresa.checkpoints
        WHERE kind IN ('receive', 'wait')
          AND (jsonb_typeof(value) IS DISTINCT FROM 'object'
               OR value ->> 'outcome' IS NULL
               OR value ->> 'outcome' NOT IN ('value', 'timeout', 'cancelled')
               OR (value ->> 'outcome' = 'value') <> (value ? 'value'))`,
      // Registrations that ended with no outcome (the attempt ended waiting, no wait is open at its
      // epoch, no resolver row carries it, and no later continue_as_new deleted its checkpoints)
      // must each be a drop (T11d): one the task still shows (quarantined, failed or cancelled at
      // that epoch), or one a resume followed. Placed by epochs and counts, never by time: audit
      // rows carry the statement's time, and equal clock samples are legal. A resume row that
      // records the task's epoch pairs with its drop exactly; without one, a task may have no more
      // unresolved registrations than resumes, plus one while it shows its drop.
      `SELECT u.task_id, u.state, u.unresolved, u.unpaired, r.resumes
         FROM (SELECT a.task_id, t.state, count(*) AS unresolved,
                      count(*) FILTER (WHERE NOT (
                        (t.state IN ('quarantined', 'failed', 'cancelled') AND t.epoch = a.epoch)
                        OR EXISTS (SELECT 1 FROM ripresa.audit x
                                    WHERE x.task_id = a.task_id AND x.action = 'resume'
                                      AND x.details -> 'epoch' = to_jsonb(a.epoch)))) AS unpaired
                 FROM ripresa.attempts a
                 JOIN ripresa.tasks t ON t.id = a.task_id
                WHERE a.outcome = 'waiting'
                  AND NOT EXISTS (SELECT 1 FROM ripresa.waits w WHERE w.task_id = a.task_id AND w.epoch = a.epoch)
                  AND NOT EXISTS (SELECT 1 FROM ripresa.checkpoints c
                                   WHERE c.task_id = a.task_id AND c.epoch = a.epoch
                                     AND to_jsonb(c) ->> 'written_by' = 'resolver')
                  AND NOT EXISTS (SELECT 1 FROM ripresa.attempts s
                                   WHERE s.task_id = a.task_id AND s.epoch > a.epoch AND s.outcome = 'succeeded'
                                     AND to_jsonb(s) ->> 'operation' = 'continue_as_new')
                GROUP BY a.task_id, t.state) u
         CROSS JOIN LATERAL (SELECT count(*) AS resumes, bool_and(x.details ? 'epoch') AS paired
                               FROM ripresa.audit x WHERE x.task_id = u.task_id AND x.action = 'resume') r
        WHERE CASE WHEN r.resumes = 0 OR r.paired THEN u.unpaired > 0
                   ELSE u.unresolved > r.resumes
                        + CASE WHEN u.state IN ('quarantined', 'failed', 'cancelled') THEN 1 ELSE 0 END
              END`,
      // A child wait's records that don't match its outcome: a value outcome whose rows aren't
      // exactly idx 0..count-1 (mode all) or the one winner at its index (mode first); rows of no
      // such outcome; a recorded child that is still a task but not the waiter's child; a recorded
      // failure without its error, or a result on a child that didn't succeed. A test that can't be
      // evaluated, such as the count of rows that aren't there, is a violation: hence IS NOT TRUE.
      `WITH cw AS (SELECT task_id, seq, value -> 'value' AS v FROM ripresa.checkpoints
                    WHERE kind = 'wait' AND value ->> 'outcome' = 'value'),
            rs AS (SELECT task_id, seq, count(*) AS n, min(idx) AS lo, max(idx) AS hi
                     FROM ripresa.wait_results GROUP BY task_id, seq)
       SELECT coalesce(cw.task_id, rs.task_id) AS task_id, coalesce(cw.seq, rs.seq) AS seq, cw.v, rs.n AS rows
         FROM cw FULL JOIN rs ON rs.task_id = cw.task_id AND rs.seq = cw.seq
        WHERE cw.task_id IS NULL
           OR CASE
                WHEN cw.v ->> 'mode' = 'all' AND jsonb_typeof(cw.v -> 'count') = 'number' THEN
                  coalesce(rs.n, 0) = (cw.v ->> 'count')::numeric
                  AND (rs.n IS NULL OR (rs.lo = 0 AND rs.hi = rs.n - 1))
                WHEN cw.v ->> 'mode' = 'first' AND jsonb_typeof(cw.v -> 'index') = 'number' THEN
                  cw.v -> 'count' = '1'::jsonb AND rs.n = 1 AND rs.lo = (cw.v ->> 'index')::numeric
                ELSE false END IS NOT TRUE
       UNION ALL
       SELECT r.task_id, r.seq, to_jsonb(r.idx), NULL FROM ripresa.wait_results r
         LEFT JOIN ripresa.tasks ch ON ch.id = r.child_id
        WHERE (ch.id IS NOT NULL AND ch.parent_id IS DISTINCT FROM r.task_id)
           OR (r.state = 'failed' AND r.error IS NULL)
           OR (r.result IS NOT NULL AND r.state <> 'succeeded')`,
    ],
    requires: ['ripresa.tasks', 'ripresa.attempts', 'ripresa.checkpoints', 'ripresa.audit', 'ripresa.waits',
               'ripresa.messages', 'ripresa.wait_results'],
    source: `${spec}#i3--waits-resolve-at-most-once-e06`,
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
        WHERE CASE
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
          ELSE false END IS NOT TRUE`,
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
    // E06: the values E06 stores outside checkpoints. A queued message must fit the
    // profile in the form a receive stores it, {"outcome": "value", "value": <payload>}: 31 bytes
    // and one level more, so at most 1,048,545 bytes and 63 levels. A recorded child's result and
    // error follow the task's own rules.
    id: 'I8w',
    title: 'every message payload and recorded child result or error is inside the value profile',
    violations: [
      `WITH vals (field, row_id, val, max_bytes, max_depth) AS (
         SELECT 'messages.payload', task_id::text || '/' || topic || '/' || position, payload, 1048545, 63
           FROM ripresa.messages
         UNION ALL SELECT 'wait_results.result', task_id::text || '/' || seq || '/' || idx, result, 1048576, 64
           FROM ripresa.wait_results WHERE result IS NOT NULL
         UNION ALL SELECT 'wait_results.error', task_id::text || '/' || seq || '/' || idx, error, 65536, 64
           FROM ripresa.wait_results WHERE error IS NOT NULL
       )
       SELECT field, row_id FROM vals
        WHERE octet_length(val::text) > max_bytes
           OR CASE WHEN max_depth = 63
                THEN jsonb_path_exists(val, 'strict $.**{63 to last} ? (@.type() == "object" || @.type() == "array")')
                ELSE jsonb_path_exists(val, 'strict $.**{64 to last} ? (@.type() == "object" || @.type() == "array")') END
           OR jsonb_path_exists(val, 'strict $.** ? (@.type() == "number" && (@ > 9007199254740991 || @ < -9007199254740991))')`,
      `SELECT task_id, seq, idx FROM ripresa.wait_results
        WHERE error IS NOT NULL AND (jsonb_typeof(error -> 'type') IS DISTINCT FROM 'string'
                                     OR jsonb_typeof(error -> 'message') IS DISTINCT FROM 'string')`,
    ],
    requires: ['ripresa.messages', 'ripresa.wait_results'],
    source: `${spec}#i8--whatever-the-engine-accepts-every-sdk-can-process`,
  },
  {
    // E09's flow control: checks 1 to 3 of invariants.md's I7. A limit is a row of flow_keys (a
    // queue's own, key NULL, or one key's); each of its slots is a token (flow_free) or a holder
    // (flow_slots), and flow_owed counts the slots a lowered limit still owes. A removed limit's
    // leftover rows (flow_removed) have no flow_keys row and are left to the flow job's sweep.
    // Check 1 implies check 3 (tokens are never negative): check 3 stays for its message, T17's
    // guarantee by the holders (review 5 N2).
    id: 'I7',
    title: "flow-control slots are conserved, held only by their task's current attempt, and never over-allocated",
    violations: [
      `SELECT k.id AS key_id, k.queue, k.key, k.max_running, f.n AS tokens, s.n AS holders, o.n AS owed
         FROM ripresa.flow_keys k
        CROSS JOIN LATERAL (SELECT count(*) AS n FROM ripresa.flow_free x WHERE x.key_id = k.id) f
        CROSS JOIN LATERAL (SELECT count(*) AS n FROM ripresa.flow_slots x WHERE x.key_id = k.id) s
        CROSS JOIN LATERAL (SELECT count(*) AS n FROM ripresa.flow_owed x WHERE x.key_id = k.id) o
        WHERE f.n + s.n - o.n <> k.max_running
           OR EXISTS (SELECT 1 FROM ripresa.flow_free x JOIN ripresa.flow_slots y USING (key_id, slot)
                       WHERE x.key_id = k.id)`,
      `SELECT s.key_id, s.slot, s.task_id, s.epoch, t.state, t.epoch AS task_epoch
         FROM ripresa.flow_slots s
         JOIN ripresa.flow_keys k ON k.id = s.key_id
         LEFT JOIN ripresa.tasks t ON t.id = s.task_id
        WHERE t.id IS NULL
           OR t.epoch <> s.epoch
           OR NOT (t.state IN ('running', 'waiting')
                   OR (t.state IN ('scheduled', 'ready', 'held')
                       AND EXISTS (SELECT 1 FROM ripresa.attempts a
                                    WHERE a.task_id = t.id AND a.epoch = t.epoch
                                      AND a.outcome IN ('suspended', 'waiting'))))`,
      `SELECT k.id AS key_id, k.queue, k.key, k.max_running, s.n AS holders, o.n AS owed
         FROM ripresa.flow_keys k
        CROSS JOIN LATERAL (SELECT count(*) AS n FROM ripresa.flow_slots x WHERE x.key_id = k.id) s
        CROSS JOIN LATERAL (SELECT count(*) AS n FROM ripresa.flow_owed x WHERE x.key_id = k.id) o
        WHERE s.n > k.max_running + o.n`,
    ],
    requires: ['ripresa.flow_keys', 'ripresa.flow_free', 'ripresa.flow_slots', 'ripresa.flow_owed', 'ripresa.tasks', 'ripresa.attempts'],
    source: `${spec}#i7--flow-control-slots`,
  },
  {
    // expire_at is E17's column: read through to_jsonb, once a row (OFFSET 0 keeps the subquery
    // from being pulled up), and checked only where the row has it, so the query also runs, and
    // finds nothing, on an engine from before it.
    id: 'I9',
    title: 'a final task has expire_at = finished_at + some retention >= 0, and a task that isn\'t final has none',
    violations: `
      SELECT t.id AS task_id, t.state, t.finished_at, x.expire_at
        FROM ripresa.tasks t
        CROSS JOIN LATERAL (SELECT to_jsonb(t) -> 'expire_at' AS expire_at OFFSET 0) x
       WHERE x.expire_at IS NOT NULL
         AND ((t.state IN ('succeeded', 'failed', 'cancelled')) <> (jsonb_typeof(x.expire_at) = 'string')
              OR (x.expire_at #>> '{}')::timestamptz < t.finished_at)`,
    requires: ['ripresa.tasks'],
    source: `${spec}#i9--retention-is-fixed-when-a-task-finishes-e17`,
  },
  {
    // E18 round 1b: the counts as the fold keeps them, in one statement: per routing key its newest
    // cut row of any generation, its live pending row of the open round (the newest published
    // generation's next) and every delta from the low-water mark, uncapped; and no live delta below
    // that mark (MetricRounds' LowSound). Skipped on an engine without the fold's tables.
    id: 'M1',
    title: 'every live gauge as the metric counts keep it (cut, pending row, unfolded deltas) equals the count of its tasks, per queue, routing key and state; no delta is left below the low-water mark',
    violations: [`
      WITH pub AS (SELECT gen, low FROM ripresa.metric_published ORDER BY gen DESC LIMIT 1),
      d AS (
        SELECT queue, task, version, to_state AS state, n FROM ripresa.metric_deltas
         WHERE kind IN ('m', 'i', 'r') AND to_state <> '-' AND id >= (SELECT low FROM pub)
        UNION ALL
        SELECT queue, task, version, from_state, -n FROM ripresa.metric_deltas
         WHERE kind IN ('m', 'o') AND from_state <> '-' AND id >= (SELECT low FROM pub)
        UNION ALL
        SELECT c.queue, c.task, c.version, x.state, x.n FROM ripresa.metric_key_cut c
         CROSS JOIN LATERAL (VALUES ('scheduled', c.scheduled), ('ready', c.ready), ('held', c.held),
                                    ('running', c.running), ('waiting', c.waiting), ('quarantined', c.quarantined)) AS x(state, n)
         WHERE c.gen = (SELECT max(c2.gen) FROM ripresa.metric_key_cut c2
                         WHERE (c2.queue, c2.task, c2.version) = (c.queue, c.task, c.version))
        UNION ALL
        SELECT p.queue, p.task, p.version, x.state, x.n FROM ripresa.metric_pending p
         CROSS JOIN LATERAL (VALUES ('scheduled', p.scheduled), ('ready', p.ready), ('held', p.held),
                                    ('running', p.running), ('waiting', p.waiting), ('quarantined', p.quarantined)) AS x(state, n)
         WHERE p.version > 0 AND p.round = (SELECT gen + 1 FROM pub)
           AND p.batch = (SELECT max(p2.batch) FROM ripresa.metric_pending p2
                           WHERE (p2.round, p2.queue, p2.task, p2.version) = (p.round, p.queue, p.task, p.version))),
      g AS (
        SELECT queue, task, version, state, sum(n) AS n FROM d
         WHERE state IN ('scheduled', 'ready', 'held', 'running', 'waiting', 'quarantined')
         GROUP BY 1, 2, 3, 4),
      t AS (
        SELECT queue, task, handler_version AS version, state, count(*) AS n FROM ripresa.tasks
         WHERE state IN ('scheduled', 'ready', 'held', 'running', 'waiting', 'quarantined')
         GROUP BY 1, 2, 3, 4)
      SELECT coalesce(g.queue, t.queue) AS queue, coalesce(g.task, t.task) AS task,
             coalesce(g.version, t.version) AS version, coalesce(g.state, t.state) AS state,
             coalesce(g.n, 0) AS gauge, coalesce(t.n, 0) AS tasks
        FROM g FULL JOIN t ON (g.queue, g.task, g.version, g.state) = (t.queue, t.task, t.version, t.state)
       WHERE coalesce(g.n, 0) <> coalesce(t.n, 0)`,
      `SELECT d.id, d.queue, d.task, d.version, d.from_state, d.to_state FROM ripresa.metric_deltas d
        WHERE d.id < (SELECT low FROM ripresa.metric_published ORDER BY gen DESC LIMIT 1)`,
    ],
    requires: ['ripresa.metric_deltas', 'ripresa.metric_published', 'ripresa.metric_key_cut', 'ripresa.metric_pending', 'ripresa.tasks'],
    source: `${spec}#m1--the-live-gauges-equal-the-table-e18`,
  },
  {
    // E11: a run's patches, its only rows at negative seqs. The checkpoints CHECK holds the first
    // query's rule (850_patches.sql); it's read anyway, so a dropped constraint shows. On an engine
    // before E11 no row is a patch or below seq 0, and all three find nothing.
    id: 'I10',
    title: "a run's patches are its only checkpoints at negative seqs, -1 to -n in the order taken, at most 1,000, each id once",
    violations: [
      `SELECT task_id, seq, kind FROM ripresa.checkpoints
        WHERE (kind = 'patch') <> (seq < 0) OR seq < -1000`,
      `SELECT task_id, count(*) AS patches, min(seq) AS lowest FROM ripresa.checkpoints
        WHERE seq < 0 GROUP BY task_id HAVING min(seq) <> -count(*)`,
      `SELECT task_id, name, count(*) AS times FROM ripresa.checkpoints
        WHERE kind = 'patch' GROUP BY task_id, name HAVING count(*) > 1`,
    ],
    requires: ['ripresa.checkpoints'],
    source: `${spec}#i10--a-runs-patches-e11`,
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
