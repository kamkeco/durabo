// The checkpoint-kind convention (review 6, R6-7). Every lease-owned call holds a stored checkpoint
// to its kind's schema with ripresa.corrupt_checkpoint before it returns it or acts on it, and the
// epics that add kinds each replace a function to check theirs: E06's 500_waits.sql replaces
// check_checkpoint_value, E08's 700_transactions.sql replaces corrupt_checkpoint. A later file that
// replaced either one without the kinds before it would stop checking them, and no structural check
// would notice. So this reads the kinds from the ripresa.checkpoints CHECK constraint and, for each,
// stores a valid sample and one that passes the value profile but not the kind's own schema:
// corrupt_checkpoint must answer null for the first and an error for the second. A kind this table
// doesn't list fails the test: give it its samples here, and its schema in the engine.

import { expect, test } from '../../fixtures/index.ts';

const UUID = '"01a18a66-04b5-78ba-bcfb-9bf7d2ce14d2"';

interface Samples {
  /** A value of the kind's schema, as JSON text. */
  readonly valid: string;
  /** A value in the value profile that the kind's schema refuses; absent while the kind has none. */
  readonly invalid?: string;
  /** A value outside the value profile, for a kind that is held to nothing else yet. */
  readonly outside?: string;
}

const KINDS: Record<string, Samples> = {
  step: { valid: '{"ok": {"rows": 1}}', invalid: '{"ok": 1, "error": {"type": "Boom", "message": "boom"}}' },
  sleep: { valid: '{"wake_at": "2030-01-01T00:00:00Z"}', invalid: '{"wake_at": "tomorrow"}' },
  wait: {
    valid: '{"outcome": "value", "value": {"mode": "first", "count": 1, "index": 0}}',
    invalid: '{"outcome": "value", "value": {"mode": "all", "count": 0}}',
  },
  spawn: { valid: `{"task_id": ${UUID}, "created": true}`, invalid: `{"task_id": ${UUID}, "created": "yes"}` },
  send: { valid: '{"task_id": null, "delivery": "not_found"}', invalid: `{"task_id": ${UUID}, "delivery": "lost"}` },
  receive: { valid: '{"outcome": "value", "value": {"any": ["payload", 1]}}', invalid: '{"outcome": "late"}' },
  // E11's kind: patched writes {"seq": <k>} at the run's negative seqs (850_patches.sql).
  patch: { valid: '{"seq": 3}', invalid: '{"seq": "three"}' },
  transaction: { valid: '{"ok": {"debited": 1}}', invalid: '{"error": {"type": "Boom"}}' },
  // E22's kind: log_append writes {"from": <position>, "count": <1 to 100>} (320_logs.sql).
  log: { valid: '{"from": 40, "count": 2}', invalid: '{"from": 0, "count": 101}' },
};

type Which = 'valid' | 'invalid' | 'outside';

test.describe('checkpoint kinds', () => {
  test("every kind the checkpoints table allows is held to its schema by corrupt_checkpoint: a valid sample passes, one in the value profile but outside the kind's schema is corrupt", async ({ db, invariants }) => {
    invariants.optOut('stores a valid and a corrupt sample of every checkpoint kind directly, on tasks without the attempts or waits the engine would write behind them', ['I2', 'I3', 'I4', 'I8']);
    const constraints = await db.query<{ def: string }>(
      // The list of kinds (E11's checkpoints_seq_check names kind too, for patch's seqs).
      "select pg_get_constraintdef(oid) as def from pg_constraint where conrelid = 'ripresa.checkpoints'::regclass and contype = 'c' and pg_get_constraintdef(oid) ~ '\\mkind = ANY'",
    );
    expect(constraints).toHaveLength(1);
    const allowed = [...(constraints[0]?.def ?? '').matchAll(/'([^']+)'::text/g)].map((m) => m[1] ?? '').sort();
    // A kind the constraint allows and this table doesn't list (or the reverse) fails here.
    expect(allowed).toEqual(Object.keys(KINDS).sort());

    const { task_id: id } = await db.one<{ task_id: string }>("select task_id from ripresa_v1.enqueue('q', 'job', '{}', '{}')");
    const samples: { kind: string; which: Which; value: string }[] = [];
    for (const kind of allowed) {
      const of = KINDS[kind];
      if (of === undefined) throw new Error(`no samples for kind ${kind}`);
      for (const which of ['valid', 'invalid', 'outside'] as const) {
        const value = of[which];
        if (value !== undefined) samples.push({ kind, which, value });
      }
    }
    // A patch lives at the run's negative seqs (-1, -2, ...: E11), every other kind at 0 or more.
    let patches = 0;
    const seqs = samples.map(({ kind }, i) => (kind === 'patch' ? -++patches : i));
    for (const [i, { kind, which, value }] of samples.entries()) {
      if (which === 'invalid') {
        // In the value profile, so only the kind's own schema can refuse it (this raises otherwise).
        await db.query("select ripresa.check_json('value', $1::jsonb)", [value]);
      }
      await db.query(
        'insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at) values ($1, $2, $3, $4, $5::jsonb, 1, clock_timestamp())',
        [id, seqs[i], kind, `${kind} ${which}`, value],
      );
    }
    const found = await db.query<{ seq: number; error: unknown }>(
      'select c.seq, ripresa.corrupt_checkpoint(c) as error from ripresa.checkpoints as c where c.task_id = $1',
      [id],
    );
    const bySeq = new Map(found.map(({ seq, error }) => [seq, error]));
    expect(found).toHaveLength(samples.length);
    expect(samples.map(({ kind, which }, i) => ({ kind, which, error: bySeq.get(seqs[i] as number) }))).toEqual(
      samples.map(({ kind, which }, i) => ({
        kind,
        which,
        error:
          which === 'valid'
            ? null
            : {
                type: 'corrupt_checkpoint',
                message: expect.stringMatching(new RegExp(`^checkpoints\\[${seqs[i]}\\]\\.value`)),
                seq: seqs[i],
                kind,
                name: `${kind} ${which}`,
              },
      })),
    );
  });
});
