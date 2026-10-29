// The seeded scenario runner: a small model-based test (accounts in PostgreSQL against a model in
// the test) shows the shape later model-based and soak tests take, and that a seed replays a run.

import { expect, test, type TestDb } from '../../fixtures/index.ts';
import type { InvariantChecks } from '../../support/invariants.ts';
import { type Operation, runScenario, ScenarioFailure, SEED_ENV, STEPS_ENV } from '../../support/random.ts';
import { rejection } from '../../support/wait.ts';

const ACCOUNTS = 4;

interface Bank {
  readonly db: TestDb;
  /** The model: what each balance must be. */
  readonly balances: number[];
}

async function openBank(db: TestDb, invariants: InvariantChecks): Promise<Bank> {
  await db.query('drop table if exists accounts');
  await db.query('create table public.accounts (id int primary key, balance int not null check (balance >= 0))');
  await db.query(`insert into public.accounts select id, 100 from generate_series(0, ${ACCOUNTS - 1}) id`);
  if (!invariants.all.some((inv) => inv.id === 'BANK-1')) {
    invariants.add({ id: 'BANK-1', title: 'no account is overdrawn', violations: 'select * from public.accounts where balance < 0' });
  }
  return { db, balances: Array.from({ length: ACCOUNTS }, () => 100) };
}

const deposit: Operation<Bank> = {
  name: 'deposit',
  async run({ rng, state, note }) {
    const id = rng.int(0, ACCOUNTS - 1);
    const amount = rng.int(1, 50);
    note(`${amount} into ${id}`);
    await state.db.query('update public.accounts set balance = balance + $2 where id = $1', [id, amount]);
    state.balances[id] = (state.balances[id] as number) + amount;
  },
};

const withdraw: Operation<Bank> = {
  name: 'withdraw',
  weight: 2,
  enabled: (state) => state.balances.some((balance) => balance > 0),
  async run({ rng, state, note }) {
    const id = rng.pick(state.balances.flatMap((balance, i) => (balance > 0 ? [i] : [])));
    const amount = rng.int(1, state.balances[id] as number);
    note(`${amount} from ${id}`);
    const rows = await state.db.query('update public.accounts set balance = balance - $2 where id = $1 and balance >= $2 returning id', [id, amount]);
    if (rows.length !== 1) throw new Error(`withdrawal of ${amount} from ${id} was refused`);
    state.balances[id] = (state.balances[id] as number) - amount;
  },
};

const transfer: Operation<Bank> = {
  name: 'transfer',
  weight: 3,
  enabled: (state) => state.balances.some((balance) => balance > 0),
  async run({ rng, state, note }) {
    const from = rng.pick(state.balances.flatMap((balance, i) => (balance > 0 ? [i] : [])));
    const to = rng.pick([...Array(ACCOUNTS).keys()].filter((i) => i !== from));
    const amount = rng.int(1, state.balances[from] as number);
    note(`${amount} from ${from} to ${to}`);
    await state.db.query(
      `begin; update public.accounts set balance = balance - ${amount} where id = ${from};
              update public.accounts set balance = balance + ${amount} where id = ${to}; commit`,
    );
    state.balances[from] = (state.balances[from] as number) - amount;
    state.balances[to] = (state.balances[to] as number) + amount;
  },
};

/** A bug: takes a fee in the database that the model doesn't know about. */
const skim: Operation<Bank> = {
  name: 'skim',
  weight: 0.3,
  enabled: (state) => state.balances.some((balance) => balance > 0),
  async run({ rng, state, note }) {
    const id = rng.pick(state.balances.flatMap((balance, i) => (balance > 0 ? [i] : [])));
    note(`1 from ${id}, unrecorded`);
    await state.db.query('update public.accounts set balance = balance - 1 where id = $1', [id]);
  },
};

function checkAgainstModel(invariants: InvariantChecks) {
  return async ({ state }: { state: Bank }): Promise<void> => {
    const rows = await state.db.query<{ balance: number }>('select balance from public.accounts order by id');
    const actual = rows.map((row) => row.balance);
    if (JSON.stringify(actual) !== JSON.stringify(state.balances)) {
      throw new Error(`the database has ${JSON.stringify(actual)}, the model ${JSON.stringify(state.balances)}`);
    }
    await invariants.expectHold();
  };
}

test('a seed replays the same scenario, and the database follows the model at every step', async ({ db, invariants }) => {
  const traces: string[] = [];
  const lines: string[] = [];
  for (let run = 0; run < 2; run += 1) {
    const result = await runScenario({
      name: 'bank transfers',
      seed: 0xc0ffee,
      steps: 60,
      state: await openBank(db, invariants),
      operations: [deposit, withdraw, transfer],
      check: checkAgainstModel(invariants),
      log: (line) => lines.push(line),
    });
    expect(result.seed).toBe(0xc0ffee);
    expect(result.steps).toBe(60);
    expect([...new Set(result.trace.map((entry) => entry.op))].sort()).toEqual(['deposit', 'transfer', 'withdraw']);
    traces.push(JSON.stringify(result.trace));
  }
  expect(traces[1]).toBe(traces[0]);
  expect(lines[0]).toBe('scenario "bank transfers": seed 12648430, 60 steps; replay with RIPRESA_E2E_SEED=12648430');
});

test('a failing step reports its seed, step and trace, and the seed fails the same way again', async ({ db, invariants }) => {
  const failures: ScenarioFailure[] = [];
  for (let run = 0; run < 2; run += 1) {
    const error = await rejection(
      runScenario({
        name: 'bank transfers with a bug',
        seed: 7,
        steps: 500,
        state: await openBank(db, invariants),
        operations: [deposit, withdraw, transfer, skim],
        check: checkAgainstModel(invariants),
        log: () => {},
      }),
    );
    expect(error instanceof ScenarioFailure).toBe(true);
    failures.push(error as ScenarioFailure);
  }
  const [first, second] = failures as [ScenarioFailure, ScenarioFailure];
  expect(first.op).toBe('skim');
  expect(first.message).toContain(`failed at step ${first.step} (skim), seed 7`);
  expect(first.message).toContain('reproduce: RIPRESA_E2E_SEED=7 scripts/e2e.sh --grep "bank transfers with a bug"');
  expect(first.message).toMatch(/#\d+ skim: 1 from \d, unrecorded {3}<- failed/);
  expect(first.message).toContain('cause: the database has');
  expect(second.step).toBe(first.step);
  expect(JSON.stringify(second.trace)).toBe(JSON.stringify(first.trace));
});

test('RIPRESA_E2E_SEED and RIPRESA_E2E_STEPS steer a run', async ({ db, invariants }) => {
  const saved = { seed: process.env[SEED_ENV], steps: process.env[STEPS_ENV] };
  const lines: string[] = [];
  try {
    process.env[SEED_ENV] = '0x2a';
    process.env[STEPS_ENV] = '5';
    const result = await runScenario({
      name: 'steered',
      steps: 1_000,
      state: await openBank(db, invariants),
      operations: [deposit, withdraw, transfer],
      check: checkAgainstModel(invariants),
      log: (line) => lines.push(line),
    });
    expect(result.seed).toBe(42);
    expect(result.steps).toBe(5);
    expect(lines).toEqual(['scenario "steered": seed 42 (from RIPRESA_E2E_SEED), 5 steps; replay with RIPRESA_E2E_SEED=42']);

    process.env[SEED_ENV] = 'forty-two';
    const error = await rejection(runScenario({ name: 'bad seed', steps: 1, state: {}, operations: [], log: () => {} }));
    expect(error.message).toContain('RIPRESA_E2E_SEED must be an integer from 0 to 4294967295 (decimal or 0x hex), got "forty-two"');
  } finally {
    for (const [name, value] of [
      [SEED_ENV, saved.seed],
      [STEPS_ENV, saved.steps],
    ] as const) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }
});
