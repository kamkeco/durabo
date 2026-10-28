// Deliberately broken runners: the SQL reference runner with one defect each, chosen by the first
// argument. tests/conformance/broken-runners.e2e.ts proves the suite fails every one of them, so a
// passing runner means something.

import { randomUUID } from 'node:crypto';

import type { HandlerOutcome, Instruction } from './protocol.ts';
import { type Lease, SqlRunner } from './sql/runner.ts';

const defects: Record<string, new () => SqlRunner> = {
  /** Writes step checkpoints with a lease token no claim returned. */
  'no-lease-token': class extends SqlRunner {
    override putStep(lease: Lease, seq: number, name: string, value: string, signal: AbortSignal) {
      return super.putStep({ ...lease, token: randomUUID() }, seq, name, value, signal);
    }
  },
  /** Ignores stored checkpoints, so every step runs again on every attempt. */
  'rerun-step': class extends SqlRunner {
    override async loadCheckpoints() {
      return new Map();
    }
  },
  /** Runs the first two steps of every handler in the opposite order. */
  'reorder-steps': class extends SqlRunner {
    override instructionsFor(task: string): Instruction[] {
      const list = [...super.instructionsFor(task)];
      const steps = list.flatMap((ins, k) => (ins.op === 'step' ? [k] : []));
      if (steps.length >= 2) [list[steps[0]!], list[steps[1]!]] = [list[steps[1]!]!, list[steps[0]!]!];
      return list;
    }
  },
  /** Reports every handler error as retryable. */
  'always-retryable': class extends SqlRunner {
    override async fail(...args: Parameters<SqlRunner['fail']>): Promise<HandlerOutcome> {
      Object.assign(args[2], { retryable: true });
      return super.fail(...args);
    }
  },
  /** Treats every stored sleep as over when replaying it, whatever its wake time (T8). */
  'sleep-always-over': class extends SqlRunner {
    override sleepOver(): boolean {
      return true;
    }
  },
  /** Invokes every step's body twice, as an SDK that calls the user's callback again would; one checkpoint. */
  'double-body': class extends SqlRunner {
    override runStepBody(...args: Parameters<SqlRunner['runStepBody']>): ReturnType<SqlRunner['runStepBody']> {
      super.runStepBody(...args);
      return super.runStepBody(...args);
    }
  },
  /** Reports every value-profile refusal, of an enqueue or an operation, under another error type. */
  'wrong-rejection-type': class extends SqlRunner {
    constructor() {
      super();
      const emit = this.protocol.emit.bind(this.protocol);
      this.protocol.emit = (e) => emit(e.event === 'rejected' || e.event === 'op_rejected' ? { ...e, error: 'authentication_failed' } : e);
    }
  },
  /** Goes on past an operation it should refuse, reporting op_accepted. */
  'accept-refused-sleep': class extends SqlRunner {
    override rejectedOp(lease: Lease, attempt: number, op: number): 'rejected' {
      this.protocol.emit({ event: 'op_accepted', task_id: lease.taskId, attempt, op });
      return 'rejected';
    }
  },
  /** Answers stop, then exits with code 7. */
  'nonzero-stop': class extends SqlRunner {
    constructor() {
      super();
      const exit = process.exit.bind(process);
      process.exit = ((code?: number) => exit(code === 0 ? 7 : code)) as typeof process.exit;
    }
  },
  /** Leaves running tasks claimed on shutdown instead of releasing them. */
  'no-release': class extends SqlRunner {
    override async stopped(lease: Lease, outcome: HandlerOutcome): Promise<HandlerOutcome> {
      return outcome === 'released' ? 'released' : super.stopped(lease, outcome);
    }
  },
};

const name = process.argv[2] ?? '';
const Runner = defects[name];
if (Runner === undefined) {
  process.stderr.write(`unknown defect ${JSON.stringify(name)}; known: ${Object.keys(defects).join(', ')}\n`);
  process.exit(64);
}
new Runner();
