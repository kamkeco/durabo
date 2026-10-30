// User code that blocks the event loop, for the tests of what the SDK counts as an attempt's
// running work (STATUS, user callbacks are user code).

import { writeFileSync } from 'node:fs';

/** Writes `marker`, spins the CPU for `ms` without yielding, then writes `<marker>.late`. */
export function spinThenLate(marker: string, ms: number): void {
  writeFileSync(marker, 'spinning');
  const end = performance.now() + ms;
  while (performance.now() < end) {
    // spin
  }
  writeFileSync(`${marker}.late`, 'late');
}

/** What to spin on: the first log record whose text contains `match`. */
export interface SpinSpec {
  readonly match: string;
  readonly ms: number;
  readonly marker: string;
}

/**
 * A ConsoleLogger's `write` that prints every line to stderr and, on the first that contains
 * `match`, runs spinThenLate(marker, ms).
 */
export function spinningWrite(spec: SpinSpec): (line: string) => void {
  let spun = false;
  return (line) => {
    process.stderr.write(`${line}\n`);
    if (spun || !line.includes(spec.match)) return;
    spun = true;
    spinThenLate(spec.marker, spec.ms);
  };
}
