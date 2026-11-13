// What a soak saw: counts by feature, fault and outcome, recent events, and violations. The first
// violation aborts the soak (`signal`): a failing check stops it at once.

export interface Violation {
  /** The check that failed: `ledger`, `catalog`, `outcome`, `stuck`, ... */
  readonly check: string;
  readonly at: string;
  readonly message: string;
  /** The exact evidence: rows, task ids, log lines. */
  readonly evidence?: unknown;
}

export interface JournalEvent {
  readonly at: string;
  readonly text: string;
}

const MAX_EVENTS = 400;

export class Journal {
  readonly startedAt = Date.now();
  readonly #counts = new Map<string, number>();
  readonly #violations: Violation[] = [];
  readonly #events: JournalEvent[] = [];
  readonly #abort = new AbortController();
  readonly #log: (line: string) => void;

  constructor(log: (line: string) => void = () => {}) {
    this.#log = log;
  }

  /** Aborts at the first violation. */
  get signal(): AbortSignal {
    return this.#abort.signal;
  }

  get violations(): readonly Violation[] {
    return this.#violations;
  }

  get events(): readonly JournalEvent[] {
    return this.#events;
  }

  count(name: string, by = 1): void {
    this.#counts.set(name, (this.#counts.get(name) ?? 0) + by);
  }

  get(name: string): number {
    return this.#counts.get(name) ?? 0;
  }

  /** Counts whose name starts with `prefix`, the prefix taken off, sorted by name. */
  counts(prefix = ''): Record<string, number> {
    const out: Record<string, number> = {};
    for (const [name, n] of [...this.#counts].sort(([a], [b]) => a.localeCompare(b))) {
      if (name.startsWith(prefix)) out[name.slice(prefix.length)] = n;
    }
    return out;
  }

  /** A recent event, for the report and the failure's context (the last 400 are kept). */
  note(text: string): void {
    const event = { at: new Date().toISOString(), text };
    this.#events.push(event);
    if (this.#events.length > MAX_EVENTS) this.#events.splice(0, this.#events.length - MAX_EVENTS);
    this.#log(`${event.at.slice(11, 23)} ${text}`);
  }

  /** Records a violation and stops the soak. */
  violate(check: string, message: string, evidence?: unknown): void {
    const violation: Violation = { check, at: new Date().toISOString(), message, ...(evidence === undefined ? {} : { evidence }) };
    this.#violations.push(violation);
    this.note(`VIOLATION ${check}: ${message}`);
    this.#abort.abort(new Error(`${check}: ${message}`));
  }
}
