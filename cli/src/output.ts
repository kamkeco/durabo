// Human output: aligned tables, bounded counts, durations and times. Machine output (--json) is the
// command's document as it is, so nothing here touches it.

export interface Column<T> {
  readonly header: string;
  readonly value: (row: T) => string;
  readonly right?: boolean;
}

/** An aligned table with a header row; no trailing spaces. */
export function table<T>(rows: readonly T[], columns: ReadonlyArray<Column<T>>): string {
  const cells = rows.map((row) => columns.map((c) => c.value(row)));
  const widths = columns.map((c, i) => Math.max(c.header.length, ...cells.map((r) => (r[i] as string).length)));
  const line = (values: readonly string[]) =>
    values
      .map((v, i) => (columns[i]?.right ? v.padStart(widths[i] as number) : v.padEnd(widths[i] as number)))
      .join('  ')
      .trimEnd();
  return [line(columns.map((c) => c.header)), ...cells.map(line)].join('\n');
}

const NUMBER = new Intl.NumberFormat('en-US');

export function int(n: number): string {
  return NUMBER.format(n);
}

/** A bounded count: "10,000+" when the count stopped at its cap. */
export function bounded(c: { readonly count: number; readonly capped: boolean } | undefined): string {
  if (c === undefined) return '-';
  return c.capped ? `${int(c.count)}+` : int(c.count);
}

/** A duration in milliseconds: "850 ms", "12 s", "5 min 3 s", "2 h 10 min", "3 d 4 h". */
export function duration(ms: number): string {
  if (!Number.isFinite(ms)) return '?';
  const abs = Math.abs(ms);
  if (abs < 1000) return `${Math.round(ms)} ms`;
  const s = Math.floor(abs / 1000);
  if (s < 60) return `${s} s`;
  const m = Math.floor(s / 60);
  if (m < 60) return s % 60 ? `${m} min ${s % 60} s` : `${m} min`;
  const h = Math.floor(m / 60);
  if (h < 48) return m % 60 ? `${h} h ${m % 60} min` : `${h} h`;
  const d = Math.floor(h / 24);
  return h % 24 ? `${d} d ${h % 24} h` : `${d} d`;
}

/** An ISO time from the engine (ripresa.iso: UTC, microseconds), to the second: "2030-01-01 00:00:05Z". */
export function time(iso: string | null | undefined): string {
  if (iso === null || iso === undefined) return '-';
  const m = /^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2}:\d{2})/.exec(iso);
  return m ? `${m[1]} ${m[2]}Z` : iso;
}

/** A value for a table cell or a detail line: '-' for nothing. */
export function text(value: unknown): string {
  if (value === null || value === undefined || value === '') return '-';
  if (typeof value === 'string') return value;
  return JSON.stringify(value);
}

/** JSON for a human reader, cut at `max` characters with a note. */
export function excerpt(value: unknown, max = 2000): string {
  const json = JSON.stringify(value);
  if (json === undefined) return '-';
  return json.length <= max ? json : `${json.slice(0, max)}… (${int(json.length)} characters; --json shows all)`;
}

/** Cursors travel as one opaque, shell-safe word. */
export function encodeCursor(next: unknown): string {
  return Buffer.from(JSON.stringify(next), 'utf8').toString('base64url');
}

export function decodeCursor(word: string): unknown {
  if (!/^[A-Za-z0-9_-]+$/.test(word)) throw new Error('not base64url');
  return JSON.parse(Buffer.from(word, 'base64url').toString('utf8'));
}
