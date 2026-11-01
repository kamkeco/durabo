// Warnings, the CLI's own and those Node and the libraries under it emit, collected for main.ts to
// print once at the end: with --json, a "warnings" array in the one JSON object stderr holds; else
// one `ripresa: warning:` line each. Nothing else writes to stderr.

const pending: string[] = [];

/** Adds a warning, on one line, once. */
export function warn(message: string): void {
  const line = message.replace(/\s*\n\s*/g, ' ').trim();
  if (line !== '' && !pending.includes(line)) pending.push(line);
}

/** The warnings so far, which are then printed and gone. */
export function takeWarnings(): string[] {
  return pending.splice(0);
}

/** Process warnings (node-postgres's security warnings, deprecations) become the CLI's. */
export function captureProcessWarnings(): void {
  process.removeAllListeners('warning');
  process.on('warning', (warning: Error) => warn(warning.message));
}
