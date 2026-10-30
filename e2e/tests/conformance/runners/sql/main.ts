// Entry point of the SQL reference runner: `node e2e/tests/conformance/runners/sql/main.ts`.
// It reads the suite's commands on stdin and answers on stdout (conformance/runner-protocol.md).

import { SqlRunner } from './runner.ts';

new SqlRunner();
