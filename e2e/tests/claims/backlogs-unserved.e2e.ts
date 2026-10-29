// E04: backlogs of handler versions no worker serves (backlog-shapes.ts has the measurements).

import { test } from '../../fixtures/index.ts';
import { backlogTests } from './backlog-shapes.ts';

test.describe('constant-cost claims', () => {
  backlogTests(['of a version no worker serves', 'of a version no worker serves, older than any starvation window']);
});
