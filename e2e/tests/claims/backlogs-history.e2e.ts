// E04: backlogs of finished and waiting tasks (backlog-shapes.ts has the measurements).

import { test } from '../../fixtures/index.ts';
import { backlogTests } from './backlog-shapes.ts';

test.describe('constant-cost claims', () => {
  backlogTests(['of finished history', 'waiting']);
});
