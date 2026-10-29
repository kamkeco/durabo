// E04: backlogs of due and future work (backlog-shapes.ts has the measurements).

import { test } from '../../fixtures/index.ts';
import { backlogTests } from './backlog-shapes.ts';

test.describe('constant-cost claims', () => {
  backlogTests(['due', 'due tomorrow', 'due tomorrow at a higher priority']);
});
