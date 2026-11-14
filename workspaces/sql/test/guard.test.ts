import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/scheduler-sql', () => import('@leyyo/scheduler-sql'));
