import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/scheduler-testing', () => import('@leyyo/scheduler-testing'));
