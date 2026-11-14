import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/scheduler-broker', () => import('@leyyo/scheduler-broker'));
