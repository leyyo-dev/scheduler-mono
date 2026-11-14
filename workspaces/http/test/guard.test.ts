import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/scheduler-http', () => import('@leyyo/scheduler-http'));
