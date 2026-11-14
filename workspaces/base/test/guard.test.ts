import { guardSuite } from '@leyyo/test/vitest';

guardSuite(7, '@leyyo/scheduler', () => import('@leyyo/scheduler'));
