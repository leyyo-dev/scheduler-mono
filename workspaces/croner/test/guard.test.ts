import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/scheduler-croner', () => import('@leyyo/scheduler-croner'));
