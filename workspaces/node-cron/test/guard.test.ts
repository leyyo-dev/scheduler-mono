import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/scheduler-node-cron', () => import('@leyyo/scheduler-node-cron'));
