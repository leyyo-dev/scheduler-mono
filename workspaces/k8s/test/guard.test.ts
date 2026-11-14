import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/scheduler-k8s', () => import('@leyyo/scheduler-k8s'));
