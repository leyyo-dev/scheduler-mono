// The shared tests of the scheduler packages. They need Vitest, so they live in this test-only
// package (a dev dependency); the fakes that need no Vitest stay in `@leyyo/scheduler/testing`.
import './leyyo/guard.ts';

export { schedulerStoreSuite, schedulerSuite } from './suite.ts';
