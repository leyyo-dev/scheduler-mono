import { memorySchedulerStore } from '@leyyo/scheduler';
import { schedulerStoreSuite } from '@leyyo/scheduler/testing/suite';

schedulerStoreSuite(4, async () => {
  const store = memorySchedulerStore();
  await store.open();
  return store;
});
