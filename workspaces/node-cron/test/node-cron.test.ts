import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { BaseScheduler, Scheduler, scheduler } from '@leyyo/scheduler';
import { schedulerTesting } from '@leyyo/scheduler/testing';
import { schedulerSuite } from '@leyyo/scheduler/testing/suite';
import { NodeCronProvider } from '@leyyo/scheduler-node-cron';
import { testTool } from '@leyyo/core/testing';

schedulerSuite(2, (options) => NodeCronProvider.create().scheduler(options).attach());

@Scheduler({ pattern: '* * * * * *' })
class TickScheduler extends BaseScheduler {
  override run(): Promise<{ ok: boolean }> {
    return Promise.resolve({ ok: true });
  }
}

afterEach(() => {
  schedulerTesting.reset();
});

describe('node-cron with the scheduler', () => {
  test('[scheduler-t202] runs a job on its pattern, once per second', async () => {
    NodeCronProvider.create().attach();
    scheduler.mount({ jobs: [TickScheduler] });
    await scheduler.start();
    await testTool.settle(2_300);
    await scheduler.drain();
    const { items } = await scheduler.history(TickScheduler);
    assert.ok(items.length >= 2);
    assert.equal(new Set(items.map((r) => r.scheduledAt.getTime())).size, items.length);
    assert.equal(
      items.every((r) => r.status === 'success' && r.trigger === 'schedule'),
      true,
    );
  });

  test('[scheduler-t203] node-cron options Leyyo owns are left out; tasks hold the node-cron tasks', async () => {
    const timing = NodeCronProvider.create().nodeCron({ noOverlap: true, name: 'mine' }).attach();
    scheduler.mount({ jobs: [TickScheduler] });
    await scheduler.start();
    const task = timing.tasks.get('TickScheduler');
    assert.equal(task?.name, 'TickScheduler');
    assert.equal(task.getPattern(), '* * * * * *');
    await scheduler.drain();
    assert.equal(timing.tasks.size, 0);
  });
});
