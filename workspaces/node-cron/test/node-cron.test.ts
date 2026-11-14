import { afterEach, describe, expect, it } from 'vitest';
import { BaseScheduler, Scheduler, scheduler } from '@leyyo/scheduler';
import { schedulerSuite, schedulerTesting } from '@leyyo/scheduler/testing';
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

describe('[3.1] node-cron with the scheduler', () => {
  it('[3.1.1] runs a job on its pattern, once per second', async () => {
    NodeCronProvider.create().attach();
    scheduler.mount({ jobs: [TickScheduler] });
    await scheduler.start();
    await testTool.settle(2_300);
    await scheduler.drain();
    const { items } = await scheduler.history(TickScheduler);
    expect(items.length).toBeGreaterThanOrEqual(2);
    expect(new Set(items.map((r) => r.scheduledAt.getTime())).size).toBe(items.length);
    expect(items.every((r) => r.status === 'success' && r.trigger === 'schedule')).toBe(true);
  });

  it('[3.1.2] node-cron options Leyyo owns are left out; tasks hold the node-cron tasks', async () => {
    const timing = NodeCronProvider.create().nodeCron({ noOverlap: true, name: 'mine' }).attach();
    scheduler.mount({ jobs: [TickScheduler] });
    await scheduler.start();
    const task = timing.tasks.get('TickScheduler');
    expect(task?.name).toBe('TickScheduler');
    expect(task?.getPattern()).toBe('* * * * * *');
    await scheduler.drain();
    expect(timing.tasks.size).toBe(0);
  });
});
