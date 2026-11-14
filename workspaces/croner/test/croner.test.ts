import { afterEach, describe, expect, it } from 'vitest';
import { BaseScheduler, Scheduler, scheduler } from '@leyyo/scheduler';
import { schedulerSuite, schedulerTesting } from '@leyyo/scheduler/testing';
import { CronerProvider } from '@leyyo/scheduler-croner';
import { testTool } from '@leyyo/core/testing';

schedulerSuite(2, (options) => CronerProvider.create().scheduler(options).attach());

@Scheduler({ pattern: '* * * * * *' })
class TickScheduler extends BaseScheduler {
  override run(): Promise<{ ok: boolean }> {
    return Promise.resolve({ ok: true });
  }
}

afterEach(() => {
  schedulerTesting.reset();
});

describe('[3.1] croner with the scheduler', () => {
  it('[3.1.1] runs a job on its pattern, once per second', async () => {
    CronerProvider.create().attach();
    scheduler.mount({ jobs: [TickScheduler] });
    await scheduler.start();
    await testTool.settle(2_300);
    await scheduler.drain();
    const { items } = await scheduler.history(TickScheduler);
    expect(items.length).toBeGreaterThanOrEqual(2);
    expect(new Set(items.map((r) => r.scheduledAt.getTime())).size).toBe(items.length);
    expect(items.every((r) => r.status === 'success' && r.trigger === 'schedule')).toBe(true);
  });

  it('[3.1.2] croner options Leyyo owns are left out; native holds the croner jobs', async () => {
    const timing = CronerProvider.create()
      .croner({ timezone: 'Asia/Tokyo', protect: true })
      .attach();
    scheduler.mount({ jobs: [TickScheduler] });
    await scheduler.start();
    const cron = timing.native.get('TickScheduler');
    expect(cron?.getPattern()).toBe('* * * * * *');
    expect(cron?.options.timezone).toBe('UTC');
    expect(cron?.options.protect).toBe(false);
    await scheduler.drain();
    expect(timing.native.size).toBe(0);
  });
});
