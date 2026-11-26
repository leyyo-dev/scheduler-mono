import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { BaseScheduler, Scheduler, scheduler } from '@leyyo/scheduler';
import { schedulerTesting } from '@leyyo/scheduler/testing';
import { schedulerSuite } from '@leyyo/scheduler/testing/suite';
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

describe('croner with the scheduler', () => {
  test('[scheduler-t163] runs a job on its pattern, once per second', async () => {
    CronerProvider.create().attach();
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

  test('[scheduler-t164] croner options Leyyo owns are left out; native holds the croner jobs', async () => {
    const timing = CronerProvider.create()
      .croner({ timezone: 'Asia/Tokyo', protect: true })
      .attach();
    scheduler.mount({ jobs: [TickScheduler] });
    await scheduler.start();
    const cron = timing.native.get('TickScheduler');
    assert.equal(cron?.getPattern(), '* * * * * *');
    assert.equal(cron.options.timezone, 'UTC');
    assert.equal(cron.options.protect, false);
    await scheduler.drain();
    assert.equal(timing.native.size, 0);
  });
});
