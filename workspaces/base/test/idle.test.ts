import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { lifecycle } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { BaseScheduler, Scheduler, scheduler } from '@leyyo/scheduler';
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';
import { FakeTransport } from './fake.ts';

// No `@Scheduler` class at the top of this file: the process only imports the package, like a
// server that reads `SCHEDULER_COMMAND_CHANNELS` and the command types.

afterEach(async () => {
  if (lifecycle.state === 'running') {
    await lifecycle.stop();
  }
  lifecycle.$testReset();
  schedulerTesting.reset();
  vi.restoreAllMocks();
});

describe('importing the package', () => {
  test('[scheduler-t79] without a job and a timing provider the lifecycle starts nothing', async () => {
    const transport = new FakeTransport();
    scheduler.hook(transport);
    const timers = vi.spyOn(globalThis, 'setInterval');
    await lifecycle.start();
    await testTool.settle(20);
    assert.equal(scheduler.isConfigured, false);
    testMatch.same(scheduler.jobs, []);
    testMatch.same(transport.channels, [], 'no announced event');
    assert.equal(transport.handlers.size, 0, 'no command channel consumed');
    testMatch.same(
      timers.mock.calls.filter(([, ms]) => ms === 10_000),
      [],
      'no heartbeat',
    );
    await lifecycle.stop();
    testMatch.same(transport.channels, [], 'no drained event');
  });

  test('[scheduler-t80] with a timing provider and no job the scheduler starts', async () => {
    const transport = new FakeTransport();
    scheduler.hook(transport);
    const fake = ManualSchedulerProvider.create().attach();
    await lifecycle.start();
    // The announce waits for the start to complete (a poll of the lifecycle's predicate).
    await testTool.until(() => transport.channels.length > 0);
    assert.equal(scheduler.isConfigured, true);
    assert.equal(fake.isStarted, true);
    testMatch.same(transport.channels, ['scheduler.announced']);
    assert.equal(transport.handlers.size, 11);
    await lifecycle.stop();
    testMatch.same(transport.channels, ['scheduler.announced', 'scheduler.drained']);
  });

  test('[scheduler-t81] with a job and no timing provider the scheduler starts for manual runs', async () => {
    // Defined here, last: from now on the registry of this file knows a job.
    @Scheduler()
    class ManualScheduler extends BaseScheduler {
      override run(): Promise<{ ok: boolean }> {
        return Promise.resolve({ ok: true });
      }
    }
    const transport = new FakeTransport();
    scheduler.hook(transport);
    await lifecycle.start();
    await testTool.until(() => transport.channels.length > 0);
    testMatch.same(scheduler.jobs, ['ManualScheduler']);
    testMatch.same(transport.channels, ['scheduler.announced']);
    assert.equal((await schedulerTesting.run(ManualScheduler)).status, 'success');
  });
});
