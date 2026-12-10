import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import nodeCron, { type ScheduledTask } from 'node-cron';
import { BaseScheduler, Scheduler, SchedulerHost, scheduler } from '@leyyo/scheduler';
import { schedulerTesting } from '@leyyo/scheduler/testing';
import { schedulerSuite } from '@leyyo/scheduler-testing';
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

  test('[scheduler-t334] node-cron drain waits for every task after a destroy rejects', async () => {
    @Scheduler({ pattern: '* * * * *' })
    class OtherTickScheduler extends BaseScheduler {
      override run(): Promise<{ ok: boolean }> {
        return Promise.resolve({ ok: true });
      }
    }

    const timing = NodeCronProvider.create().scheduler({ closeTimeoutMs: 2000 }).attach();
    scheduler.mount({ jobs: [TickScheduler, OtherTickScheduler] });
    await scheduler.start();
    const first = timing.tasks.get('TickScheduler');
    const second = timing.tasks.get('OtherTickScheduler');
    assert.ok(first);
    assert.ok(second);
    const destroyFirst = first.destroy.bind(first);
    const destroySecond = second.destroy.bind(second);
    const entered = Promise.withResolvers<undefined>();
    const release = Promise.withResolvers<undefined>();
    const failure = vi.spyOn(first, 'destroy').mockImplementationOnce(async () => {
      await destroyFirst();
      throw new Error('task destroy failed after cleanup');
    });
    const slow = vi.spyOn(second, 'destroy').mockImplementationOnce(async () => {
      entered.resolve(undefined);
      await release.promise;
      await destroySecond();
    });
    let drained = false;
    const draining = scheduler.drain().then(() => {
      drained = true;
    });
    try {
      await entered.promise;
      await testTool.settle(20);
      assert.equal(drained, false);
    } finally {
      release.resolve(undefined);
      await draining;
      failure.mockRestore();
      slow.mockRestore();
    }
    assert.equal(timing.tasks.size, 0);
  });

  test('[scheduler-t335] a node-cron task start rejection fails lifecycle startup and rolls back tasks', async () => {
    const timing = NodeCronProvider.create().attach();
    timing.addJob({ id: 'extra', pattern: '* * * * *', timezone: 'UTC', due: () => undefined });
    const create = nodeCron.createTask.bind(nodeCron);
    const destroyed = new Set<string | undefined>();
    const tasks = vi.spyOn(nodeCron, 'createTask').mockImplementation((...args) => {
      const task = create(...args);
      const destroy = task.destroy.bind(task);
      vi.spyOn(task, 'destroy').mockImplementation(async () => {
        await destroy();
        destroyed.add(task.name);
      });
      if (task.name === 'TickScheduler') {
        vi.spyOn(task, 'start').mockImplementation(() => {
          const failed = Promise.reject(new Error('node-cron task refused start'));
          void failed.catch(() => undefined);
          return failed;
        });
      }
      return task;
    });
    const lifecycle = testTool.lifecycle([SchedulerHost, TickScheduler]);
    try {
      await assert.rejects(lifecycle.start(), /ready hook SchedulerHost.start failed/);
      assert.deepEqual(destroyed, new Set(['TickScheduler', 'extra']));
      assert.equal(timing.tasks.size, 0);
    } finally {
      if (lifecycle.state === 'running') {
        await lifecycle.stop();
      }
      tasks.mockRestore();
    }
  });

  test('[scheduler-t336] draining a pending node-cron start destroys the task after the start settles', async () => {
    const timing = NodeCronProvider.create().attach();
    timing.addJob({ id: 'extra', pattern: '* * * * *', timezone: 'UTC', due: () => undefined });
    scheduler.mount({ jobs: [TickScheduler] });
    const entered = Promise.withResolvers<ScheduledTask>();
    const release = Promise.withResolvers<undefined>();
    const order: string[] = [];
    const create = nodeCron.createTask.bind(nodeCron);
    const tasks = vi.spyOn(nodeCron, 'createTask').mockImplementationOnce((...args) => {
      const task = create(...args);
      const start = task.start.bind(task);
      const destroy = task.destroy.bind(task);
      vi.spyOn(task, 'start').mockImplementationOnce(async () => {
        entered.resolve(task);
        await release.promise;
        await start();
        order.push('started');
      });
      vi.spyOn(task, 'destroy').mockImplementationOnce(async () => {
        await destroy();
        order.push('destroyed');
      });
      return task;
    });
    const starting = scheduler.start();
    const task = await entered.promise;
    const draining = scheduler.drain();
    try {
      release.resolve(undefined);
      await Promise.all([starting, draining]);
      assert.deepEqual(order, ['started', 'destroyed']);
      assert.equal(tasks.mock.calls.length, 1);
      assert.equal(timing.tasks.size, 0);
    } finally {
      release.resolve(undefined);
      await Promise.allSettled([starting, draining]);
      await task.destroy();
      tasks.mockRestore();
    }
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
