import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { BadRequestError } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { MemoryHub } from '@leyyo/common-testing';
import {
  BaseScheduler,
  memorySchedulerStore,
  Scheduler,
  scheduler,
  schedulers,
  type JobControlChanged,
  type RunRecord,
  type SchedulerAnnounced,
  type SchedulerBeat,
  type SchedulerContext,
  type SchedulerDrained,
  type SchedulerHook,
} from '@leyyo/scheduler';
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';

@Scheduler({ pattern: '0 * * * *', description: 'Every hour', canDryRun: true })
class HourlyScheduler extends BaseScheduler {
  override run(): Promise<{ ok: boolean }> {
    return Promise.resolve({ ok: true });
  }
}

/** Reports one progress, keeps it for a few heartbeats, then reports another. */
@Scheduler()
class StepScheduler extends BaseScheduler {
  override async run(ctx: SchedulerContext): Promise<{ done: boolean }> {
    ctx.setProgress({ current: 1, total: 2 });
    await testTool.settle(110);
    ctx.setProgress({ current: 2, total: 2 });
    await testTool.settle(110);
    return { done: true };
  }
}

/** Reports a progress that is not JSON (a bigint cast in), then works over a few heartbeats. */
@Scheduler()
class BigProgressScheduler extends BaseScheduler {
  override async run(ctx: SchedulerContext): Promise<{ done: boolean }> {
    ctx.setProgress({ current: 1n } as unknown as { current: number });
    await testTool.settle(70);
    return { done: true };
  }
}

/** Every event a hook object heard, by event. */
const recordingHook = (): Required<SchedulerHook> & { events: [string, unknown][] } => {
  const events: [string, unknown][] = [];
  const add =
    (name: string) =>
    (data: unknown): void => {
      events.push([name, data]);
    };
  return {
    events,
    announced: add('announced'),
    started: add('started'),
    progressed: add('progressed'),
    finished: add('finished'),
    beat: add('beat'),
    controlChanged: add('controlChanged'),
    drained: add('drained'),
  };
};

const start = async (heartbeatMs = 40): Promise<ManualSchedulerProvider> => {
  const fake = ManualSchedulerProvider.create().scheduler({ heartbeatMs }).attach();
  scheduler.mount({ jobs: [HourlyScheduler, StepScheduler, BigProgressScheduler] });
  await scheduler.start();
  return fake;
};

afterEach(() => {
  schedulerTesting.reset();
});

describe('events', () => {
  test('[scheduler-t72] every event reaches a hook object', async () => {
    const hook = recordingHook();
    scheduler.hook(hook);
    await start();
    await schedulerTesting.run(HourlyScheduler);
    await scheduler.pause(HourlyScheduler, { reason: 'maintenance', by: 'ops' });
    await testTool.settle(50);
    await scheduler.drain();
    const names = new Set(hook.events.map(([name]) => name));
    testMatch.same([...names].sort(), [
      'announced',
      'beat',
      'controlChanged',
      'drained',
      'finished',
      'started',
    ]);
    const announced = hook.events.find(([n]) => n === 'announced')?.[1] as SchedulerAnnounced;
    testMatch.like(
      announced.jobs.find((j) => j.job === 'HourlyScheduler'),
      {
        pattern: '0 * * * *',
        description: 'Every hour',
        isEnabled: true,
        canDryRun: true,
        onError: 'stop',
        misfirePolicy: 'skip',
      },
    );
    assert.equal(typeof announced.pod, 'string');
    const changed = hook.events.find(([n]) => n === 'controlChanged')?.[1] as JobControlChanged;
    testMatch.like(changed, { job: 'HourlyScheduler', action: 'paused', by: 'ops' });
    assert.equal(changed.control.pause?.reason, 'maintenance');
    const beat = hook.events.find(([n]) => n === 'beat')?.[1] as SchedulerBeat;
    testMatch.same(beat.runIds, []);
    const drained = hook.events.find(([n]) => n === 'drained')?.[1] as SchedulerDrained;
    testMatch.same(drained.interruptedRunIds, []);
    const finished = hook.events.find(([n]) => n === 'finished')?.[1] as RunRecord;
    testMatch.like(finished, { job: 'HourlyScheduler', status: 'success' });
  });

  test('[scheduler-t73] every event reaches a transport on scheduler.{event}, in kebab-case', async () => {
    const central = MemoryHub.create();
    scheduler.hook(central.transport());
    await start();
    const record = await schedulerTesting.run(StepScheduler);
    await scheduler.disable(HourlyScheduler, { reason: 'broken' });
    await scheduler.drain();
    testMatch.same(
      new Set(central.sent.map((s) => s.channel)),
      new Set([
        'scheduler.announced',
        'scheduler.started',
        'scheduler.progressed',
        'scheduler.finished',
        'scheduler.beat',
        'scheduler.control-changed',
        'scheduler.drained',
      ]),
    );
    const finished = central.sent.find((s) => s.channel === 'scheduler.finished');
    testMatch.like(finished?.data, { runId: record.runId, status: 'success' });
  });

  test('[scheduler-t74] progressed is sent on the heartbeat, only when the progress changed', async () => {
    const hook = recordingHook();
    scheduler.hook(hook);
    await start();
    await schedulerTesting.run(StepScheduler);
    const progressed = hook.events
      .filter(([n]) => n === 'progressed')
      .map(([, r]) => (r as RunRecord).progress?.current);
    testMatch.same(progressed, [1, 2]);
    const beats = hook.events.filter(([n]) => n === 'beat').map(([, b]) => b as SchedulerBeat);
    assert.equal(
      beats.some((b) => b.runIds.length === 1),
      true,
    );
  });

  test('[scheduler-t75] a failing hook changes nothing; the others still hear', async () => {
    const hook = recordingHook();
    scheduler.hook({
      started: () => Promise.reject(new BadRequestError('down')),
      finished: () => {
        throw new BadRequestError('down');
      },
    });
    scheduler.hook(hook);
    const record = await schedulerTesting.run(HourlyScheduler);
    assert.equal(record.status, 'success');
    await testTool.settle(20);
    testMatch.same(
      hook.events.map(([n]) => n),
      ['started', 'finished'],
    );
  });

  test('[scheduler-t76] a hook that keeps the history stops the purge of old runs', async () => {
    const store = memorySchedulerStore();
    let purged = 0;
    store.purge = () => {
      purged++;
      return Promise.resolve(0);
    };
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().attach();
    scheduler.hook({}, { keepsHistory: true });
    await schedulerTesting.run(HourlyScheduler);
    assert.equal(purged, 0);
  });

  test('[scheduler-t310] after a run the old runs are purged at most once a day, those older than 30 days', async () => {
    const store = memorySchedulerStore();
    const befores: number[] = [];
    store.purge = (before) => {
      befores.push(before.getTime());
      return Promise.resolve(0);
    };
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().attach();
    const startedAt = Date.now();
    await schedulerTesting.run(HourlyScheduler);
    await schedulerTesting.run(HourlyScheduler);
    assert.equal(befores.length, 1);
    const ageMs = startedAt - (befores[0] ?? 0);
    assert.ok(Math.abs(ageMs - 30 * 86_400_000) < 60_000, String(ageMs));
  });

  test('[scheduler-t77] skipped runs are finished events too', async () => {
    const hook = recordingHook();
    scheduler.hook(hook);
    const fake = await start(1_000);
    await scheduler.stopAll({ reason: 'incident' });
    fake.tick('HourlyScheduler', new Date('2026-11-08T10:00:00Z'));
    await testTool.settle(20);
    const finished = hook.events.filter(([n]) => n === 'finished').map(([, r]) => r as RunRecord);
    testMatch.same(
      finished.map((r) => `${r.status}:${r.skipReason ?? ''}`),
      ['skipped:stopped'],
    );
  });

  test('[scheduler-t78] a progress that is not JSON never ends the heartbeat or the process', async () => {
    const hook = recordingHook();
    scheduler.hook(hook);
    await start();
    await schedulerTesting.run(BigProgressScheduler);
    const finished = hook.events.find(([n]) => n === 'finished')?.[1] as RunRecord;
    testMatch.like(finished, { job: 'BigProgressScheduler', status: 'success' });
    assert.equal(
      hook.events.some(([n]) => n === 'progressed'),
      false,
    );
  });
});
