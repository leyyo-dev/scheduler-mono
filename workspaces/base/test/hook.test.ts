import { afterEach, describe, expect, it } from 'vitest';
import { BadRequestError } from '@leyyo/core';
import {
  BaseScheduler,
  memorySchedulerStore,
  Scheduler,
  scheduler,
  type JobControlChanged,
  type RunRecord,
  type SchedulerAnnounced,
  type SchedulerBeat,
  type SchedulerContext,
  type SchedulerDrained,
  type SchedulerHook,
} from '@leyyo/scheduler';
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';
import { FakeTransport, settle } from './fake.ts';

const wait = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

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
    await wait(110);
    ctx.setProgress({ current: 2, total: 2 });
    await wait(110);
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

const start = async (heartbeatMs = 20): Promise<ManualSchedulerProvider> => {
  const fake = ManualSchedulerProvider.create().scheduler({ heartbeatMs }).attach();
  scheduler.mount({ jobs: [HourlyScheduler, StepScheduler] });
  await scheduler.start();
  return fake;
};

afterEach(() => {
  schedulerTesting.reset();
});

describe('[8.1] events', () => {
  it('[8.1.1] every event reaches a hook object', async () => {
    const hook = recordingHook();
    scheduler.hook(hook);
    await start();
    await schedulerTesting.run(HourlyScheduler);
    await scheduler.pause(HourlyScheduler, { reason: 'maintenance', by: 'ops' });
    await wait(50);
    await scheduler.drain();
    const names = new Set(hook.events.map(([name]) => name));
    expect([...names].sort()).toEqual([
      'announced',
      'beat',
      'controlChanged',
      'drained',
      'finished',
      'started',
    ]);
    const announced = hook.events.find(([n]) => n === 'announced')?.[1] as SchedulerAnnounced;
    expect(announced.jobs.find((j) => j.job === 'HourlyScheduler')).toMatchObject({
      pattern: '0 * * * *',
      description: 'Every hour',
      isEnabled: true,
      canDryRun: true,
      onError: 'stop',
      misfirePolicy: 'skip',
    });
    expect(announced.pod).toBeTypeOf('string');
    const changed = hook.events.find(([n]) => n === 'controlChanged')?.[1] as JobControlChanged;
    expect(changed).toMatchObject({ job: 'HourlyScheduler', action: 'paused', by: 'ops' });
    expect(changed.control.pause?.reason).toBe('maintenance');
    const beat = hook.events.find(([n]) => n === 'beat')?.[1] as SchedulerBeat;
    expect(beat.runIds).toEqual([]);
    const drained = hook.events.find(([n]) => n === 'drained')?.[1] as SchedulerDrained;
    expect(drained.interruptedRunIds).toEqual([]);
    const finished = hook.events.find(([n]) => n === 'finished')?.[1] as RunRecord;
    expect(finished).toMatchObject({ job: 'HourlyScheduler', status: 'success' });
  });

  it('[8.1.2] every event reaches a transport on scheduler.{event}, in kebab-case', async () => {
    const transport = new FakeTransport();
    scheduler.hook(transport);
    await start();
    const record = await schedulerTesting.run(StepScheduler);
    await scheduler.disable(HourlyScheduler, { reason: 'broken' });
    await scheduler.drain();
    expect(new Set(transport.channels)).toEqual(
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
    const finished = transport.sent.find((s) => s.channel === 'scheduler.finished');
    expect(finished?.data).toMatchObject({ runId: record.runId, status: 'success' });
  });

  it('[8.1.3] progressed is sent on the heartbeat, only when the progress changed', async () => {
    const hook = recordingHook();
    scheduler.hook(hook);
    await start();
    await schedulerTesting.run(StepScheduler);
    const progressed = hook.events
      .filter(([n]) => n === 'progressed')
      .map(([, r]) => (r as RunRecord).progress?.current);
    expect(progressed).toEqual([1, 2]);
    const beats = hook.events.filter(([n]) => n === 'beat').map(([, b]) => b as SchedulerBeat);
    expect(beats.some((b) => b.runIds.length === 1)).toBe(true);
  });

  it('[8.1.4] a failing hook changes nothing; the others still hear', async () => {
    const hook = recordingHook();
    scheduler.hook({
      started: () => Promise.reject(new BadRequestError('down')),
      finished: () => {
        throw new BadRequestError('down');
      },
    });
    scheduler.hook(hook);
    const record = await schedulerTesting.run(HourlyScheduler);
    expect(record.status).toBe('success');
    await settle();
    expect(hook.events.map(([n]) => n)).toEqual(['started', 'finished']);
  });

  it('[8.1.5] a hook that keeps the history stops the purge of old runs', async () => {
    const store = memorySchedulerStore();
    let purged = 0;
    store.purge = () => {
      purged++;
      return Promise.resolve(0);
    };
    ManualSchedulerProvider.create().scheduler({ store }).attach();
    scheduler.hook({}, { keepsHistory: true });
    await schedulerTesting.run(HourlyScheduler);
    expect(purged).toBe(0);
  });

  it('[8.1.6] skipped runs are finished events too', async () => {
    const hook = recordingHook();
    scheduler.hook(hook);
    const fake = await start(1_000);
    await scheduler.stopAll({ reason: 'incident' });
    fake.tick('HourlyScheduler', new Date('2026-11-08T10:00:00Z'));
    await settle();
    const finished = hook.events.filter(([n]) => n === 'finished').map(([, r]) => r as RunRecord);
    expect(finished.map((r) => `${r.status}:${r.skipReason ?? ''}`)).toEqual(['skipped:stopped']);
  });
});
