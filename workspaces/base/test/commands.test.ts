import { afterEach, describe, expect, it } from 'vitest';
import { systemInfo } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import {
  BaseScheduler,
  InvalidChangeError,
  InvalidTimeError,
  memorySchedulerStore,
  RunCancelledError,
  RunNotActiveError,
  RunNotFoundError,
  Scheduler,
  scheduler,
  SCHEDULER_COMMAND_CHANNELS,
  type JobControlChanged,
  type RunRecord,
  type SchedulerContext,
  type SchedulerStore,
} from '@leyyo/scheduler';
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';
import { FakeTransport } from './fake.ts';

@Scheduler({ pattern: '0 3 * * *' })
class NightlyScheduler extends BaseScheduler {
  override run(): Promise<{ ok: boolean }> {
    return Promise.resolve({ ok: true });
  }
}

@Scheduler({ pattern: '0 4 * * *', isEnabled: false })
class OffScheduler extends BaseScheduler {
  override run(): Promise<{ ok: boolean }> {
    return Promise.resolve({ ok: true });
  }
}

let reason: unknown;

/** Waits until its signal is aborted. */
@Scheduler()
class WaitingScheduler extends BaseScheduler {
  override async run(ctx: SchedulerContext): Promise<{ aborted: boolean }> {
    await new Promise<void>((resolve) => {
      ctx.signal.addEventListener('abort', () => {
        resolve();
      });
    });
    reason = ctx.signal.reason;
    return { aborted: ctx.signal.aborted };
  }
}

const start = async (): Promise<ManualSchedulerProvider> => {
  const fake = ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
  scheduler.mount({ jobs: [NightlyScheduler, OffScheduler, WaitingScheduler] });
  await scheduler.start();
  return fake;
};

let day = 1;
/** Makes the nightly job due on a new day and gives the record of that run. */
const tick = async (fake: ManualSchedulerProvider): Promise<RunRecord | undefined> => {
  day++;
  const at = new Date(Date.UTC(2026, 10, day, 0, 0, 0));
  fake.tick('NightlyScheduler', at);
  await testTool.settle(20);
  const { items } = await scheduler.history(NightlyScheduler, { limit: 100 });
  return items.find((r) => r.scheduledAt.getTime() === at.getTime());
};

const outcome = (record: RunRecord | undefined): string =>
  `${record?.status ?? 'none'}:${record?.skipReason ?? ''}`;

afterEach(() => {
  schedulerTesting.reset();
});

describe('[9.1] commands from a transport', () => {
  it('[9.1.1] every command channel is consumed and runs its command', async () => {
    const transport = new FakeTransport();
    scheduler.hook(transport);
    const fake = await start();
    const ch = SCHEDULER_COMMAND_CHANNELS;
    expect([...transport.handlers.keys()].sort()).toEqual(Object.values(ch).sort());

    expect(await transport.deliver(ch.triggerJob, { job: 'NightlyScheduler', by: 'alice' })).toBe(
      true,
    );
    await testTool.settle(20);
    const manual = (await scheduler.history(NightlyScheduler)).items[0];
    expect(manual).toMatchObject({ trigger: 'manual', status: 'success', triggeredBy: 'alice' });

    await transport.deliver(ch.pauseJob, { job: 'NightlyScheduler', reason: 'window' });
    expect(outcome(await tick(fake))).toBe('skipped:paused');
    await transport.deliver(ch.resumeJob, { job: 'NightlyScheduler' });
    expect(outcome(await tick(fake))).toBe('success:');

    await transport.deliver(ch.disableJob, { job: 'NightlyScheduler', reason: 'broken' });
    expect(outcome(await tick(fake))).toBe('skipped:disabled');
    await transport.deliver(ch.enableJob, { job: 'NightlyScheduler' });
    expect(outcome(await tick(fake))).toBe('success:');

    await transport.deliver(ch.stopAll, { reason: 'incident', by: 'ops' });
    expect(outcome(await tick(fake))).toBe('skipped:stopped');
    expect((await scheduler.state(WaitingScheduler)).isStopped).toBe(true);
    await transport.deliver(ch.startAll, {});
    expect(outcome(await tick(fake))).toBe('success:');

    const later = new Date(Date.now() + 3_600_000).toISOString();
    await transport.deliver(ch.scheduleChange, {
      job: 'NightlyScheduler',
      change: { id: 'c-1', action: 'deactivate', at: later },
    });
    expect((await scheduler.state(NightlyScheduler)).changes.map((c) => c.id)).toEqual(['c-1']);
    await transport.deliver(ch.unscheduleChange, { job: 'NightlyScheduler', changeId: 'c-1' });
    expect((await scheduler.state(NightlyScheduler)).changes).toEqual([]);

    const { runId } = await scheduler.commands.trigger('WaitingScheduler');
    await testTool.settle(20);
    await transport.deliver(ch.cancelRun, { runId, by: 'ops' });
    const cancelled = await scheduler.commands.state('WaitingScheduler');
    expect(cancelled.last).toMatchObject({ runId, status: 'cancelled', cancelledBy: 'ops' });

    await transport.deliver(ch.clearRun, { runId: 'no-such-run' });
  });

  it('[9.1.2] malformed commands and those of other services are dropped', async () => {
    const transport = new FakeTransport();
    scheduler.hook(transport);
    await start();
    const ch = SCHEDULER_COMMAND_CHANNELS;
    await transport.deliver(ch.triggerJob, { payload: 1 });
    await transport.deliver(ch.pauseJob, { job: 'NightlyScheduler' });
    await transport.deliver(ch.scheduleChange, { job: 'NightlyScheduler' });
    await transport.deliver(ch.triggerJob, { job: 'billing.OtherScheduler' });
    await transport.deliver(ch.cancelRun, { runId: 'no-such-run' });
    await transport.deliver(ch.pauseJob, 'not an object');
    expect((await scheduler.state(NightlyScheduler)).isPaused).toBe(false);
    expect((await scheduler.history(NightlyScheduler)).items).toEqual([]);
  });

  it('[9.1.3] the channels are consumed from start until the drain', async () => {
    const early = new FakeTransport();
    scheduler.hook(early);
    expect(early.handlers.size).toBe(0);
    await start();
    expect(early.handlers.size).toBe(11);
    const late = new FakeTransport();
    scheduler.hook(late);
    await testTool.settle(20);
    expect(late.handlers.size).toBe(11);
    await scheduler.drain();
    expect(early.handlers.size).toBe(0);
    expect(late.stopped).toHaveLength(11);
  });

  it('[9.1.4] runCommand runs a command without a transport', async () => {
    await start();
    await scheduler.runCommand('scheduler.pause-job', { job: 'NightlyScheduler', reason: 'x' });
    expect((await scheduler.state(NightlyScheduler)).isPaused).toBe(true);
  });

  it('[9.1.5] a trigger and a clear go to one pod, every other command to every pod', async () => {
    const transport = new FakeTransport();
    scheduler.hook(transport);
    await start();
    expect(transport.modes.get('scheduler.trigger-job')).toBe('shared');
    expect(transport.modes.get('scheduler.clear-run')).toBe('shared');
    const broadcast = [...transport.modes].filter(([, mode]) => mode === 'broadcast');
    expect(broadcast.map(([channel]) => channel).sort()).toEqual(
      [
        'scheduler.cancel-run',
        'scheduler.disable-job',
        'scheduler.enable-job',
        'scheduler.pause-job',
        'scheduler.resume-job',
        'scheduler.schedule-change',
        'scheduler.start-all',
        'scheduler.stop-all',
        'scheduler.unschedule-change',
      ].sort(),
    );
  });

  it('[9.1.6] a command naming another service is skipped; one naming this service runs', async () => {
    const service = systemInfo.serviceName;
    expect(service, 'the tests know their service name').toBeDefined();
    const transport = new FakeTransport();
    scheduler.hook(transport);
    const fake = await start();
    const ch = SCHEDULER_COMMAND_CHANNELS;

    await transport.deliver(ch.stopAll, { service: 'billing-service', reason: 'not ours' });
    expect((await scheduler.state(NightlyScheduler)).isStopped).toBe(false);
    expect(outcome(await tick(fake))).toBe('success:');
    await transport.deliver(ch.stopAll, { service, reason: 'ours' });
    expect((await scheduler.state(NightlyScheduler)).isStopped).toBe(true);
    await transport.deliver(ch.startAll, { service: 'billing-service' });
    expect((await scheduler.state(NightlyScheduler)).isStopped).toBe(true);
    await transport.deliver(ch.startAll, { service });
    expect((await scheduler.state(NightlyScheduler)).isStopped).toBe(false);

    await transport.deliver(ch.pauseJob, {
      service: 'billing-service',
      job: 'NightlyScheduler',
      reason: 'x',
    });
    expect((await scheduler.state(NightlyScheduler)).isPaused).toBe(false);
    await transport.deliver(ch.triggerJob, { service: 'billing-service', job: 'NightlyScheduler' });
    await testTool.settle(20);
    expect((await scheduler.history(NightlyScheduler)).items.map((r) => r.trigger)).toEqual([
      'schedule',
    ]);

    const { runId } = await scheduler.commands.trigger('WaitingScheduler');
    await testTool.settle(20);
    await transport.deliver(ch.cancelRun, { service: 'billing-service', runId });
    expect((await scheduler.state(WaitingScheduler)).last?.status).toBe('running');
    await transport.deliver(ch.cancelRun, { service, runId });
    expect((await scheduler.state(WaitingScheduler)).last?.status).toBe('cancelled');
  });

  it('[9.1.7] runCommand skips a command for another service, also one without a text service', async () => {
    await start();
    await scheduler.runCommand('scheduler.stop-all', { service: 'billing-service' });
    await scheduler.runCommand('scheduler.stop-all', { service: 42 });
    expect((await scheduler.state(NightlyScheduler)).isStopped).toBe(false);
    await scheduler.runCommand('scheduler.stop-all', {});
    expect((await scheduler.state(NightlyScheduler)).isStopped).toBe(true);
  });

  it('[9.1.8] a command with malformed data is dropped, not rejected for redelivery', async () => {
    await start();
    await expect(
      scheduler.runCommand('scheduler.pause-job', {
        job: 'NightlyScheduler',
        reason: 'x',
        until: 'tomorrow',
      }),
    ).resolves.toBeUndefined();
    await expect(
      scheduler.runCommand('scheduler.schedule-change', {
        job: 'NightlyScheduler',
        change: { id: 'c', action: 'explode', at: new Date().toISOString() },
      }),
    ).resolves.toBeUndefined();
    expect((await scheduler.state(NightlyScheduler)).isPaused).toBe(false);
  });
});

describe('[9.2] timed changes', () => {
  it('[9.2.1] a deactivation and an activation take effect at their times', async () => {
    const changed: JobControlChanged[] = [];
    scheduler.hook({ controlChanged: (e) => void changed.push(e) });
    const fake = await start();
    const now = Date.now();
    await scheduler.commands.schedule('NightlyScheduler', {
      id: 'off',
      action: 'deactivate',
      at: new Date(now + 60).toISOString(),
      reason: 'night window',
      by: 'panel',
    });
    await scheduler.commands.schedule('NightlyScheduler', {
      id: 'on',
      action: 'activate',
      at: new Date(now + 160).toISOString(),
    });
    expect(outcome(await tick(fake))).toBe('success:');
    await testTool.settle(80);
    expect(outcome(await tick(fake))).toBe('skipped:paused');
    const paused = await scheduler.state(NightlyScheduler);
    expect(paused.pause).toMatchObject({ reason: 'night window', by: 'panel' });
    expect(paused.changes.map((c) => c.id)).toEqual(['on']);
    await testTool.settle(100);
    expect(outcome(await tick(fake))).toBe('success:');
    expect((await scheduler.state(NightlyScheduler)).changes).toEqual([]);
    expect(changed.filter((e) => e.action === 'applied').map((e) => e.changeId)).toEqual([
      'off',
      'on',
    ]);
  });

  it('[9.2.2] a pause with a later from holds only from then', async () => {
    const fake = await start();
    await scheduler.commands.pause('NightlyScheduler', {
      reason: 'later',
      from: new Date(Date.now() + 60).toISOString(),
    });
    expect((await scheduler.state(NightlyScheduler)).isPaused).toBe(false);
    expect(outcome(await tick(fake))).toBe('success:');
    await testTool.settle(80);
    expect(outcome(await tick(fake))).toBe('skipped:paused');
  });

  it('[9.2.3] invalid times and changes are refused', async () => {
    await start();
    await expect(
      scheduler.commands.pause('NightlyScheduler', { reason: 'x', until: 'tomorrow' }),
    ).rejects.toThrow(InvalidTimeError);
    await expect(
      scheduler.commands.schedule('NightlyScheduler', { id: 'c', action: 'activate', at: 'x' }),
    ).rejects.toThrow(InvalidTimeError);
    await expect(
      scheduler.commands.schedule('NightlyScheduler', {
        id: 'c',
        action: 'explode' as 'activate',
        at: new Date().toISOString(),
      }),
    ).rejects.toThrow(InvalidChangeError);
    await expect(
      scheduler.commands.schedule('NightlyScheduler', {
        id: '',
        action: 'activate',
        at: new Date().toISOString(),
      }),
    ).rejects.toThrow(InvalidChangeError);
  });

  it('[9.2.4] a due change another pod claimed takes effect here without being written or announced', async () => {
    const memory = memorySchedulerStore();
    // Every claim of a change is lost, as when another pod claimed it first.
    const store: SchedulerStore = {
      name: 'lost-claims',
      open: () => memory.open(),
      claim: (r, o) => memory.claim(r, o),
      update: (r) => memory.update(r),
      findRun: (id) => memory.findRun(id),
      listRuns: (job, page) => memory.listRuns(job, page),
      findControl: (job) => memory.findControl(job),
      setControl: (job, control) => memory.setControl(job, control),
      claimChange: () => Promise.resolve(false),
      purge: (before) => memory.purge(before),
    };
    const changed: JobControlChanged[] = [];
    scheduler.hook({ controlChanged: (e) => void changed.push(e) });
    ManualSchedulerProvider.create().scheduler({ store, heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [NightlyScheduler] });
    await scheduler.start();
    await scheduler.commands.schedule('NightlyScheduler', {
      id: 'off',
      action: 'deactivate',
      at: new Date(Date.now() + 30).toISOString(),
    });
    await testTool.settle(50);
    expect((await scheduler.state(NightlyScheduler)).isPaused).toBe(true);
    await testTool.settle(20);
    expect(changed.map((e) => e.action)).toEqual(['scheduled']);
    const kept = await memory.findControl('NightlyScheduler');
    expect(kept?.pause).toBeUndefined();
    expect(kept?.changes?.map((c) => c.id)).toEqual(['off']);
  });
});

describe('[9.3] cancel', () => {
  it('[9.3.1] cancel aborts the signal and the run ends cancelled', async () => {
    await start();
    const run = scheduler.trigger(WaitingScheduler, { by: 'alice' });
    await testTool.settle(20);
    await scheduler.commands.cancel(run.runId, { reason: 'too slow', by: 'ops' });
    const record = await run.finished;
    expect(record).toMatchObject({
      status: 'cancelled',
      triggeredBy: 'alice',
      cancelledBy: 'ops',
    });
    await testTool.settle(20);
    expect(reason).toBeInstanceOf(RunCancelledError);
    expect((await scheduler.state(WaitingScheduler)).last?.status).toBe('cancelled');
  });

  it('[9.3.2] an unknown run and a finished one cannot be cancelled', async () => {
    await start();
    await expect(scheduler.commands.cancel('no-such-run')).rejects.toThrow(RunNotFoundError);
    const done = await schedulerTesting.run(NightlyScheduler);
    await expect(scheduler.commands.cancel(done.runId)).rejects.toThrow(RunNotActiveError);
  });
});

describe('[9.4] the remote switch and the code', () => {
  it('[9.4.1] disable skips the runs of an enabled job until enable', async () => {
    const fake = await start();
    await scheduler.commands.disable('NightlyScheduler', { reason: 'broken', by: 'ops' });
    const state = await scheduler.commands.state('NightlyScheduler');
    expect(state).toMatchObject({ isEnabled: true, isDisabled: true });
    expect(state.disabled).toMatchObject({ reason: 'broken', by: 'ops' });
    expect(outcome(await tick(fake))).toBe('skipped:disabled');
    await scheduler.commands.enable('NightlyScheduler');
    expect(outcome(await tick(fake))).toBe('success:');
  });

  it('[9.4.2] enable does not turn on a job the code disables', async () => {
    const fake = await start();
    expect(fake.jobs.has('OffScheduler')).toBe(false);
    await scheduler.commands.enable('OffScheduler', { by: 'ops' });
    const state = await scheduler.commands.state('OffScheduler');
    expect(state).toMatchObject({ isEnabled: false, isDisabled: false });
    expect(fake.jobs.has('OffScheduler')).toBe(false);
  });

  it('[9.4.3] jobs lists every job with its state', async () => {
    await start();
    const jobs = await scheduler.commands.jobs();
    expect(jobs.map((j) => j.job).sort()).toEqual([
      'NightlyScheduler',
      'OffScheduler',
      'WaitingScheduler',
    ]);
  });
});
