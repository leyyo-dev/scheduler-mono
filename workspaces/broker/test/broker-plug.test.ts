import { afterEach, describe, expect, it } from 'vitest';
import { asl, logger, systemInfo } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { brokers } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { BaseScheduler, cronCall, Scheduler, scheduler } from '@leyyo/scheduler';
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';
import { brokerSchedulerCommands, SCHEDULER_TOPICS } from '@leyyo/scheduler-broker';

let runs = 0;
/** This process's service: the commands that need a target name it. */
const service = systemInfo.serviceName;
let seen: { kind: string | undefined; job: string | undefined; runId: string | undefined } = {
  kind: undefined,
  job: undefined,
  runId: undefined,
};

@Scheduler()
class ReportScheduler extends BaseScheduler<{ runs: number }, { note?: string }> {
  override run(): Promise<{ runs: number }> {
    runs++;
    seen = { kind: asl.kind, job: cronCall.job, runId: cronCall.runId };
    return Promise.resolve({ runs });
  }
}

const memory = async (): Promise<BrokerMemory> => {
  const broker = BrokerMemory.create('events').configure({}).attach();
  await broker.connect();
  return broker;
};

afterEach(async () => {
  await scheduler.drain();
  schedulerTesting.reset();
  for (const broker of brokers.list()) {
    await broker.close();
  }
  brokers.$testReset();
});

describe('[2.2] the commands', () => {
  const start = async (): Promise<BrokerMemory> => {
    const broker = await memory();
    ManualSchedulerProvider.create()
      .scheduler({ extensions: [brokerSchedulerCommands('events')] })
      .attach();
    scheduler.mount({ jobs: [ReportScheduler] });
    await scheduler.start();
    return broker;
  };

  it('[2.2.1] a trigger runs the job with its payload', async () => {
    const broker = await start();
    runs = 0;
    await broker.publish(SCHEDULER_TOPICS.triggerJob, {
      data: { service, job: 'ReportScheduler', payload: { note: 'by hand' } },
    });
    await broker.drain();
    await testTool.settle(20);
    const { items } = await scheduler.history(ReportScheduler);
    expect(items).toHaveLength(1);
    expect(items[0]?.trigger).toBe('manual');
    expect(items[0]?.payload).toEqual({ note: 'by hand' });
    // Taken from a broker, the run still is a cron call with its own fields (ctx.9).
    expect(seen).toEqual({ kind: 'cron', job: 'ReportScheduler', runId: items[0]?.runId });
  });

  it('[2.2.2] a pause and a resume reach the job', async () => {
    const broker = await start();
    await broker.publish(SCHEDULER_TOPICS.pauseJob, {
      data: { job: 'ReportScheduler', reason: 'maintenance', until: '2099-01-01T00:00:00Z' },
    });
    await broker.drain();
    const paused = await scheduler.state(ReportScheduler);
    expect(paused.isPaused).toBe(true);
    expect(paused.pause?.until?.toISOString()).toBe('2099-01-01T00:00:00.000Z');
    await broker.publish(SCHEDULER_TOPICS.resumeJob, { data: { job: 'ReportScheduler' } });
    await broker.drain();
    expect((await scheduler.state(ReportScheduler)).isPaused).toBe(false);
  });

  it('[2.2.3] a command of another service and a malformed one are skipped, not retried', async () => {
    const broker = await start();
    await broker.publish(SCHEDULER_TOPICS.triggerJob, { data: { service, job: 'other.Job' } });
    await broker.publish(SCHEDULER_TOPICS.clearRun, { data: { runId: 'not-ours' } });
    await broker.publish(SCHEDULER_TOPICS.pauseJob, { data: { job: 'ReportScheduler' } });
    await broker.drain();
    expect(broker.native.get(`${SCHEDULER_TOPICS.triggerJob}.dlq`) ?? []).toEqual([]);
    expect(broker.native.get(`${SCHEDULER_TOPICS.clearRun}.dlq`) ?? []).toEqual([]);
    expect((await scheduler.state(ReportScheduler)).isPaused).toBe(false);
  });

  it('[2.2.4] after a drain no command is taken', async () => {
    const broker = await start();
    runs = 0;
    await scheduler.drain();
    await broker.publish(SCHEDULER_TOPICS.triggerJob, {
      data: { service, job: 'ReportScheduler' },
    });
    await broker.drain();
    await testTool.settle(20);
    expect(runs).toBe(0);
  });

  it('[2.2.5] an unknown broker name stops the start', async () => {
    ManualSchedulerProvider.create()
      .scheduler({ extensions: [brokerSchedulerCommands('nope')] })
      .attach();
    scheduler.mount({ jobs: [ReportScheduler] });
    await expect(scheduler.start()).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.scheduler.plug-not-found' }),
    );
  });

  it('[2.2.6] a stop-all naming another service is skipped, one naming this service runs', async () => {
    const broker = await start();
    await broker.publish(SCHEDULER_TOPICS.stopAll, {
      data: { service: 'billing-service', reason: 'not ours' },
    });
    await broker.drain();
    expect((await scheduler.state(ReportScheduler)).isStopped).toBe(false);
    expect(broker.native.get(`${SCHEDULER_TOPICS.stopAll}.dlq`) ?? []).toEqual([]);
    await broker.publish(SCHEDULER_TOPICS.stopAll, {
      data: { service: systemInfo.serviceName, reason: 'ours' },
    });
    await broker.drain();
    expect((await scheduler.state(ReportScheduler)).isStopped).toBe(true);
  });
});

describe('[2.3] hooks and the new commands', () => {
  it('[2.3.2] disable, stop-all and cancel go through the scheduler commands', async () => {
    const broker = await memory();
    ManualSchedulerProvider.create()
      .scheduler({ extensions: [brokerSchedulerCommands('events')] })
      .attach();
    scheduler.mount({ jobs: [ReportScheduler] });
    await scheduler.start();
    await broker.publish(SCHEDULER_TOPICS.disableJob, {
      data: { job: 'ReportScheduler', reason: 'broken', by: 'ops' },
    });
    await broker.publish(SCHEDULER_TOPICS.stopAll, { data: { service, reason: 'incident' } });
    await broker.publish(SCHEDULER_TOPICS.cancelRun, { data: { runId: 'not-here' } });
    await broker.drain();
    const state = await scheduler.state(ReportScheduler);
    expect(state.isDisabled).toBe(true);
    expect(state.disabled?.by).toBe('ops');
    expect(state.isStopped).toBe(true);
    expect(broker.native.get(`${SCHEDULER_TOPICS.cancelRun}.dlq`) ?? []).toEqual([]);
  });
});

describe('[2.4] commands that need their service', () => {
  it('[2.4.1] stop-all, start-all and a trigger without a service are dropped, not retried', async () => {
    const lines = logger.$testCapture();
    try {
      const broker = await memory();
      ManualSchedulerProvider.create()
        .scheduler({ extensions: [brokerSchedulerCommands('events')] })
        .attach();
      scheduler.mount({ jobs: [ReportScheduler] });
      await scheduler.start();
      runs = 0;
      await broker.publish(SCHEDULER_TOPICS.stopAll, { data: {} });
      await broker.publish(SCHEDULER_TOPICS.triggerJob, { data: { job: 'ReportScheduler' } });
      await broker.drain();
      await testTool.settle(20);
      expect((await scheduler.state(ReportScheduler)).isStopped).toBe(false);
      expect(runs).toBe(0);
      expect(broker.native.get(`${SCHEDULER_TOPICS.stopAll}.dlq`) ?? []).toEqual([]);
      await broker.publish(SCHEDULER_TOPICS.stopAll, { data: { service } });
      await broker.publish(SCHEDULER_TOPICS.startAll, { data: {} });
      await broker.drain();
      // The start-all without a service changed nothing: the stop holds.
      expect((await scheduler.state(ReportScheduler)).isStopped).toBe(true);
      expect(
        lines.filter((l) => l.message === 'scheduler command without its service dropped'),
      ).toHaveLength(3);
    } finally {
      logger.$testReset();
    }
  });
});
