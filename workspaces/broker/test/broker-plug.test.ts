import { afterEach, describe, expect, it } from 'vitest';
import { asl, systemInfo } from '@leyyo/core';
import { brokers } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import {
  BaseScheduler,
  cronCall,
  Scheduler,
  scheduler,
  SchedulerProvider,
  SchedulerSetup,
  type SchedulerOptions,
  type SchedulerSetupOptions,
} from '@leyyo/scheduler';
import { schedulerTesting } from '@leyyo/scheduler/testing';
import {
  brokerSchedulerCommands,
  brokerSchedulerNotifier,
  SCHEDULER_TOPICS,
  type RunEvent,
} from '@leyyo/scheduler-broker';

/** A timing provider that times nothing: the tests only need its options. */
class IdleProvider extends SchedulerProvider<undefined> {
  readonly native = undefined;
  static create(): SchedulerSetup<IdleProvider> {
    return new SchedulerSetup<IdleProvider, SchedulerSetupOptions>(
      undefined,
      (o) => new IdleProvider(o.scheduler),
    );
  }
  protected constructor(options: SchedulerOptions | undefined) {
    super('idle', undefined, options);
  }
  check(): void {
    // Times nothing.
  }
  addJob(): void {
    // Times nothing.
  }
  start(): void {
    // Times nothing.
  }
  stop(): void {
    // Times nothing.
  }
}

let runs = 0;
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

const settle = (ms = 20): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

const memory = async (): Promise<BrokerMemory> => {
  const broker = BrokerMemory.create('events').configure({}).attach();
  await broker.connect();
  return broker;
};

const messagesOf = (broker: BrokerMemory, topic: string): unknown[] =>
  (broker.native.get(topic) ?? []).map((m) => JSON.parse(m.value) as unknown);

afterEach(async () => {
  await scheduler.drain();
  schedulerTesting.reset();
  for (const broker of brokers.list()) {
    await broker.close();
  }
  brokers.$testReset();
});

describe('[2.1] the notifier', () => {
  it('[2.1.1] publishes the start and the end of a run, keyed by the job', async () => {
    const broker = await memory();
    IdleProvider.create().scheduler({}).attach();
    scheduler.hook(brokerSchedulerNotifier('events'));
    const record = await schedulerTesting.run(ReportScheduler);
    await settle();
    const started = broker.native.get(SCHEDULER_TOPICS.runStarted) ?? [];
    const finished = messagesOf(broker, SCHEDULER_TOPICS.runFinished) as RunEvent[];
    expect(started).toHaveLength(1);
    expect(started[0]?.key).toBe('ReportScheduler');
    expect(finished).toHaveLength(1);
    expect(finished[0]?.runId).toBe(record.runId);
    expect(finished[0]?.status).toBe('success');
  });

  it('[2.1.2] says whether its consumers keep the history', () => {
    expect(brokerSchedulerNotifier('events', { keepsHistory: true }).keepsHistory).toBe(true);
    expect(brokerSchedulerNotifier('events').keepsHistory).toBe(false);
  });
});

describe('[2.2] the commands', () => {
  const start = async (): Promise<BrokerMemory> => {
    const broker = await memory();
    IdleProvider.create()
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
      data: { job: 'ReportScheduler', payload: { note: 'by hand' } },
    });
    await broker.drain();
    await settle();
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
    await broker.publish(SCHEDULER_TOPICS.triggerJob, { data: { job: 'other.Job' } });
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
    await broker.publish(SCHEDULER_TOPICS.triggerJob, { data: { job: 'ReportScheduler' } });
    await broker.drain();
    await settle();
    expect(runs).toBe(0);
  });

  it('[2.2.5] an unknown broker name stops the start', async () => {
    IdleProvider.create()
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
  it('[2.3.1] the notifier is a hook of the scheduler', async () => {
    const broker = await memory();
    IdleProvider.create().scheduler({}).attach();
    scheduler.hook(brokerSchedulerNotifier('events'));
    const record = await schedulerTesting.run(ReportScheduler);
    await settle();
    const finished = messagesOf(broker, SCHEDULER_TOPICS.runFinished) as RunEvent[];
    expect(finished.map((r) => r.runId)).toEqual([record.runId]);
  });

  it('[2.3.2] disable, stop-all and cancel go through the scheduler commands', async () => {
    const broker = await memory();
    IdleProvider.create()
      .scheduler({ extensions: [brokerSchedulerCommands('events')] })
      .attach();
    scheduler.mount({ jobs: [ReportScheduler] });
    await scheduler.start();
    await broker.publish(SCHEDULER_TOPICS.disableJob, {
      data: { job: 'ReportScheduler', reason: 'broken', by: 'ops' },
    });
    await broker.publish(SCHEDULER_TOPICS.stopAll, { data: { reason: 'incident' } });
    await broker.publish(SCHEDULER_TOPICS.cancelRun, { data: { runId: 'not-here' } });
    await broker.drain();
    const state = await scheduler.state(ReportScheduler);
    expect(state.isDisabled).toBe(true);
    expect(state.disabled?.by).toBe('ops');
    expect(state.isStopped).toBe(true);
    expect(broker.native.get(`${SCHEDULER_TOPICS.cancelRun}.dlq`) ?? []).toEqual([]);
  });
});

describe('[2.4] a function in place of the broker', () => {
  it('[2.4.1] the notifier resolves it at every event, so a broker attached later is used', async () => {
    IdleProvider.create().scheduler({}).attach();
    const notifier = brokerSchedulerNotifier(() => 'events');
    scheduler.hook(notifier);
    // Nothing is resolved before an event: the broker does not exist yet.
    await notifier.open();
    const broker = await memory();
    await schedulerTesting.run(ReportScheduler);
    await settle();
    expect(messagesOf(broker, SCHEDULER_TOPICS.runFinished)).toHaveLength(1);
  });
});
