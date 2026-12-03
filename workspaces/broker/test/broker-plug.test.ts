import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { generateKeyPairSync } from 'node:crypto';
import { asl, config, hubSigning, logger, systemInfo } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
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

describe('the commands', () => {
  const start = async (): Promise<BrokerMemory> => {
    const broker = await memory();
    ManualSchedulerProvider.create()
      .scheduler({ extensions: [brokerSchedulerCommands('events')] })
      .attach();
    scheduler.mount({ jobs: [ReportScheduler] });
    await scheduler.start();
    return broker;
  };

  test('[scheduler-t155] a trigger runs the job with its payload', async () => {
    const broker = await start();
    runs = 0;
    await broker.publish(SCHEDULER_TOPICS.triggerJob, {
      data: { service, job: 'ReportScheduler', payload: { note: 'by hand' } },
    });
    await broker.drain();
    await testTool.settle(20);
    const { items } = await scheduler.history(ReportScheduler);
    assert.equal(items.length, 1);
    assert.equal(items[0]?.trigger, 'manual');
    testMatch.same(items[0].payload, { note: 'by hand' });
    // Taken from a broker, the run still is a cron call with its own fields (ctx.9).
    testMatch.same(seen, { kind: 'cron', job: 'ReportScheduler', runId: items[0].runId });
  });

  test('[scheduler-t156] a pause and a resume reach the job', async () => {
    const broker = await start();
    await broker.publish(SCHEDULER_TOPICS.pauseJob, {
      data: { job: 'ReportScheduler', reason: 'maintenance', until: '2099-01-01T00:00:00Z' },
    });
    await broker.drain();
    const paused = await scheduler.state(ReportScheduler);
    assert.equal(paused.isPaused, true);
    assert.equal(paused.pause?.until?.toISOString(), '2099-01-01T00:00:00.000Z');
    await broker.publish(SCHEDULER_TOPICS.resumeJob, { data: { job: 'ReportScheduler' } });
    await broker.drain();
    assert.equal((await scheduler.state(ReportScheduler)).isPaused, false);
  });

  test('[scheduler-t157] a command of another service and a malformed one are skipped, not retried', async () => {
    const broker = await start();
    await broker.publish(SCHEDULER_TOPICS.triggerJob, { data: { service, job: 'other.Job' } });
    await broker.publish(SCHEDULER_TOPICS.clearRun, { data: { runId: 'not-ours' } });
    await broker.publish(SCHEDULER_TOPICS.pauseJob, { data: { job: 'ReportScheduler' } });
    await broker.drain();
    testMatch.same(broker.native.get(`${SCHEDULER_TOPICS.triggerJob}.dlq`) ?? [], []);
    testMatch.same(broker.native.get(`${SCHEDULER_TOPICS.clearRun}.dlq`) ?? [], []);
    assert.equal((await scheduler.state(ReportScheduler)).isPaused, false);
  });

  test('[scheduler-t158] after a drain no command is taken', async () => {
    const broker = await start();
    runs = 0;
    await scheduler.drain();
    await broker.publish(SCHEDULER_TOPICS.triggerJob, {
      data: { service, job: 'ReportScheduler' },
    });
    await broker.drain();
    await testTool.settle(20);
    assert.equal(runs, 0);
  });

  test('[scheduler-t159] an unknown broker name stops the start', async () => {
    ManualSchedulerProvider.create()
      .scheduler({ extensions: [brokerSchedulerCommands('nope')] })
      .attach();
    scheduler.mount({ jobs: [ReportScheduler] });
    await assert.rejects(
      scheduler.start(),
      testMatch.error({ code: 'leyyo.scheduler.plug-not-found' }),
    );
  });

  test('[scheduler-t160] a stop-all naming another service is skipped, one naming this service runs', async () => {
    const broker = await start();
    await broker.publish(SCHEDULER_TOPICS.stopAll, {
      data: { service: 'billing-service', reason: 'not ours' },
    });
    await broker.drain();
    assert.equal((await scheduler.state(ReportScheduler)).isStopped, false);
    testMatch.same(broker.native.get(`${SCHEDULER_TOPICS.stopAll}.dlq`) ?? [], []);
    await broker.publish(SCHEDULER_TOPICS.stopAll, {
      data: { service: systemInfo.serviceName, reason: 'ours' },
    });
    await broker.drain();
    assert.equal((await scheduler.state(ReportScheduler)).isStopped, true);
  });
});

describe('hooks and the new commands', () => {
  test('[scheduler-t161] disable, stop-all and cancel go through the scheduler commands', async () => {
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
    assert.equal(state.isDisabled, true);
    assert.equal(state.disabled?.by, 'ops');
    assert.equal(state.isStopped, true);
    testMatch.same(broker.native.get(`${SCHEDULER_TOPICS.cancelRun}.dlq`) ?? [], []);
  });
});

describe('commands that need their service', () => {
  test('[scheduler-t162] stop-all, start-all and a trigger without a service are dropped, not retried', async () => {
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
      assert.equal((await scheduler.state(ReportScheduler)).isStopped, false);
      assert.equal(runs, 0);
      testMatch.same(broker.native.get(`${SCHEDULER_TOPICS.stopAll}.dlq`) ?? [], []);
      await broker.publish(SCHEDULER_TOPICS.stopAll, { data: { service } });
      await broker.publish(SCHEDULER_TOPICS.startAll, { data: {} });
      await broker.drain();
      // The start-all without a service changed nothing: the stop holds.
      assert.equal((await scheduler.state(ReportScheduler)).isStopped, true);
      assert.equal(
        lines.filter((l) => l.message === 'scheduler command without its service dropped').length,
        3,
      );
    } finally {
      logger.$testReset();
    }
  });
});

describe('signed commands', () => {
  test('[scheduler-t307] with HUB_VERIFY_KEY an unsigned command is dropped, warned once per topic and reason, never retried', async () => {
    const pair = generateKeyPairSync('ed25519');
    const privateKey = pair.privateKey.export({ type: 'pkcs8', format: 'pem' });
    const publicKey = pair.publicKey.export({ type: 'spki', format: 'pem' });
    const lines = logger.$testCapture();
    try {
      config.load({
        sources: [testTool.source({ HUB_VERIFY_KEY: publicKey, HUB_REPORT_KEY: 'r'.repeat(32) })],
      });
      const broker = await memory();
      ManualSchedulerProvider.create()
        .scheduler({ extensions: [brokerSchedulerCommands('events')] })
        .attach();
      scheduler.mount({ jobs: [ReportScheduler] });
      await scheduler.start();
      const stop = { service, reason: 'incident' };
      await broker.publish(SCHEDULER_TOPICS.stopAll, { data: stop });
      await broker.publish(SCHEDULER_TOPICS.stopAll, { data: stop });
      await broker.drain();
      assert.equal((await scheduler.state(ReportScheduler)).isStopped, false);
      testMatch.same(broker.native.get(`${SCHEDULER_TOPICS.stopAll}.dlq`) ?? [], []);
      testMatch.same(
        lines
          .filter((l) => l.message === 'a scheduler command without a valid signature is dropped')
          .map((l) => `${String(l.fields?.['channel'])}:${String(l.fields?.['reason'])}`),
        ['scheduler.stop-all:unsigned'],
      );
      // Signed by the central application: runs.
      await broker.publish(SCHEDULER_TOPICS.stopAll, {
        data: await hubSigning.sign(SCHEDULER_TOPICS.stopAll, stop, { current: privateKey }),
      });
      await broker.drain();
      assert.equal((await scheduler.state(ReportScheduler)).isStopped, true);
    } finally {
      logger.$testReset();
      hubSigning.$testReset();
      config.$testReset();
    }
  });
});
