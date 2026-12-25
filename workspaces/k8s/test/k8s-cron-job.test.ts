import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { BadRequestError, tasks } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  BaseScheduler,
  JobNotFoundError,
  memorySchedulerStore,
  Scheduler,
  scheduler,
  schedulers,
  type SchedulerContext,
} from '@leyyo/scheduler';
import { schedulerTesting } from '@leyyo/scheduler/testing';
import { K8sCronJobProvider, RunFailedError, runJobTask } from '@leyyo/scheduler-k8s';
import en from '../src/assets/i18n/en.json' with { type: 'json' };

const seen: string[] = [];
let shouldFail = false;

@Scheduler({ pattern: '0 3 * * *', timezone: 'Europe/Istanbul' })
class InvoiceScheduler extends BaseScheduler {
  override run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
    seen.push(`${ctx.trigger}@${ctx.scheduledAt.toISOString()}`);
    return shouldFail
      ? Promise.reject(new BadRequestError('Broken'))
      : Promise.resolve({ ok: true });
  }
}

let release: () => void = () => undefined;

@Scheduler({ pattern: '0 3 * * *', timeoutMs: 20 })
class DeafScheduler extends BaseScheduler {
  override async run(): Promise<{ ok: boolean }> {
    await new Promise<void>((resolve) => {
      release = resolve;
    });
    return { ok: true };
  }
}

afterEach(() => {
  release();
  seen.length = 0;
  shouldFail = false;
  schedulerTesting.reset();
});

describe('a tick without a matcher', () => {
  test('[scheduler-t254] runs the jobs whose pattern is the cron that fired; without it the tick is refused', async () => {
    schedulers.attachMemory();
    K8sCronJobProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [InvoiceScheduler] });
    await assert.rejects(
      scheduler.runTick(new Date('2026-11-27T00:00:00Z')),
      testMatch.error({ code: 'leyyo.scheduler.tick-not-supported' }),
    );
    testMatch.same(
      (await scheduler.runTick(new Date('2026-11-27T00:00:00Z'), '0 4 * * *')).due,
      [],
    );
    const round = await scheduler.runTick(new Date('2026-11-27T00:00:30Z'), ' 0  3 * * * ');
    testMatch.same(round.due, ['InvoiceScheduler']);
    testMatch.same(seen, ['schedule@2026-11-27T00:00:00.000Z']);
  });
});

describe('Kubernetes schedules', () => {
  test('[scheduler-t191] five fields and descriptors pass', () => {
    const timing = K8sCronJobProvider.create().attach();
    for (const pattern of [
      '0 3 * * *',
      '*/15 9-17 * * MON-FRI',
      '0 0 1 JAN,JUL ?',
      '30 2 1-7/2 * 0',
      '@daily',
      '@HOURLY',
    ]) {
      assert.doesNotThrow(() => {
        timing.check(pattern, 'UTC');
      }, pattern);
    }
  });

  test('[scheduler-t192] seconds, a time zone, values out of range and unknown descriptors fail', () => {
    const timing = K8sCronJobProvider.create().attach();
    for (const pattern of [
      '* * * * * *',
      'TZ=UTC 0 3 * * *',
      '60 * * * *',
      '0 24 * * *',
      '0 3 0 * *',
      '0 3 * FOO *',
      '*/0 * * * *',
      '@every 5m',
    ]) {
      assert.throws(
        () => {
          timing.check(pattern, 'UTC');
        },
        testMatch.error({ code: 'leyyo.scheduler.invalid-pattern' }),
        pattern,
      );
    }
  });
});

describe('the provider in the scheduler', () => {
  test('[scheduler-t193] times nothing and lists the jobs its CronJobs are made from', async () => {
    const timing = K8sCronJobProvider.create().attach();
    scheduler.mount({ jobs: [InvoiceScheduler] });
    await scheduler.start();
    testMatch.same(
      timing.jobs.map((j) => [j.id, j.pattern, j.timezone]),
      [['InvoiceScheduler', '0 3 * * *', 'Europe/Istanbul']],
    );
    await scheduler.drain();
    testMatch.same(seen, []);
  });
});

describe('the one job mode', () => {
  test('[scheduler-t194] the task is defined with the package', () => {
    assert.equal(
      tasks.find('scheduler.run-job')?.description,
      'Runs one scheduled job as the run of its time, records it and exits',
    );
  });

  test('[scheduler-t195] runs the job as the run of its time, once', async () => {
    K8sCronJobProvider.create().attach();
    scheduler.mount({ jobs: [InvoiceScheduler] });
    const record = await runJobTask.run(['InvoiceScheduler', '2026-11-13T00:00:00Z']);
    testMatch.like(record, { status: 'success', trigger: 'schedule' });
    // Kubernetes may start a time twice: the second is claimed already.
    assert.equal(await runJobTask.run(['InvoiceScheduler', '2026-11-13T00:00:00Z']), undefined);
    testMatch.same(seen, ['schedule@2026-11-13T00:00:00.000Z']);
  });

  test('[scheduler-t196] without a time, the run is the one of the minute the pod started', async () => {
    K8sCronJobProvider.create().attach();
    const record = await runJobTask.run(['InvoiceScheduler']);
    assert.equal(record?.scheduledAt.getUTCSeconds(), 0);
    assert.equal(record.scheduledAt.getUTCMilliseconds(), 0);
  });

  test('[scheduler-t197] a run that fails fails the task', async () => {
    K8sCronJobProvider.create().attach();
    shouldFail = true;
    await assert.rejects(
      runJobTask.run(['InvoiceScheduler', '2026-11-13T00:00:00Z']),
      RunFailedError,
    );
  });

  test('[scheduler-t385] a pod started again within the minute of a failed run fails too; the job is not run again', async () => {
    K8sCronJobProvider.create().attach();
    shouldFail = true;
    const args = ['InvoiceScheduler', '2026-11-13T00:00:00Z'];
    await assert.rejects(runJobTask.run(args), RunFailedError);
    shouldFail = false;
    const again: unknown = await testTool.rejectionOf(runJobTask.run(args));
    assert.ok(again instanceof RunFailedError);
    testMatch.like(again.params, { job: 'InvoiceScheduler', status: 'failed' });
    assert.equal(seen.length, 1);
  });

  test('[scheduler-t198] a missing job, an unknown one and a bad time are refused', async () => {
    K8sCronJobProvider.create().attach();
    await assert.rejects(
      runJobTask.run([]),
      testMatch.error({ code: 'leyyo.scheduler.k8s.invalid-argument' }),
    );
    await assert.rejects(
      runJobTask.run(['InvoiceScheduler', 'tomorrow']),
      testMatch.error({ code: 'leyyo.scheduler.k8s.invalid-argument' }),
    );
    await assert.rejects(runJobTask.run(['billing.NoSuchJob']), JobNotFoundError);
  });

  test('[scheduler-t199] a store that cannot be reached fails the task, so the time is not lost silently', async () => {
    const store = memorySchedulerStore();
    store.claim = () => Promise.reject(new BadRequestError('down'));
    schedulers.attach('main', store);
    K8sCronJobProvider.create().attach();
    await assert.rejects(
      runJobTask.run(['InvoiceScheduler', '2026-11-13T00:00:00Z']),
      RunFailedError,
    );
    testMatch.same(seen, []);
  });

  test('[scheduler-t200] a job that ignores its signal fails the task at its timeout, without waiting for it', async () => {
    K8sCronJobProvider.create().attach();
    scheduler.mount({ jobs: [DeafScheduler] });
    const started = Date.now();
    const failed: unknown = await testTool.rejectionOf(
      runJobTask.run(['DeafScheduler', '2026-11-13T00:00:00Z']),
    );
    assert.ok(failed instanceof RunFailedError);
    assert.ok(failed.message.includes('timeout'));
    assert.ok(Date.now() - started < 1_000);
  });
});

describe('en texts', () => {
  test('[scheduler-t201] every error class has a text', () => {
    const errors =
      (en as Record<string, Record<string, string> | undefined>)['leyyo.scheduler.k8s.error'] ?? {};
    assert.equal(typeof errors[RunFailedError.name], 'string');
  });
});
