import { afterEach, describe, expect, it } from 'vitest';
import { BadRequestError, tasks } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import {
  BaseScheduler,
  JobNotFoundError,
  memorySchedulerStore,
  Scheduler,
  scheduler,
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

describe('[2.1] Kubernetes schedules', () => {
  it('[2.1.1] five fields and descriptors pass', () => {
    const timing = K8sCronJobProvider.create().attach();
    for (const pattern of [
      '0 3 * * *',
      '*/15 9-17 * * MON-FRI',
      '0 0 1 JAN,JUL ?',
      '30 2 1-7/2 * 0',
      '@daily',
      '@HOURLY',
    ]) {
      expect(() => {
        timing.check(pattern, 'UTC');
      }, pattern).not.toThrow();
    }
  });

  it('[2.1.2] seconds, a time zone, values out of range and unknown descriptors fail', () => {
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
      expect(() => {
        timing.check(pattern, 'UTC');
      }, pattern).toThrow(expect.objectContaining({ code: 'leyyo.scheduler.invalid-pattern' }));
    }
  });
});

describe('[2.2] the provider in the scheduler', () => {
  it('[2.2.1] times nothing and lists the jobs its CronJobs are made from', async () => {
    const timing = K8sCronJobProvider.create().attach();
    scheduler.mount({ jobs: [InvoiceScheduler] });
    await scheduler.start();
    expect(timing.jobs.map((j) => [j.id, j.pattern, j.timezone])).toEqual([
      ['InvoiceScheduler', '0 3 * * *', 'Europe/Istanbul'],
    ]);
    await scheduler.drain();
    expect(seen).toEqual([]);
  });
});

describe('[2.3] the one job mode', () => {
  it('[2.3.1] the task is defined with the package', () => {
    expect(tasks.find('scheduler.run-job')?.description).toBe(
      'Runs one scheduled job as the run of its time, records it and exits',
    );
  });

  it('[2.3.2] runs the job as the run of its time, once', async () => {
    K8sCronJobProvider.create().attach();
    scheduler.mount({ jobs: [InvoiceScheduler] });
    const record = await runJobTask.run(['InvoiceScheduler', '2026-11-13T00:00:00Z']);
    expect(record).toMatchObject({ status: 'success', trigger: 'schedule' });
    // Kubernetes may start a time twice: the second is claimed already.
    expect(await runJobTask.run(['InvoiceScheduler', '2026-11-13T00:00:00Z'])).toBeUndefined();
    expect(seen).toEqual(['schedule@2026-11-13T00:00:00.000Z']);
  });

  it('[2.3.3] without a time, the run is the one of the minute the pod started', async () => {
    K8sCronJobProvider.create().attach();
    const record = await runJobTask.run(['InvoiceScheduler']);
    expect(record?.scheduledAt.getUTCSeconds()).toBe(0);
    expect(record?.scheduledAt.getUTCMilliseconds()).toBe(0);
  });

  it('[2.3.4] a run that fails fails the task', async () => {
    K8sCronJobProvider.create().attach();
    shouldFail = true;
    await expect(runJobTask.run(['InvoiceScheduler', '2026-11-13T00:00:00Z'])).rejects.toThrow(
      RunFailedError,
    );
  });

  it('[2.3.5] a missing job, an unknown one and a bad time are refused', async () => {
    K8sCronJobProvider.create().attach();
    await expect(runJobTask.run([])).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.scheduler.k8s.invalid-argument' }),
    );
    await expect(runJobTask.run(['InvoiceScheduler', 'tomorrow'])).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.scheduler.k8s.invalid-argument' }),
    );
    await expect(runJobTask.run(['billing.NoSuchJob'])).rejects.toThrow(JobNotFoundError);
  });

  it('[2.3.6] a store that cannot be reached fails the task, so the time is not lost silently', async () => {
    const store = memorySchedulerStore();
    store.claim = () => Promise.reject(new BadRequestError('down'));
    K8sCronJobProvider.create().scheduler({ store }).attach();
    await expect(runJobTask.run(['InvoiceScheduler', '2026-11-13T00:00:00Z'])).rejects.toThrow(
      RunFailedError,
    );
    expect(seen).toEqual([]);
  });

  it('[2.3.7] a job that ignores its signal fails the task at its timeout, without waiting for it', async () => {
    K8sCronJobProvider.create().attach();
    scheduler.mount({ jobs: [DeafScheduler] });
    const started = Date.now();
    const failed: unknown = await testTool.rejectionOf(
      runJobTask.run(['DeafScheduler', '2026-11-13T00:00:00Z']),
    );
    expect(failed).toBeInstanceOf(RunFailedError);
    expect((failed as RunFailedError).message).toContain('timeout');
    expect(Date.now() - started).toBeLessThan(1_000);
  });
});

describe('[2.4] en texts', () => {
  it('[2.4.1] every error class has a text', () => {
    const errors =
      (en as Record<string, Record<string, string> | undefined>)['leyyo.scheduler.k8s.error'] ?? {};
    expect(errors[RunFailedError.name]).toBeTypeOf('string');
  });
});
