import { afterEach, beforeEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  catalog,
  developerWarnings,
  isolated,
  lazyRecords,
  logger,
  type LazyRecord,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { scheduler, type RunRecord } from '@leyyo/scheduler';
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';
import type { IsolatedReportResult } from './fixtures/isolated/report.scheduler.ts';

const FQN = 'scheduler-test.IsolatedReportScheduler';
const JOB_URL = new URL('./fixtures/isolated/report.scheduler.ts', import.meta.url).href;
const IMPORTER_URL = new URL('./fixtures/isolated/importer.ts', import.meta.url).href;
const DATA = { pattern: '0 3 * * *', onError: 'continue' };
const NIGHT = new Date('2026-11-07T03:00:00Z');

beforeEach(() => {
  // Workers of the tests load the TypeScript sources of the packages, as the test process does. A
  // worker inherits the options the process started with, never a change of `process.execArgv`,
  // and the scheduler gives its runs none, so the test sets them for every run.
  isolated.$testUseExecArgv(['--conditions=@leyyo/scheduler-mono', '--import', 'tsx']);
});

afterEach(async () => {
  schedulerTesting.reset();
  catalog.$testReset();
  developerWarnings.$testReset();
  logger.$testReset();
  await isolated.$testReset();
});

/** The record `leyyo extract` writes for the job, with its URL; `loads` counts imports on this thread. */
const register = (
  options: { readonly url?: string; readonly data?: Record<string, unknown> } = {},
): { loads: number } => {
  const counter = { loads: 0 };
  const data = options.data ?? DATA;
  const record: LazyRecord = {
    fqn: FQN,
    kind: 'scheduler',
    file: 'test/fixtures/isolated/report.scheduler.ts',
    data,
    hash: lazyRecords.hashOf('scheduler', data),
    load: () => {
      counter.loads++;
      return Promise.resolve();
    },
    url: options.url ?? JOB_URL,
    isolated: true,
  };
  lazyRecords.register(record);
  return counter;
};

/** Waits for the newest run of the job to end. */
const ended = async (): Promise<RunRecord> => {
  let last: RunRecord | undefined;
  await testTool.until(
    async () => {
      last = (await scheduler.history(FQN)).items[0];
      return last !== undefined && last.status !== 'running';
    },
    { timeoutMs: 20_000 },
  );
  assert.ok(last !== undefined);
  return last;
};

describe('a job of @Lazy() @Isolated()', { timeout: 60_000 }, () => {
  test('[scheduler-t269] runs each run in a worker with its cron context, progress and errors, never importing the class here', async () => {
    const job = register();
    const fake = ManualSchedulerProvider.create().attach();
    scheduler.mount({ jobs: [] });
    await scheduler.start();
    assert.equal(fake.jobs.get(FQN)?.pattern, '0 3 * * *');
    testMatch.like(await scheduler.state(FQN), {
      isLazy: true,
      isLoaded: false,
      isIsolated: true,
    });

    const lines = logger.$testCapture();
    fake.tick(FQN, NIGHT);
    const scheduled = await ended();
    testMatch.like(scheduled, {
      status: 'partial',
      errorCount: 1,
      error: { name: 'NotFoundError', ref: 'b' },
      progress: { current: 2, total: 2, key: 'b' },
    });
    const result = scheduled.result as IsolatedReportResult | undefined;
    testMatch.same(result, {
      isWorker: true,
      kind: 'cron',
      correlationId: scheduled.correlationId,
      job: FQN,
      runId: scheduled.runId,
      scheduledAt: NIGHT.toISOString(),
      payloadMode: 'scheduled',
      isDryRun: false,
    });
    // The worker's lines are written here, in the run's context.
    const built = lines.find((l) => l.message === 'report built');
    assert.equal(built?.context?.correlationId, scheduled.correlationId);

    const triggered = scheduler.trigger(FQN, {
      payload: { mode: 'manual' },
      correlationId: 'corr-manual-1',
    });
    const manual = await triggered.finished;
    testMatch.like(manual, { status: 'partial', correlationId: 'corr-manual-1' });
    testMatch.like(manual.result, { payloadMode: 'manual', correlationId: 'corr-manual-1' });

    // Every run imported the class in its own worker, terminated after it; never here.
    assert.equal(job.loads, 0);
    testMatch.like(await scheduler.state(FQN), { isLoaded: false });
    await testTool.until(() => isolated.running === 0, { timeoutMs: 15_000 });
    // The worker imported its class on purpose: no warning of a lazy class loaded at start, and
    // the record fits the class.
    assert.equal(
      lines.filter(
        (l) =>
          l.error?.code === 'leyyo.core.lazy.loaded.at.start' ||
          l.error?.code === 'leyyo.scheduler.isolated.stale.record',
      ).length,
      0,
    );
  });

  test('[scheduler-t270] a failure, the timeout and a module that does not export the class end the run through the scheduler; a stale record warns in the worker', async () => {
    // The record says `timeoutMs`, the class does not: stale, timed by the record all the same.
    register({ data: { ...DATA, timeoutMs: 1_500 } });
    ManualSchedulerProvider.create().attach();
    scheduler.mount({ jobs: [] });
    await scheduler.start();
    const lines = logger.$testCapture();

    const failed = await scheduler.trigger(FQN, { payload: { mode: 'fail' } }).finished;
    testMatch.like(failed, {
      status: 'failed',
      errorCount: 1,
      error: { name: 'ServiceUnavailableError' },
    });
    // Logged once, in the worker where it was thrown (its lines may come after the answer).
    const thrown = (): number =>
      lines.filter((l) => l.error?.name === 'leyyo.core.ServiceUnavailableError').length;
    await testTool.until(() => thrown() > 0, { timeoutMs: 10_000 });
    await testTool.settle(50);
    assert.equal(thrown(), 1);

    assert.ok(lines.some((l) => l.error?.code === 'leyyo.scheduler.isolated.stale.record'));

    const timedOut = await scheduler.trigger(FQN, { payload: { mode: 'hang' } }).finished;
    testMatch.like(timedOut, { status: 'timeout', error: { name: 'RunTimeoutError' } });
    await testTool.until(() => isolated.running === 0, { timeoutMs: 15_000 });

    // A stale record: the file of the URL only imports the class.
    schedulerTesting.reset();
    catalog.$testReset();
    register({ url: IMPORTER_URL });
    ManualSchedulerProvider.create().attach();
    scheduler.mount({ jobs: [] });
    await scheduler.start();
    const wrong = await scheduler.trigger(FQN).finished;
    testMatch.like(wrong, { status: 'failed', error: { name: 'DeveloperError' } });
    const logged = lines.find((l) => l.message === 'isolated run failed in its worker');
    assert.equal(logged?.error?.code, 'leyyo.core.isolated.wrong-module');
  });

  test('[scheduler-t356] a dry run reaches the worker as a dry run (scheduler-272)', async () => {
    register({ data: { ...DATA, canDryRun: true } });
    ManualSchedulerProvider.create().attach();
    scheduler.mount({ jobs: [] });
    await scheduler.start();
    const dry = await scheduler.trigger(FQN, { isDryRun: true }).finished;
    testMatch.like(dry, { status: 'partial', isDryRun: true });
    testMatch.like(dry.result, { isWorker: true, isDryRun: true });
    await testTool.until(() => isolated.running === 0, { timeoutMs: 15_000 });
  });

  test('[scheduler-t404] a drain that cuts an isolated run ends it interrupted, unless it said its work is done', async () => {
    for (const [mode, status] of [
      ['hang', 'interrupted'],
      ['done', 'success'],
    ] as const) {
      schedulerTesting.reset();
      register();
      ManualSchedulerProvider.create()
        .scheduler({ heartbeatMs: 1_000, shutdownWaitMs: 10_000 })
        .attach();
      scheduler.mount({ jobs: [] });
      await scheduler.start();
      const triggered = scheduler.trigger(FQN, { payload: { mode } });
      await testTool.until(
        async () => (await scheduler.history(FQN)).items[0]?.progress?.current === 1,
        { timeoutMs: 15_000 },
      );
      await scheduler.drain();
      assert.equal((await triggered.finished).status, status, mode);
      await testTool.until(() => isolated.running === 0, { timeoutMs: 15_000 });
    }
  });

  test('[scheduler-t357] a cancel aborts the worker, whose job sees its signal (scheduler-272)', async () => {
    register();
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [] });
    await scheduler.start();
    const lines = logger.$testCapture();
    const triggered = scheduler.trigger(FQN, { payload: { mode: 'hang' } });
    await testTool.until(
      async () => (await scheduler.history(FQN)).items[0]?.progress?.current === 1,
      { timeoutMs: 15_000 },
    );
    await scheduler.cancel(triggered.runId, { reason: 'test' });
    testMatch.like(await triggered.finished, { status: 'cancelled' });
    await testTool.until(() => lines.some((l) => l.message === 'hang aborted'), {
      timeoutMs: 10_000,
    });
    await testTool.until(() => isolated.running === 0, { timeoutMs: 15_000 });
  });

  test('[scheduler-t358] a worker whose job ignores the cancel is terminated after one heartbeat (scheduler-272)', async () => {
    register();
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [] });
    await scheduler.start();
    const triggered = scheduler.trigger(FQN, { payload: { mode: 'stubborn' } });
    await testTool.until(
      async () => (await scheduler.history(FQN)).items[0]?.progress?.current === 1,
      { timeoutMs: 15_000 },
    );
    assert.equal(isolated.running, 1);
    const cancelledAt = Date.now();
    await scheduler.cancel(triggered.runId);
    testMatch.like(await triggered.finished, { status: 'cancelled' });
    await testTool.until(() => isolated.running === 0, { timeoutMs: 15_000 });
    // Terminated after the grace of one heartbeat, not when the job returned (it never does).
    assert.ok(Date.now() - cancelledAt >= 900);
  });

  test('[scheduler-t360] a failed answer whose error never came back fails the run with isolated-error-lost (scheduler-272)', async () => {
    register();
    ManualSchedulerProvider.create().attach();
    scheduler.mount({ jobs: [] });
    await scheduler.start();
    const entry = vi.spyOn(isolated, 'entry').mockReturnValue({
      run: () => Promise.resolve({ ok: false, added: 3 }),
    } as unknown as ReturnType<typeof isolated.entry>);
    try {
      const lost = await scheduler.trigger(FQN).finished;
      testMatch.like(lost, {
        status: 'failed',
        error: {
          name: 'DeveloperError',
          message: 'The error that ended an isolated run did not reach the main thread',
        },
      });
    } finally {
      entry.mockRestore();
    }
  });
});
