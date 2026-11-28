import { afterEach, beforeEach, describe, test } from 'vitest';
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

/**
 * Workers of the tests load the TypeScript sources of the packages, as the test process does; a
 * job's worker takes the Node.js options of the process.
 */
const WORKER_ARGV = ['--conditions=@leyyo/scheduler-mono', '--import', 'tsx'];
let execArgv: string[] = [];

beforeEach(() => {
  execArgv = [...process.execArgv];
  process.execArgv.push(...WORKER_ARGV);
});

afterEach(async () => {
  process.execArgv.splice(0, process.execArgv.length, ...execArgv);
  schedulerTesting.reset();
  catalog.$testReset();
  developerWarnings.$testReset();
  logger.$testReset();
  await isolated.$testReset();
});

/** The record `leyyo gen` writes for the job, with its URL; `loads` counts imports on this thread. */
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
});
