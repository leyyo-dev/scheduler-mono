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
import { testMatch } from '@leyyo/core/testing';
import { scheduler } from '@leyyo/scheduler';
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';

// A file of its own: the catalog keeps the unit of a record over `$testReset`, so the record of the
// job here, whose load imports the class, cannot follow the records of `isolated.test.ts`.
const FQN = 'scheduler-test.IsolatedReportScheduler';
const JOB_URL = new URL('./fixtures/isolated/report.scheduler.ts', import.meta.url).href;
const DATA = { pattern: '0 3 * * *', onError: 'continue' };

beforeEach(() => {
  vi.stubEnv('LEYYO_LAZY', 'off');
});

afterEach(async () => {
  vi.unstubAllEnvs();
  schedulerTesting.reset();
  catalog.$testReset();
  developerWarnings.$testReset();
  logger.$testReset();
  await isolated.$testReset();
});

describe('a job of @Lazy() @Isolated() with LEYYO_LAZY=off', () => {
  test('[scheduler-t359] a job loaded before the start (LEYYO_LAZY=off) runs on the main thread (scheduler-272)', async () => {
    const counter = { loads: 0 };
    const record: LazyRecord = {
      fqn: FQN,
      kind: 'scheduler',
      file: 'test/fixtures/isolated/report.scheduler.ts',
      data: DATA,
      hash: lazyRecords.hashOf('scheduler', DATA),
      load: async () => {
        counter.loads++;
        await import('./fixtures/isolated/report.scheduler.ts');
      },
      url: JOB_URL,
      isolated: true,
    };
    lazyRecords.register(record);
    // What LEYYO_LAZY=off does before the start: every recorded class is imported.
    await catalog.resolve(FQN);
    ManualSchedulerProvider.create().attach();
    scheduler.mount();
    await scheduler.start();
    testMatch.like(await scheduler.state(FQN), { isLazy: false, isIsolated: false });
    const run = await scheduler.trigger(FQN).finished;
    testMatch.like(run, { status: 'partial' });
    testMatch.like(run.result, { isWorker: false, payloadMode: 'scheduled' });
    assert.equal(counter.loads, 1);
    assert.equal(isolated.running, 0);
  });
});
