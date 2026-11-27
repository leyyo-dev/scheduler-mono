import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, ConfigLoadError, DeveloperError } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  BaseScheduler,
  memorySchedulerStore,
  Scheduler,
  scheduler,
  SchedulerConfig,
  type RunRecord,
} from '@leyyo/scheduler';
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';
import { schedulerStoreSuite } from '@leyyo/scheduler/testing/suite';

schedulerStoreSuite(4, async () => {
  const store = memorySchedulerStore();
  await store.open();
  return store;
});

const STALE = { canOverlap: true, staleBefore: new Date(0), staleMs: 30_000 };

/** A run of `job` started `minute` minutes after midnight, ended unless `status` says otherwise. */
const run = (job: string, minute: number, status: RunRecord['status'] = 'success'): RunRecord => {
  const startedAt = new Date(Date.UTC(2026, 10, 27, 0, minute));
  return {
    job,
    runId: `${job}-${String(minute)}`,
    trigger: 'schedule',
    scheduledAt: startedAt,
    startedAt,
    ...(status === 'running' ? {} : { finishedAt: startedAt, durationMs: 0 }),
    pod: 'pod-1',
    status,
    errorCount: 0,
    correlationId: `c-${String(minute)}`,
    isDryRun: false,
    timezone: 'UTC',
  };
};

const idsOf = (items: readonly RunRecord[]): string[] => items.map((r) => r.runId);

describe('memory store cap', () => {
  afterEach(() => {
    schedulerTesting.reset();
  });

  test('[scheduler-t260] keeps at most maxRunsPerJob runs per job, dropping the oldest; history pages newest first', async () => {
    const store = memorySchedulerStore({ maxRunsPerJob: 3 });
    await store.open();
    // Added out of order: the oldest by startedAt goes first, not the first added.
    for (const minute of [2, 1, 3, 4, 5]) {
      assert.equal(await store.claim(run('a.Job', minute), STALE), 'claimed');
    }
    await store.claim(run('b.Job', 1), STALE);
    const page = await store.listRuns('a.Job', { limit: 2, offset: 0 });
    assert.equal(page.total, 3);
    testMatch.same(idsOf(page.items), ['a.Job-5', 'a.Job-4']);
    const next = await store.listRuns('a.Job', { limit: 2, offset: 2 });
    assert.equal(next.total, 3);
    testMatch.same(idsOf(next.items), ['a.Job-3']);
    assert.equal(await store.findRun('a.Job-1'), undefined);
    assert.equal(await store.findRun('a.Job-2'), undefined);
    assert.equal((await store.listRuns('b.Job', { limit: 10, offset: 0 })).total, 1);
    // The age still applies besides the cap: a.Job-3 and b.Job-1 started before 00:04.
    assert.equal(await store.purge(new Date(Date.UTC(2026, 10, 27, 0, 4))), 2);
    assert.equal((await store.listRuns('a.Job', { limit: 10, offset: 0 })).total, 2);
    assert.equal((await store.listRuns('b.Job', { limit: 10, offset: 0 })).total, 0);
  });

  test('[scheduler-t261] a running run is never dropped; the job shrinks to the cap once its runs end', async () => {
    const store = memorySchedulerStore({ maxRunsPerJob: 2 });
    await store.open();
    await store.claim(run('a.Job', 1, 'running'), STALE);
    await store.claim(run('a.Job', 2, 'running'), STALE);
    await store.claim(run('a.Job', 3, 'running'), STALE);
    await store.claim(run('a.Job', 4), STALE);
    // Three running and one ended over a cap of 2: only the ended one can go, and it is the newest.
    testMatch.same(idsOf((await store.listRuns('a.Job', { limit: 10, offset: 0 })).items), [
      'a.Job-3',
      'a.Job-2',
      'a.Job-1',
    ]);
    await store.update(run('a.Job', 1, 'failed'));
    testMatch.same(idsOf((await store.listRuns('a.Job', { limit: 10, offset: 0 })).items), [
      'a.Job-3',
      'a.Job-2',
    ]);
    await store.update(run('a.Job', 2));
    await store.update(run('a.Job', 3));
    const page = await store.listRuns('a.Job', { limit: 10, offset: 0 });
    assert.equal(page.total, 2);
    testMatch.same(
      page.items.map((r) => r.status),
      ['success', 'success'],
    );
  });

  test('[scheduler-t262] maxRunsPerJob must be a positive integer; 100 by default', async () => {
    for (const maxRunsPerJob of [0, -1, 1.5]) {
      assert.throws(
        () => memorySchedulerStore({ maxRunsPerJob }),
        testMatch.error({ code: 'leyyo.scheduler.invalid-options' }),
      );
      assert.throws(() => memorySchedulerStore({ maxRunsPerJob }), DeveloperError);
    }
    const store = memorySchedulerStore();
    for (let minute = 0; minute < 105; minute++) {
      await store.claim(run('a.Job', minute), STALE);
    }
    const page = await store.listRuns('a.Job', { limit: 1, offset: 99 });
    assert.equal(page.total, 100);
    testMatch.same(idsOf(page.items), ['a.Job-5']);
  });

  test('[scheduler-t263] SCHEDULER_MAX_RUNS_PER_JOB caps the default store, also while a hook keeps the history', async () => {
    try {
      config.load({ sources: [testTool.source({ SCHEDULER_MAX_RUNS_PER_JOB: '2' })] });
      testMatch.like(config.get(SchedulerConfig), { maxRunsPerJob: 2 });
      @Scheduler({ pattern: '0 3 * * *' })
      class CappedScheduler extends BaseScheduler<{ ok: boolean }> {
        override run(): Promise<{ ok: boolean }> {
          return Promise.resolve({ ok: true });
        }
      }
      ManualSchedulerProvider.create().attach();
      scheduler.hook({}, { keepsHistory: true });
      scheduler.mount({ jobs: [CappedScheduler] });
      await scheduler.start();
      const runIds: string[] = [];
      for (let index = 0; index < 4; index++) {
        runIds.push((await scheduler.trigger(CappedScheduler).finished).runId);
      }
      const list = await scheduler.history(CappedScheduler);
      assert.equal(list.pagination.total, 2);
      testMatch.same(
        list.items.map((r) => r.runId),
        runIds.slice(2).reverse(),
      );
      config.$testReset();
      assert.throws(() => {
        config.load({ sources: [testTool.source({ SCHEDULER_MAX_RUNS_PER_JOB: '0' })] });
      }, ConfigLoadError);
    } finally {
      config.$testReset();
    }
  });
});
