import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { defineUnit, DeveloperError, Fqn, logger, systemInfo, type AnyClass } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { MemoryHub } from '@leyyo/common-testing';
import {
  BaseScheduler,
  DryRunRefusedError,
  memorySchedulerStore,
  Scheduler,
  scheduler,
  schedulers,
  SCHEDULER_COMMAND_CHANNELS,
  type RunRecord,
  type SchedulerStore,
} from '@leyyo/scheduler';
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';

/** Defines the class of a lazy job under an FQN, as its module would when imported. */
const defineJob = (fqn: string): AnyClass => {
  @Fqn(fqn)
  @Scheduler()
  class ReportScheduler extends BaseScheduler<{ ok: boolean }> {
    override run(): Promise<{ ok: boolean }> {
      return Promise.resolve({ ok: true });
    }
  }
  return ReportScheduler;
};

/** A lazy job's class that declares a pattern too: refused. */
const defineDeclaringJob = (fqn: string): AnyClass => {
  @Fqn(fqn)
  @Scheduler({ pattern: '0 4 * * *' })
  class DeclaringScheduler extends BaseScheduler {}
  return DeclaringScheduler;
};

/** A class under the FQN that is no job. */
const defineNoJob = (fqn: string): AnyClass => {
  @Fqn(fqn)
  class ReportBuilder {}
  return ReportBuilder;
};

interface LazyUnit {
  readonly fqn: string;
  /** How many times the unit's entry was imported. */
  loads: number;
}

let sequence = 0;

/**
 * Defines a unit whose entry defines the lazy job when it is imported, counting the imports (the
 * loader spy). Every call gives a new FQN: the catalog is global.
 */
const lazyUnit = (define: (fqn: string) => unknown = defineJob): LazyUnit => {
  sequence++;
  const fqn = `test.lazy.Report${String(sequence)}Scheduler`;
  const unit: LazyUnit = { fqn, loads: 0 };
  defineUnit(`test.lazy.Report${String(sequence)}Unit`, {
    entries: {
      [fqn]: () => {
        unit.loads++;
        define(fqn);
        return Promise.resolve();
      },
    },
  });
  return unit;
};

const codeOf = (work: () => unknown): string | undefined => {
  try {
    work();
  } catch (e) {
    return e instanceof DeveloperError ? e.code : 'not a developer error';
  }
  return undefined;
};

/**
 * A store the pods share, in memory. `isStartTaken` plays another pod that claimed the start run
 * first: this pod's claim of it is `taken`.
 */
const podStore = (isStartTaken = false): SchedulerStore => {
  const memory = memorySchedulerStore();
  return new Proxy(memory, {
    get: (target, key: keyof SchedulerStore) => {
      if (key === 'isShared') {
        return true;
      }
      if (key === 'claim') {
        return (record: RunRecord, options: Parameters<SchedulerStore['claim']>[1]) =>
          isStartTaken && record.trigger === 'start'
            ? Promise.resolve('taken' as const)
            : target.claim(record, options);
      }
      return Reflect.get(target, key) as unknown;
    },
  });
};

const NIGHT_1 = new Date('2026-11-07T03:00:00Z');
const NIGHT_2 = new Date('2026-11-08T03:00:00Z');

const outcomes = async (fqn: string): Promise<string[]> =>
  (await scheduler.history(fqn)).items.map((r) => `${r.status}:${r.skipReason ?? ''}`);

afterEach(() => {
  schedulerTesting.reset();
  logger.$testReset();
});

describe('a lazy job', () => {
  test('[scheduler-t231] its declaration is checked when it is made', () => {
    const lazy = lazyUnit();
    assert.equal(
      codeOf(() => {
        scheduler.lazy('not an fqn');
      }),
      'leyyo.scheduler.invalid-job',
    );
    assert.equal(
      codeOf(() => {
        scheduler.lazy(lazy.fqn, { timeoutMs: 0 });
      }),
      'leyyo.scheduler.invalid-job',
    );
    assert.equal(
      codeOf(() => {
        scheduler.lazy(lazy.fqn, { preloadMs: -1 });
      }),
      'leyyo.scheduler.invalid-job',
    );
    scheduler.lazy(lazy.fqn, { pattern: '0 3 * * *' });
    assert.equal(
      codeOf(() => {
        scheduler.lazy(lazy.fqn);
      }),
      'leyyo.scheduler.duplicate-job',
    );
    assert.equal(lazy.loads, 0);
  });

  test('[scheduler-t232] at start its pattern is timed and nothing is imported', async () => {
    const lazy = lazyUnit();
    const fake = ManualSchedulerProvider.create().attach();
    scheduler.lazy(lazy.fqn, { pattern: '0 3 * * *', description: 'Builds the report' });
    assert.equal(scheduler.isConfigured, true);
    scheduler.mount({ jobs: [] });
    await scheduler.start();
    testMatch.same(scheduler.jobs, [lazy.fqn]);
    assert.equal(fake.jobs.get(lazy.fqn)?.pattern, '0 3 * * *');
    assert.equal(lazy.loads, 0);
    const later = lazyUnit();
    assert.equal(
      codeOf(() => {
        scheduler.lazy(later.fqn);
      }),
      'leyyo.scheduler.lazy-after-start',
    );
  });

  test('[scheduler-t233] a broken pattern or an FQN of no unit stops the start', () => {
    const lazy = lazyUnit();
    ManualSchedulerProvider.create().attach();
    scheduler.lazy(lazy.fqn, { pattern: 'bad' });
    assert.equal(
      codeOf(() => {
        scheduler.mount({ jobs: [] });
      }),
      'leyyo.scheduler.invalid-pattern',
    );
    assert.equal(lazy.loads, 0);

    schedulerTesting.reset();
    ManualSchedulerProvider.create().attach();
    scheduler.lazy('test.lazy.NoUnitScheduler', { pattern: '0 3 * * *' });
    assert.equal(
      codeOf(() => {
        scheduler.mount({ jobs: [] });
      }),
      'leyyo.scheduler.lazy-without-unit',
    );
  });

  test('[scheduler-t234] its file is imported by the pod that claims a run, once', async () => {
    const lazy = lazyUnit();
    // Another pod claims the first night: this pod imports nothing for it.
    const memory = memorySchedulerStore();
    let isFirstClaim = true;
    const store = new Proxy(memory, {
      get: (target, key: keyof SchedulerStore) =>
        key === 'claim'
          ? (record: RunRecord, options: Parameters<SchedulerStore['claim']>[1]) => {
              if (isFirstClaim) {
                isFirstClaim = false;
                return Promise.resolve('taken' as const);
              }
              return target.claim(record, options);
            }
          : (Reflect.get(target, key) as unknown),
    });
    schedulers.attach('main', store);
    const fake = ManualSchedulerProvider.create().attach();
    scheduler.lazy(lazy.fqn, { pattern: '0 3 * * *' });
    scheduler.mount({ jobs: [] });
    await scheduler.start();

    fake.tick(lazy.fqn, NIGHT_1);
    await testTool.settle(20);
    assert.equal(lazy.loads, 0);
    testMatch.same(await outcomes(lazy.fqn), []);

    fake.tick(lazy.fqn, NIGHT_2);
    await testTool.settle(20);
    assert.equal(lazy.loads, 1);
    fake.tick(lazy.fqn, new Date('2026-11-09T03:00:00Z'));
    await testTool.settle(20);
    assert.equal(lazy.loads, 1);
    testMatch.same(await outcomes(lazy.fqn), ['success:', 'success:']);
    testMatch.like(await scheduler.state(lazy.fqn), { isLazy: true, isLoaded: true });
  });

  test('[scheduler-t235] a preload imports it just before its next time', async () => {
    const preloaded = lazyUnit();
    const claimed = lazyUnit();
    const fake = ManualSchedulerProvider.create().attach();
    // The next time is a minute and 30 ms away: a preload of a minute is due in 30 ms.
    fake.next = new Date(Date.now() + 60_030);
    scheduler.lazy(preloaded.fqn, { pattern: '0 3 * * *', preloadMs: 60_000 });
    scheduler.lazy(claimed.fqn, { pattern: '0 3 * * *' });
    scheduler.mount({ jobs: [] });
    await scheduler.start();
    assert.equal(preloaded.loads, 0);
    await testTool.settle(100);
    assert.equal(preloaded.loads, 1);
    assert.equal(claimed.loads, 0);
    testMatch.like(await scheduler.state(preloaded.fqn), { isLoaded: true });

    fake.tick(preloaded.fqn, NIGHT_1);
    await testTool.settle(20);
    assert.equal(preloaded.loads, 1);
    testMatch.same(await outcomes(preloaded.fqn), ['success:']);
  });

  test('[scheduler-t236] a job never loaded answers state and history and takes its controls', async () => {
    const lazy = lazyUnit();
    const fake = ManualSchedulerProvider.create().attach();
    scheduler.lazy(lazy.fqn, { pattern: '0 3 * * *', description: 'Builds the report' });
    scheduler.mount({ jobs: [] });
    await scheduler.start();

    testMatch.like(await scheduler.state(lazy.fqn), {
      job: lazy.fqn,
      pattern: '0 3 * * *',
      description: 'Builds the report',
      isLazy: true,
      isLoaded: false,
      isPaused: false,
    });
    testMatch.same((await scheduler.history(lazy.fqn)).items, []);

    await scheduler.pause(lazy.fqn, { reason: 'month end' });
    assert.equal((await scheduler.state(lazy.fqn)).isPaused, true);
    fake.tick(lazy.fqn, NIGHT_1);
    await testTool.settle(20);
    await scheduler.resume(lazy.fqn);
    await scheduler.disable(lazy.fqn, { reason: 'broken' });
    fake.tick(lazy.fqn, NIGHT_2);
    await testTool.settle(20);
    await scheduler.enable(lazy.fqn);
    await scheduler.schedule(lazy.fqn, {
      id: 'holiday',
      action: 'deactivate',
      at: new Date(Date.now() + 3_600_000),
    });
    assert.equal((await scheduler.state(lazy.fqn)).changes.length, 1);
    await scheduler.stopAll({ reason: 'incident' });
    assert.equal((await scheduler.state(lazy.fqn)).isStopped, true);

    testMatch.same(await outcomes(lazy.fqn), ['skipped:disabled', 'skipped:paused']);
    assert.equal(lazy.loads, 0);
  });

  test('[scheduler-t237] a remote trigger and a trigger by FQN load it on the pod that runs it', async () => {
    const lazy = lazyUnit();
    const central = MemoryHub.create();
    scheduler.hook(central.transport());
    ManualSchedulerProvider.create().attach();
    scheduler.lazy(lazy.fqn, { pattern: '0 3 * * *' });
    scheduler.mount({ jobs: [] });
    await scheduler.start();

    // The declaration answers before anything is loaded.
    assert.throws(() => scheduler.trigger(lazy.fqn, { isDryRun: true }), DryRunRefusedError);
    assert.equal(lazy.loads, 0);

    await central.publish(SCHEDULER_COMMAND_CHANNELS.triggerJob, {
      service: systemInfo.serviceName,
      job: lazy.fqn,
      by: 'alice',
    });
    await testTool.settle(20);
    assert.equal(lazy.loads, 1);
    testMatch.like((await scheduler.history(lazy.fqn)).items[0], {
      trigger: 'manual',
      status: 'success',
      triggeredBy: 'alice',
    });

    const record = await scheduler.trigger(lazy.fqn).finished;
    testMatch.like(record, { status: 'success', result: { ok: true } });
    assert.equal(lazy.loads, 1);
  });

  test('[scheduler-t238] a class that declares options too is refused', async () => {
    const declaring = lazyUnit(defineDeclaringJob);
    ManualSchedulerProvider.create().attach();
    scheduler.lazy(declaring.fqn, { pattern: '0 3 * * *' });
    scheduler.mount({ jobs: [] });
    const record = await scheduler.trigger(declaring.fqn).finished;
    assert.equal(record.status, 'failed');
    assert.match(record.error?.message ?? '', /declares pattern on its class too/);

    // A class imported before the start by other code is refused at mount.
    schedulerTesting.reset();
    const imported = lazyUnit(() => undefined);
    const cls = defineDeclaringJob(imported.fqn);
    ManualSchedulerProvider.create().attach();
    scheduler.lazy(imported.fqn, { pattern: '0 3 * * *' });
    assert.equal(
      codeOf(() => {
        scheduler.mount({ jobs: [cls] });
      }),
      'leyyo.scheduler.lazy-declared-twice',
    );
  });

  test('[scheduler-t239] a load that fails fails its run, logged once, and the next run tries again', async () => {
    const lines = logger.$testCapture();
    let isGone = true;
    const flaky = lazyUnit((fqn) => {
      if (isGone) {
        throw new Error('Cannot find module ./report.scheduler.ts');
      }
      defineJob(fqn);
    });
    const noJob = lazyUnit(defineNoJob);
    const elsewhere = lazyUnit((fqn) => defineJob(`${fqn}Elsewhere`));
    const fake = ManualSchedulerProvider.create().attach();
    scheduler.lazy(flaky.fqn, { pattern: '0 3 * * *' });
    scheduler.lazy(noJob.fqn);
    scheduler.lazy(elsewhere.fqn);
    scheduler.mount({ jobs: [] });
    await scheduler.start();

    fake.tick(flaky.fqn, NIGHT_1);
    await testTool.settle(20);
    const [failed] = (await scheduler.history(flaky.fqn)).items;
    testMatch.like(failed, { status: 'failed', errorCount: 1, error: { name: 'DeveloperError' } });
    assert.match(failed?.error?.message ?? '', /could not be loaded/);
    assert.equal(
      lines.filter((l) => l.level === 'error' && l.message.startsWith('lazy job not loaded'))
        .length,
      1,
    );

    isGone = false;
    fake.tick(flaky.fqn, NIGHT_2);
    await testTool.settle(20);
    testMatch.same(await outcomes(flaky.fqn), ['success:', 'failed:']);

    const notAJob = await scheduler.trigger(noJob.fqn).finished;
    assert.equal(notAJob.status, 'failed');
    assert.match(notAJob.error?.message ?? '', /is not a class of @Scheduler/);

    const mismatch = await scheduler.trigger(elsewhere.fqn).finished;
    assert.equal(mismatch.status, 'failed');
    assert.match(mismatch.error?.message ?? '', /defines no target with that FQN/);
  });

  test('[scheduler-t246] a lazy job that runs at start is imported at start by the pod that claims that run only', async () => {
    // This pod claims the start run: it imports the file at start and runs it once.
    const lazy = lazyUnit();
    schedulers.attach('main', podStore());
    ManualSchedulerProvider.create().attach();
    scheduler.lazy(lazy.fqn, { pattern: '0 3 * * *', shouldRunOnStart: true });
    scheduler.mount({ jobs: [] });
    await scheduler.start();
    await testTool.until(async () => (await outcomes(lazy.fqn)).length === 1);
    assert.equal(lazy.loads, 1);
    const [run] = (await scheduler.history(lazy.fqn)).items;
    testMatch.like(run, { trigger: 'start', status: 'success' });
    testMatch.like(await scheduler.state(lazy.fqn), { isLazy: true, isLoaded: true });

    // Another pod claimed the start run first: this pod imports nothing and runs nothing.
    schedulerTesting.reset();
    const other = lazyUnit();
    schedulers.attach('main', podStore(true));
    ManualSchedulerProvider.create().attach();
    scheduler.lazy(other.fqn, { pattern: '0 3 * * *', shouldRunOnStart: true });
    scheduler.mount({ jobs: [] });
    await scheduler.start();
    await testTool.settle(30);
    assert.equal(other.loads, 0);
    testMatch.same(await outcomes(other.fqn), []);
    testMatch.like(await scheduler.state(other.fqn), { isLoaded: false });
  });

  test('[scheduler-t247] a missed time of a lazy job runs once at start and imports it then', async () => {
    const lazy = lazyUnit();
    // Times of the last days: the start removes runs older than 30 days (a fixed date expired).
    const planned = daysAgoAt(3, 3);
    const missedAt = daysAgoAt(1, 3);
    const store = podStore();
    await store.update({
      job: lazy.fqn,
      runId: 'planned-1',
      trigger: 'schedule',
      scheduledAt: planned,
      startedAt: planned,
      pod: 'gone',
      status: 'success',
      errorCount: 0,
      correlationId: 'planned-1',
      isDryRun: false,
      timezone: 'UTC',
    });
    schedulers.attach('main', store);
    const fake = ManualSchedulerProvider.create().attach();
    fake.missed = missedAt;
    scheduler.lazy(lazy.fqn, { pattern: '0 3 * * *', misfirePolicy: 'run-once' });
    scheduler.mount({ jobs: [] });
    await scheduler.start();
    await testTool.until(async () => (await outcomes(lazy.fqn)).length === 2);
    assert.equal(lazy.loads, 1);
    const [missed] = (await scheduler.history(lazy.fqn)).items;
    testMatch.like(missed, { trigger: 'misfire', status: 'success' });
    testMatch.same(missed?.scheduledAt, missedAt);
  });
});

/** The given hour (UTC) of the day `days` before today. */
function daysAgoAt(days: number, hour: number): Date {
  const at = new Date(Date.now() - days * 86_400_000);
  at.setUTCHours(hour, 0, 0, 0);
  return at;
}
