import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  catalog,
  DeveloperError,
  developerWarnings,
  Fqn,
  Lazy,
  lazyRecords,
  logger,
  type AnyClass,
  type LazyRecord,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { BaseScheduler, Scheduler, scheduler, type JobOptions } from '@leyyo/scheduler';
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';

/** Defines the class of a `@Lazy()` job under an FQN, as its module would when imported. */
const defineJob = (fqn: string, options: JobOptions): AnyClass => {
  @Fqn(fqn)
  @Lazy()
  @Scheduler(options)
  class ReportScheduler extends BaseScheduler<{ ok: boolean }> {
    override run(): Promise<{ ok: boolean }> {
      return Promise.resolve({ ok: true });
    }
  }
  return ReportScheduler;
};

interface RecordedJob {
  readonly fqn: string;
  readonly record: LazyRecord;
  /** How many times the job's file was imported. */
  loads: number;
}

let sequence = 0;

/**
 * Registers the record of a `@Lazy()` job, as `src/leyyo/gen/lazy.ts` does: `recorded` is what
 * `leyyo extract` read from the decorator, `declared` what the class declares when it is imported (they
 * differ for a stale record). Every call gives a new FQN: the catalog is global.
 */
const recordedJob = (recorded: JobOptions, declared: JobOptions = recorded): RecordedJob => {
  sequence++;
  const fqn = `test.lazy-record.Report${String(sequence)}Scheduler`;
  const job: RecordedJob = {
    fqn,
    loads: 0,
    record: {
      fqn,
      kind: 'scheduler',
      file: `src/report-${String(sequence)}.scheduler.ts`,
      data: { ...recorded },
      hash: lazyRecords.hashOf('scheduler', recorded),
      load: () => {
        job.loads++;
        defineJob(fqn, declared);
        return Promise.resolve();
      },
    },
  };
  lazyRecords.register(job.record);
  return job;
};

const NIGHT_1 = new Date('2026-11-07T03:00:00Z');
const NIGHT_2 = new Date('2026-11-08T03:00:00Z');

const codeOf = (work: () => unknown): string | undefined => {
  try {
    work();
  } catch (e) {
    return e instanceof DeveloperError ? e.code : 'not a developer error';
  }
  return undefined;
};

/** The stale-record warnings about the FQN among the captured lines. */
const staleOf = (lines: ReturnType<typeof logger.$testCapture>, fqn: string): number =>
  lines.filter(
    (l) => l.error?.code === 'leyyo.core.lazy.stale.record' && l.error.params?.['fqn'] === fqn,
  ).length;

afterEach(() => {
  schedulerTesting.reset();
  catalog.$testReset();
  developerWarnings.$testReset();
  logger.$testReset();
});

describe('a job of @Lazy()', () => {
  test('[scheduler-t264] is timed from its record at start and its file loads on its first run', async () => {
    const job = recordedJob({ pattern: '0 3 * * *', description: 'Builds the report' });
    const fake = ManualSchedulerProvider.create().attach();
    assert.equal(scheduler.isConfigured, true);
    scheduler.mount({ jobs: [] });
    await scheduler.start();
    assert.equal(fake.jobs.get(job.fqn)?.pattern, '0 3 * * *');
    testMatch.like(await scheduler.state(job.fqn), {
      description: 'Builds the report',
      isLazy: true,
      isLoaded: false,
    });
    assert.equal(job.loads, 0);

    const lines = logger.$testCapture();
    fake.tick(job.fqn, NIGHT_1);
    await testTool.settle(20);
    fake.tick(job.fqn, NIGHT_2);
    await testTool.settle(20);
    assert.equal(job.loads, 1);
    testMatch.same(
      (await scheduler.history(job.fqn)).items.map((r) => r.status),
      ['success', 'success'],
    );
    testMatch.like(await scheduler.state(job.fqn), { isLazy: true, isLoaded: true });
    // The options on the class are the recorded ones: no second source, no warning.
    assert.equal(staleOf(lines, job.fqn), 0);
  });

  test('[scheduler-t265] a stale record warns at the first load, a loaded class runs eager, and a broken record stops the start', async () => {
    // `leyyo extract` was not run after the pattern changed: timed by the record until the next start.
    const stale = recordedJob({ pattern: '0 3 * * *' }, { pattern: '0 4 * * *' });
    const fake = ManualSchedulerProvider.create().attach();
    const lines = logger.$testCapture();
    scheduler.mount({ jobs: [] });
    await scheduler.start();
    fake.tick(stale.fqn, NIGHT_1);
    await testTool.settle(20);
    assert.equal(stale.loads, 1);
    assert.equal(staleOf(lines, stale.fqn), 1);
    testMatch.same(
      (await scheduler.history(stale.fqn)).items.map((r) => r.status),
      ['success'],
    );

    // Loaded at start (`LEYYO_LAZY=off`, or imported by other code): mounted from its class, and
    // its record compared with it there.
    schedulerTesting.reset();
    catalog.$testReset();
    const loaded = recordedJob({ pattern: '0 3 * * *' }, { pattern: '0 5 * * *' });
    await catalog.resolve(loaded.fqn);
    ManualSchedulerProvider.create().attach();
    scheduler.mount();
    testMatch.like(await scheduler.state(loaded.fqn), { pattern: '0 5 * * *', isLazy: false });
    assert.equal(staleOf(lines, loaded.fqn), 1);

    // A broken pattern in a record stops the start, importing nothing.
    schedulerTesting.reset();
    catalog.$testReset();
    const broken = recordedJob({ pattern: 'bad' });
    ManualSchedulerProvider.create().attach();
    assert.equal(
      codeOf(() => {
        scheduler.mount({ jobs: [] });
      }),
      'leyyo.scheduler.invalid-pattern',
    );
    assert.equal(broken.loads, 0);

    // Declared with scheduler.lazy as well: two declarations of one job.
    schedulerTesting.reset();
    catalog.$testReset();
    const twice = recordedJob({ pattern: '0 3 * * *' });
    ManualSchedulerProvider.create().attach();
    scheduler.lazy(twice.fqn, { pattern: '0 3 * * *' });
    assert.equal(
      codeOf(() => {
        scheduler.mount({ jobs: [] });
      }),
      'leyyo.scheduler.duplicate-job',
    );
  });
});
