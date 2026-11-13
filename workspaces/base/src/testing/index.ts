import { afterEach, describe, expect, it } from 'vitest';
import { DeveloperError, provider, type AnyClass } from '@leyyo/core';
import type { SchedulerOptions, SchedulerProvider } from '../provider.ts';
import type { RunRecord } from '../run.ts';
import type { SchedulerStore } from '../store.ts';
import { scheduler, type TriggerOptions } from '../scheduler.ts';

/** Runs jobs in tests, at once, without waiting for their pattern. */
class SchedulerTesting {
  /** Runs the job now and gives its record when it ends: status, result, progress, errors. */
  run(job: AnyClass, options: TriggerOptions = {}): Promise<RunRecord> {
    return scheduler.trigger(job, options).finished;
  }

  /** Forgets the jobs, the runs and the timing provider, so a test starts again. */
  reset(): void {
    scheduler.$testReset();
    provider.$testClear('scheduler');
  }
}

/** Runs jobs in tests: `await schedulerTesting.run(InvoiceScheduler, { payload })`. */
export const schedulerTesting = new SchedulerTesting();

const wait = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

/**
 * The behaviour every timing provider must have:
 * `schedulerSuite(2, (options) => CronerProvider.create().scheduler(options).attach())`.
 */
export function schedulerSuite(
  file: number,
  create: (options: SchedulerOptions) => SchedulerProvider,
): void {
  describe(`[${String(file)}.1] timing provider`, () => {
    afterEach(() => {
      schedulerTesting.reset();
    });

    it(`[${String(file)}.1.1] a job of every second is due at whole seconds`, async () => {
      const timing = create({});
      const times: Date[] = [];
      timing.check('* * * * * *', 'UTC');
      timing.addJob({
        id: 'suite.EverySecond',
        pattern: '* * * * * *',
        timezone: 'UTC',
        due: (at) => times.push(at),
      });
      timing.start();
      await wait(2_300);
      timing.stop();
      expect(times.length).toBeGreaterThanOrEqual(2);
      for (const at of times) {
        expect(at.getUTCMilliseconds(), 'the time of the pattern').toBe(0);
      }
    });

    it(`[${String(file)}.1.2] nothing is due after stop`, async () => {
      const timing = create({});
      const times: Date[] = [];
      timing.addJob({
        id: 'suite.Stopped',
        pattern: '* * * * * *',
        timezone: 'UTC',
        due: (at) => times.push(at),
      });
      timing.start();
      timing.stop();
      await wait(1_300);
      expect(times).toEqual([]);
    });

    it(`[${String(file)}.1.3] an invalid pattern is a developer error`, () => {
      const timing = create({});
      let error: unknown;
      try {
        timing.check('not a pattern', 'UTC');
      } catch (e) {
        error = e;
      }
      expect(error).toBeInstanceOf(DeveloperError);
      expect((error as DeveloperError).code).toBe('leyyo.scheduler.invalid-pattern');
    });

    it(`[${String(file)}.1.4] the Leyyo options reach the provider`, () => {
      const timing = create({ maxConcurrency: 2, shutdownWaitMs: 5_000, heartbeatMs: 1_000 });
      expect(timing.area).toBe('scheduler');
      expect(timing.maxConcurrency).toBe(2);
      expect(timing.shutdownWaitMs).toBe(5_000);
      expect(timing.heartbeatMs).toBe(1_000);
    });

    it(`[${String(file)}.1.5] the latest time of a pattern in a span, for missed times`, () => {
      const timing = create({});
      if (timing.lastDue === undefined) {
        return;
      }
      const at = (iso: string): Date => new Date(iso);
      // 03:00 in Istanbul is 00:00 UTC; `before` counts, `after` does not.
      const nightly = (after: string, before: string): Date | undefined =>
        timing.lastDue?.('0 3 * * *', 'Europe/Istanbul', at(after), at(before));
      expect(nightly('2026-11-10T00:00:00Z', '2026-11-13T00:00:00Z')).toEqual(
        at('2026-11-13T00:00:00Z'),
      );
      expect(nightly('2026-11-10T00:00:00Z', '2026-11-12T23:59:59Z')).toEqual(
        at('2026-11-12T00:00:00Z'),
      );
      expect(nightly('2026-11-12T00:00:00Z', '2026-11-12T23:00:00Z')).toBeUndefined();
      expect(
        timing.lastDue(
          '*/10 * * * * *',
          'UTC',
          at('2026-11-13T00:00:00Z'),
          at('2026-11-13T00:00:25.500Z'),
        ),
      ).toEqual(at('2026-11-13T00:00:20Z'));
    });
  });
}

const record = (overrides: Partial<RunRecord> & Pick<RunRecord, 'runId'>): RunRecord => ({
  job: 'suite.StoreJob',
  trigger: 'schedule',
  scheduledAt: new Date('2026-11-07T03:00:00.000Z'),
  startedAt: new Date('2026-11-07T03:00:00.120Z'),
  heartbeatAt: new Date('2026-11-07T03:00:00.120Z'),
  pod: 'pod-a',
  status: 'running',
  errorCount: 0,
  correlationId: overrides.runId,
  isDryRun: false,
  timezone: 'Europe/Istanbul',
  ...overrides,
});

/**
 * The behaviour every store must have: `schedulerStoreSuite(4, () => openedStore())`. The
 * factory gives a new, opened and empty store for each test.
 */
export function schedulerStoreSuite(file: number, create: () => Promise<SchedulerStore>): void {
  const id = (suite: number, test?: number): string =>
    `[${String(file)}.${String(suite)}${test === undefined ? '' : `.${String(test)}`}]`;

  describe(`${id(1)} store`, () => {
    it(`${id(1, 1)} the first claim of a run id wins; a second one finds it taken`, async () => {
      const store = await create();
      const options = { canOverlap: true, staleBefore: new Date(0) };
      expect(await store.claim(record({ runId: 'r-1' }), options)).toBe('claimed');
      expect(await store.claim(record({ runId: 'r-1', pod: 'pod-b' }), options)).toBe('taken');
      expect((await store.findRun('r-1'))?.pod).toBe('pod-a');
    });

    it(`${id(1, 2)} a run of a job still going makes the next one an overlap`, async () => {
      const store = await create();
      const staleBefore = new Date('2026-11-07T03:00:00.000Z');
      await store.claim(record({ runId: 'r-1' }), { canOverlap: true, staleBefore });
      const next = record({ runId: 'r-2', startedAt: new Date('2026-11-07T03:01:00.000Z') });
      expect(await store.claim(next, { canOverlap: false, staleBefore })).toBe('overlap');
      const skipped = await store.findRun('r-2');
      expect(skipped?.status).toBe('skipped');
      expect(skipped?.skipReason).toBe('overlap');
      expect(await store.claim(record({ runId: 'r-3' }), { canOverlap: true, staleBefore })).toBe(
        'claimed',
      );
    });

    it(`${id(1, 3)} a running run without a fresh heartbeat does not count`, async () => {
      const store = await create();
      await store.claim(record({ runId: 'r-1' }), { canOverlap: true, staleBefore: new Date(0) });
      const later = new Date('2026-11-07T04:00:00.000Z');
      expect(
        await store.claim(record({ runId: 'r-2' }), { canOverlap: false, staleBefore: later }),
      ).toBe('claimed');
    });

    it(`${id(1, 4)} a record keeps every field`, async () => {
      const store = await create();
      const full = record({
        runId: 'r-1',
        status: 'partial',
        finishedAt: new Date('2026-11-07T03:00:05.000Z'),
        durationMs: 4_880,
        result: { sent: 3, skipped: ['a'] },
        progress: { current: 4, total: 5, key: 'INV-4' },
        errorCount: 2,
        error: { name: 'BadRequestError', message: 'Bad item', ref: 'INV-2' },
        isDryRun: true,
        payload: { customerId: 7 },
        pattern: '0 3 * * *',
      });
      await store.update(full);
      expect(await store.findRun('r-1')).toEqual(full);
      const bare = record({
        runId: 'r-2',
        trigger: 'manual',
        status: 'skipped',
        skipReason: 'paused',
      });
      await store.update(bare);
      expect(await store.findRun('r-2')).toEqual(bare);
      expect(await store.findRun('r-3')).toBeUndefined();
    });

    it(`${id(1, 5)} runs are listed newest first, a page at a time`, async () => {
      const store = await create();
      for (const minute of [1, 3, 2]) {
        const at = new Date(`2026-11-07T03:0${String(minute)}:00.000Z`);
        await store.update(
          record({ runId: `r-${String(minute)}`, startedAt: at, status: 'success' }),
        );
      }
      await store.update(record({ runId: 'other', job: 'suite.OtherJob' }));
      const page = await store.listRuns('suite.StoreJob', { limit: 2, offset: 0 });
      expect(page.total).toBe(3);
      expect(page.items.map((r) => r.runId)).toEqual(['r-3', 'r-2']);
      const next = await store.listRuns('suite.StoreJob', { limit: 2, offset: 2 });
      expect(next.items.map((r) => r.runId)).toEqual(['r-1']);
    });

    it(`${id(1, 6)} a control is set, read and replaced`, async () => {
      const store = await create();
      expect(await store.findControl('suite.StoreJob')).toBeUndefined();
      const pause = {
        reason: 'maintenance',
        by: 'ops',
        at: new Date('2026-11-07T02:00:00.000Z'),
        until: new Date('2026-11-07T05:00:00.000Z'),
      };
      await store.setControl('suite.StoreJob', { pause });
      expect(await store.findControl('suite.StoreJob')).toEqual({ pause });
      await store.setControl('suite.StoreJob', {});
      expect(await store.findControl('suite.StoreJob')).toEqual({});
    });

    it(`${id(1, 7)} purge removes the runs started before a time`, async () => {
      const store = await create();
      await store.update(record({ runId: 'old', startedAt: new Date('2026-09-01T00:00:00.000Z') }));
      await store.update(record({ runId: 'new' }));
      expect(await store.purge(new Date('2026-10-01T00:00:00.000Z'))).toBe(1);
      expect(await store.findRun('old')).toBeUndefined();
      expect(await store.findRun('new')).toBeDefined();
    });

    it(`${id(1, 8)} a control keeps its switches and timed changes`, async () => {
      const store = await create();
      const control = {
        pause: {
          reason: 'window',
          at: new Date('2026-11-07T02:00:00.000Z'),
          from: new Date('2026-11-07T03:00:00.000Z'),
          until: new Date('2026-11-07T05:00:00.000Z'),
        },
        disabled: { reason: 'broken', by: 'ops', at: new Date('2026-11-07T02:10:00.000Z') },
        stopped: { at: new Date('2026-11-07T02:20:00.000Z') },
        changes: [
          {
            id: 'c-1',
            action: 'deactivate' as const,
            at: new Date('2026-11-08T01:00:00.000Z'),
            reason: 'night',
            by: 'panel',
          },
          { id: 'c-2', action: 'activate' as const, at: new Date('2026-11-08T05:00:00.000Z') },
        ],
      };
      await store.setControl('suite.StoreJob', control);
      expect(await store.findControl('suite.StoreJob')).toEqual(control);
      await store.setControl('suite.StoreJob', { disabled: { at: control.disabled.at } });
      expect(await store.findControl('suite.StoreJob')).toEqual({
        disabled: { at: control.disabled.at },
      });
    });

    it(`${id(1, 9)} a record keeps who triggered and who cancelled it`, async () => {
      const store = await create();
      const cancelled = record({
        runId: 'r-1',
        trigger: 'manual',
        status: 'cancelled',
        finishedAt: new Date('2026-11-07T03:00:02.000Z'),
        durationMs: 1_880,
        triggeredBy: 'alice',
        cancelledBy: 'bob',
      });
      await store.update(cancelled);
      expect(await store.findRun('r-1')).toEqual(cancelled);
      const stopped = record({ runId: 'r-2', status: 'skipped', skipReason: 'stopped' });
      await store.update(stopped);
      expect(await store.findRun('r-2')).toEqual(stopped);
    });

    it(`${id(1, 10)} the last planned time is the newest scheduled or missed run`, async () => {
      const store = await create();
      if (store.lastScheduled === undefined) {
        return;
      }
      expect(await store.lastScheduled('suite.StoreJob')).toBeUndefined();
      const at = (hour: number): Date => new Date(`2026-11-07T0${String(hour)}:00:00.000Z`);
      await store.update(record({ runId: 'r-1', scheduledAt: at(3), status: 'success' }));
      await store.update(
        record({ runId: 'r-2', scheduledAt: at(4), status: 'skipped', skipReason: 'paused' }),
      );
      await store.update(record({ runId: 'r-3', trigger: 'manual', scheduledAt: at(7) }));
      await store.update(record({ runId: 'r-4', trigger: 'start', scheduledAt: at(8) }));
      await store.update(record({ runId: 'r-5', job: 'suite.OtherJob', scheduledAt: at(9) }));
      expect(await store.lastScheduled('suite.StoreJob')).toEqual(at(4));
      await store.update(record({ runId: 'r-6', trigger: 'misfire', scheduledAt: at(5) }));
      expect(await store.lastScheduled('suite.StoreJob')).toEqual(at(5));
    });

    it(`${id(1, 11)} a timed change is claimed once; purge forgets old claims`, async () => {
      const store = await create();
      if (store.claimChange === undefined) {
        return;
      }
      const claim = {
        claimId: 'c-claim-1',
        job: 'suite.StoreJob',
        changeId: 'night',
        at: new Date('2026-11-07T01:00:00.000Z'),
      };
      expect(await store.claimChange(claim)).toBe(true);
      expect(await store.claimChange(claim)).toBe(false);
      expect(await store.claimChange({ ...claim, claimId: 'c-claim-2' })).toBe(true);
      // A claim is no control: the job's control is not touched.
      expect(await store.findControl('suite.StoreJob')).toBeUndefined();
      await store.purge(new Date('2026-11-08T00:00:00.000Z'));
      expect(await store.claimChange(claim)).toBe(true);
    });
  });
}
