import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { DeveloperError } from '@leyyo/core';
import type {
  RunRecord,
  SchedulerOptions,
  SchedulerProvider,
  SchedulerStore,
} from '@leyyo/scheduler';
import { schedulerTesting } from '@leyyo/scheduler/testing';

const wait = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

/**
 * The behaviour every timing provider must have:
 * `schedulerSuite(2, (options) => CronerProvider.create().scheduler(options).attach())`.
 */
export function schedulerSuite(
  _file: number,
  create: (options: SchedulerOptions) => SchedulerProvider,
): void {
  describe(`timing provider`, () => {
    afterEach(() => {
      schedulerTesting.reset();
    });

    test(`[scheduler-t33] a job of every second is due at whole seconds`, async () => {
      const timing = create({});
      const times: Date[] = [];
      timing.check('* * * * * *', 'UTC');
      timing.addJob({
        id: 'suite.EverySecond',
        pattern: '* * * * * *',
        timezone: 'UTC',
        due: (at) => times.push(at),
      });
      await timing.start();
      await wait(2_300);
      await timing.stop();
      assert.ok(times.length >= 2);
      for (const at of times) {
        assert.equal(at.getUTCMilliseconds(), 0, 'the time of the pattern');
      }
    });

    test(`[scheduler-t34] nothing is due after stop`, async () => {
      const timing = create({});
      const times: Date[] = [];
      timing.addJob({
        id: 'suite.Stopped',
        pattern: '* * * * * *',
        timezone: 'UTC',
        due: (at) => times.push(at),
      });
      await timing.start();
      await timing.stop();
      await wait(1_300);
      testMatch.same(times, []);
    });

    test(`[scheduler-t35] an invalid pattern is a developer error`, () => {
      const timing = create({});
      let error: unknown;
      try {
        timing.check('not a pattern', 'UTC');
      } catch (e) {
        error = e;
      }
      assert.ok(error instanceof DeveloperError);
      assert.equal(error.code, 'leyyo.scheduler.invalid-pattern');
    });

    test(`[scheduler-t36] the Leyyo options reach the provider`, () => {
      const timing = create({ maxConcurrency: 2, shutdownWaitMs: 5_000, heartbeatMs: 1_000 });
      assert.equal(timing.area, 'scheduler');
      assert.equal(timing.maxConcurrency, 2);
      assert.equal(timing.shutdownWaitMs, 5_000);
      assert.equal(timing.heartbeatMs, 1_000);
    });

    test(`[scheduler-t37] the latest time of a pattern in a span, for missed times`, () => {
      const timing = create({});
      if (timing.lastDue === undefined) {
        return;
      }
      const at = (iso: string): Date => new Date(iso);
      // 03:00 in Istanbul is 00:00 UTC; `before` counts, `after` does not.
      const nightly = (after: string, before: string): Date | undefined =>
        timing.lastDue?.('0 3 * * *', 'Europe/Istanbul', at(after), at(before));
      testMatch.same(
        nightly('2026-11-10T00:00:00Z', '2026-11-13T00:00:00Z'),
        at('2026-11-13T00:00:00Z'),
      );
      testMatch.same(
        nightly('2026-11-10T00:00:00Z', '2026-11-12T23:59:59Z'),
        at('2026-11-12T00:00:00Z'),
      );
      assert.equal(nightly('2026-11-12T00:00:00Z', '2026-11-12T23:00:00Z'), undefined);
      testMatch.same(
        timing.lastDue(
          '*/10 * * * * *',
          'UTC',
          at('2026-11-13T00:00:00Z'),
          at('2026-11-13T00:00:25.500Z'),
        ),
        at('2026-11-13T00:00:20Z'),
      );
    });

    test(`[scheduler-t240] the next time of a pattern, for the preload of lazy jobs`, () => {
      const timing = create({});
      if (timing.nextDue === undefined) {
        return;
      }
      const at = (iso: string): Date => new Date(iso);
      // 03:00 in Istanbul is 00:00 UTC; the time asked for does not count.
      testMatch.same(
        timing.nextDue('0 3 * * *', 'Europe/Istanbul', at('2026-11-12T00:00:00Z')),
        at('2026-11-13T00:00:00Z'),
      );
      testMatch.same(
        timing.nextDue('0 3 * * *', 'Europe/Istanbul', at('2026-11-12T23:59:59Z')),
        at('2026-11-13T00:00:00Z'),
      );
      testMatch.same(
        timing.nextDue('*/10 * * * * *', 'UTC', at('2026-11-13T00:00:25.500Z')),
        at('2026-11-13T00:00:30Z'),
      );
    });

    test(`[scheduler-t253] whether a time is one of a pattern, in its time zone, for a tick`, () => {
      const timing = create({});
      if (timing.matches === undefined) {
        return;
      }
      const at = (iso: string): Date => new Date(iso);
      // 03:00 in Istanbul is 00:00 UTC; the time is cut to the second.
      assert.equal(
        timing.matches('0 3 * * *', 'Europe/Istanbul', at('2026-11-13T00:00:00Z')),
        true,
      );
      assert.equal(
        timing.matches('0 3 * * *', 'Europe/Istanbul', at('2026-11-13T00:00:00.900Z')),
        true,
      );
      assert.equal(
        timing.matches('0 3 * * *', 'Europe/Istanbul', at('2026-11-13T03:00:00Z')),
        false,
      );
      assert.equal(timing.matches('0 3 * * *', 'UTC', at('2026-11-13T03:00:00Z')), true);
      assert.equal(timing.matches('0 3 * * *', 'UTC', at('2026-11-13T03:00:01Z')), false);
      assert.equal(timing.matches('*/10 * * * * *', 'UTC', at('2026-11-13T00:00:20Z')), true);
      assert.equal(timing.matches('*/10 * * * * *', 'UTC', at('2026-11-13T00:00:25Z')), false);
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
export function schedulerStoreSuite(_file: number, create: () => Promise<SchedulerStore>): void {
  describe(`store`, () => {
    test(`[scheduler-t38] the first claim of a run id wins; a second one finds it taken`, async () => {
      const store = await create();
      const options = { canOverlap: true, staleBefore: new Date(0), staleMs: 30_000 };
      assert.equal(await store.claim(record({ runId: 'r-1' }), options), 'claimed');
      assert.equal(await store.claim(record({ runId: 'r-1', pod: 'pod-b' }), options), 'taken');
      assert.equal((await store.findRun('r-1'))?.pod, 'pod-a');
    });

    test(`[scheduler-t39] a run of a job still going makes the next one an overlap`, async (ctx) => {
      const store = await create();
      // A store without an overlap check of its own leaves it to the lock of the scheduler.
      ctx.skip(store.hasOverlapCheck === false);
      const staleBefore = new Date('2026-11-07T03:00:00.000Z');
      const fresh = { canOverlap: false, staleBefore, staleMs: 30_000 };
      assert.equal(await store.claim(record({ runId: 'r-1' }), fresh), 'claimed');
      const next = record({ runId: 'r-2', startedAt: new Date('2026-11-07T03:01:00.000Z') });
      assert.equal(await store.claim(next, fresh), 'overlap');
      const skipped = await store.findRun('r-2');
      assert.equal(skipped?.status, 'skipped');
      assert.equal(skipped.skipReason, 'overlap');
      assert.equal(
        await store.claim(record({ runId: 'r-3' }), { ...fresh, canOverlap: true }),
        'claimed',
      );
    });

    test(`[scheduler-t40] a running run without a fresh heartbeat does not count`, async (ctx) => {
      const store = await create();
      ctx.skip(store.hasOverlapCheck === false);
      await store.claim(record({ runId: 'r-1' }), {
        canOverlap: false,
        staleBefore: new Date(0),
        staleMs: 30_000,
      });
      // Stale by the clock of the pods (the record's heartbeat) and by the store's own clock.
      await new Promise((resolve) => setTimeout(resolve, 10));
      const later = new Date('2026-11-07T04:00:00.000Z');
      assert.equal(
        await store.claim(record({ runId: 'r-2' }), {
          canOverlap: false,
          staleBefore: later,
          staleMs: 1,
        }),
        'claimed',
      );
    });

    test(`[scheduler-t41] a record keeps every field`, async () => {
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
      testMatch.same(await store.findRun('r-1'), full);
      const bare = record({
        runId: 'r-2',
        trigger: 'manual',
        status: 'skipped',
        skipReason: 'paused',
      });
      await store.update(bare);
      testMatch.same(await store.findRun('r-2'), bare);
      assert.equal(await store.findRun('r-3'), undefined);
    });

    test(`[scheduler-t42] runs are listed newest first, a page at a time`, async () => {
      const store = await create();
      for (const minute of [1, 3, 2]) {
        const at = new Date(`2026-11-07T03:0${String(minute)}:00.000Z`);
        await store.update(
          record({ runId: `r-${String(minute)}`, startedAt: at, status: 'success' }),
        );
      }
      await store.update(record({ runId: 'other', job: 'suite.OtherJob' }));
      const page = await store.listRuns('suite.StoreJob', { limit: 2, offset: 0 });
      assert.equal(page.total, 3);
      testMatch.same(
        page.items.map((r) => r.runId),
        ['r-3', 'r-2'],
      );
      const next = await store.listRuns('suite.StoreJob', { limit: 2, offset: 2 });
      testMatch.same(
        next.items.map((r) => r.runId),
        ['r-1'],
      );
    });

    test(`[scheduler-t43] a control is set, read and replaced`, async () => {
      const store = await create();
      assert.equal(await store.findControl('suite.StoreJob'), undefined);
      const pause = {
        reason: 'maintenance',
        by: 'ops',
        at: new Date('2026-11-07T02:00:00.000Z'),
        until: new Date('2026-11-07T05:00:00.000Z'),
      };
      await store.setControl('suite.StoreJob', { pause });
      testMatch.same(await store.findControl('suite.StoreJob'), { pause });
      await store.setControl('suite.StoreJob', {});
      testMatch.same(await store.findControl('suite.StoreJob'), {});
    });

    test(`[scheduler-t220] changes of a control at the same time are all kept`, async () => {
      const store = await create();
      const changeControl = store.changeControl?.bind(store);
      if (changeControl === undefined) {
        // A store without it replaces the control as it is (`setControl`).
        assert.equal(typeof store.setControl, 'function');
        return;
      }
      const ids = ['c-1', 'c-2', 'c-3', 'c-4', 'c-5'];
      await Promise.all(
        ids.map((id, index) =>
          changeControl('suite.StoreJob', (control) => ({
            ...control,
            changes: [
              ...(control.changes ?? []),
              {
                id,
                action: 'deactivate' as const,
                at: new Date(Date.UTC(2026, 10, 8, index)),
              },
            ],
          })),
        ),
      );
      const changes = (await store.findControl('suite.StoreJob'))?.changes ?? [];
      testMatch.same(changes.map((c) => c.id).sort(), ids);
    });

    test(`[scheduler-t221] a change of a control sees a control replaced before it`, async () => {
      const store = await create();
      if (store.changeControl === undefined) {
        assert.equal(typeof store.setControl, 'function');
        return;
      }
      const at = new Date('2026-11-07T02:00:00.000Z');
      await store.setControl('suite.StoreJob', { stopped: { at } });
      const written = await store.changeControl('suite.StoreJob', (control) => ({
        ...control,
        disabled: { at },
      }));
      testMatch.same(written, { disabled: { at }, stopped: { at } });
      testMatch.same(await store.findControl('suite.StoreJob'), written);
    });

    test(`[scheduler-t44] purge removes the runs started before a time`, async () => {
      const store = await create();
      await store.update(record({ runId: 'old', startedAt: new Date('2026-09-01T00:00:00.000Z') }));
      await store.update(record({ runId: 'new' }));
      assert.equal(await store.purge(new Date('2026-10-01T00:00:00.000Z')), 1);
      assert.equal(await store.findRun('old'), undefined);
      assert.notEqual(await store.findRun('new'), undefined);
    });

    test(`[scheduler-t45] a control keeps its switches and timed changes`, async () => {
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
      testMatch.same(await store.findControl('suite.StoreJob'), control);
      await store.setControl('suite.StoreJob', { disabled: { at: control.disabled.at } });
      testMatch.same(await store.findControl('suite.StoreJob'), {
        disabled: { at: control.disabled.at },
      });
    });

    test(`[scheduler-t46] a record keeps who triggered and who cancelled it`, async () => {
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
      testMatch.same(await store.findRun('r-1'), cancelled);
      const stopped = record({ runId: 'r-2', status: 'skipped', skipReason: 'stopped' });
      await store.update(stopped);
      testMatch.same(await store.findRun('r-2'), stopped);
    });

    test(`[scheduler-t47] the last planned time is the newest scheduled or missed run`, async () => {
      const store = await create();
      if (store.lastScheduled === undefined) {
        return;
      }
      assert.equal(await store.lastScheduled('suite.StoreJob'), undefined);
      const at = (hour: number): Date => new Date(`2026-11-07T0${String(hour)}:00:00.000Z`);
      await store.update(record({ runId: 'r-1', scheduledAt: at(3), status: 'success' }));
      await store.update(
        record({ runId: 'r-2', scheduledAt: at(4), status: 'skipped', skipReason: 'paused' }),
      );
      await store.update(record({ runId: 'r-3', trigger: 'manual', scheduledAt: at(7) }));
      await store.update(record({ runId: 'r-4', trigger: 'start', scheduledAt: at(8) }));
      await store.update(record({ runId: 'r-5', job: 'suite.OtherJob', scheduledAt: at(9) }));
      testMatch.same(await store.lastScheduled('suite.StoreJob'), at(4));
      await store.update(record({ runId: 'r-6', trigger: 'misfire', scheduledAt: at(5) }));
      testMatch.same(await store.lastScheduled('suite.StoreJob'), at(5));
    });

    test(`[scheduler-t48] a timed change is claimed once; purge forgets old claims`, async () => {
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
      assert.equal(await store.claimChange(claim), true);
      assert.equal(await store.claimChange(claim), false);
      assert.equal(await store.claimChange({ ...claim, claimId: 'c-claim-2' }), true);
      // A claim is no control: the job's control is not touched.
      assert.equal(await store.findControl('suite.StoreJob'), undefined);
      await store.purge(new Date('2026-11-08T00:00:00.000Z'));
      assert.equal(await store.claimChange(claim), true);
    });

    test(`[scheduler-t49] two runs of a job that cannot overlap, claimed at once, give one claim`, async (ctx) => {
      const store = await create();
      ctx.skip(store.hasOverlapCheck === false);
      const options = {
        canOverlap: false,
        staleBefore: new Date('2026-11-07T03:00:00.000Z'),
        staleMs: 30_000,
      };
      const outcomes = await Promise.all(
        ['r-1', 'r-2', 'r-3'].map((runId) => store.claim(record({ runId }), options)),
      );
      assert.equal(outcomes.filter((o) => o === 'claimed').length, 1);
      assert.equal(outcomes.filter((o) => o === 'overlap').length, 2);
      // The run that ends frees the job: the next one is claimed.
      const winner = ['r-1', 'r-2', 'r-3'][outcomes.indexOf('claimed')] ?? '';
      await store.update(record({ runId: winner, status: 'success' }));
      assert.equal(await store.claim(record({ runId: 'r-4' }), options), 'claimed');
    });

    test(`[scheduler-t50] a late heartbeat never turns an ended run back to running`, async () => {
      const store = await create();
      const options = { canOverlap: false, staleBefore: new Date(0), staleMs: 30_000 };
      await store.claim(record({ runId: 'r-1' }), options);
      await store.update(record({ runId: 'r-1', status: 'timeout' }));
      await store.update(
        record({ runId: 'r-1', heartbeatAt: new Date('2026-11-07T03:00:10.000Z') }),
      );
      assert.equal((await store.findRun('r-1'))?.status, 'timeout');
      // Its end freed the job; the late heartbeat did not take it again.
      assert.equal(await store.claim(record({ runId: 'r-2' }), options), 'claimed');
    });

    test(`[scheduler-t318] abandon closes a dead run while it is the one read; a heartbeat since or an end keeps the stored one`, async (ctx) => {
      const store = await create();
      ctx.skip(store.abandon === undefined);
      const options = { canOverlap: true, staleBefore: new Date(0), staleMs: 30_000 };
      const ended = {
        status: 'abandoned',
        finishedAt: new Date('2026-11-07T03:05:00.000Z'),
        durationMs: 299_880,
      } as const;
      await store.claim(record({ runId: 'r-1' }), options);
      assert.equal(await store.abandon?.(record({ runId: 'r-1', ...ended })), true);
      testMatch.like(await store.findRun('r-1'), { status: 'abandoned', durationMs: 299_880 });
      // Closed already: a second pod that read it running does not close it again.
      assert.equal(await store.abandon?.(record({ runId: 'r-1', ...ended })), false);
      // Its pod wrote a heartbeat after the read: alive after all, it stays running.
      await store.claim(record({ runId: 'r-2' }), options);
      await store.update(
        record({ runId: 'r-2', heartbeatAt: new Date('2026-11-07T03:00:10.120Z') }),
      );
      assert.equal(await store.abandon?.(record({ runId: 'r-2', ...ended })), false);
      assert.equal((await store.findRun('r-2'))?.status, 'running');
      // An ended run and a missing one stay as they are.
      await store.update(record({ runId: 'r-2', status: 'success' }));
      assert.equal(
        await store.abandon?.(
          record({ runId: 'r-2', heartbeatAt: new Date('2026-11-07T03:00:10.120Z'), ...ended }),
        ),
        false,
      );
      assert.equal((await store.findRun('r-2'))?.status, 'success');
      assert.equal(await store.abandon?.(record({ runId: 'r-9', ...ended })), false);
      assert.equal(await store.findRun('r-9'), undefined);
    });

    test(`[scheduler-t319] of pods that close one dead run at once, one closes it`, async (ctx) => {
      const store = await create();
      ctx.skip(store.abandon === undefined);
      await store.claim(record({ runId: 'r-1' }), {
        canOverlap: true,
        staleBefore: new Date(0),
        staleMs: 30_000,
      });
      const closes = await Promise.all(
        ['pod-b', 'pod-c', 'pod-d'].map(
          async (pod) =>
            (await store.abandon?.(
              record({
                runId: 'r-1',
                status: 'abandoned',
                finishedAt: new Date('2026-11-07T03:05:00.000Z'),
                result: { closedBy: pod },
              }),
            )) === true,
        ),
      );
      assert.equal(closes.filter((c) => c).length, 1);
      testMatch.like(await store.findRun('r-1'), {
        status: 'abandoned',
        result: { closedBy: ['pod-b', 'pod-c', 'pod-d'][closes.indexOf(true)] },
      });
    });
  });
}
