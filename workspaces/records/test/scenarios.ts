import { afterEach, beforeEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { backgroundWork, defineUnit, Fqn, logger, scheduledRounds } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  BaseScheduler,
  Scheduler,
  scheduler,
  schedulers,
  type RunRecord,
  type SchedulerContext,
  type SchedulerStore,
} from '@leyyo/scheduler';
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';
import { locks, memoryLockStore } from '@leyyo/lock';
import { fakeLockClock } from '@leyyo/lock-testing';

// The tests of the base that need a store the pods share (at least once, run-once, a lazy job, a
// tick of a platform cron), on a records store.

const ran: string[] = [];

@Scheduler({ pattern: '0 4 * * *', delivery: 'at-least-once', canResume: true })
class RecordsTakeoverScheduler extends BaseScheduler {
  override run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
    ran.push(`takeover:${ctx.trigger}:${ctx.previous?.runId ?? '-'}`);
    return Promise.resolve({ ok: true });
  }
}

@Scheduler({ pattern: '0 6 * * *', misfirePolicy: 'run-once' })
class RecordsMissedScheduler extends BaseScheduler {
  override run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
    ran.push(`missed:${ctx.trigger}@${ctx.scheduledAt.toISOString()}`);
    return Promise.resolve({ ok: true });
  }
}

@Scheduler({ pattern: '0 3 * * *' })
class RecordsNightlyScheduler extends BaseScheduler {
  override run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
    ran.push(`nightly@${ctx.scheduledAt.toISOString()}`);
    return Promise.resolve({ ok: true });
  }
}

/** What the runs of `RecordsLockedScheduler` wait for; open by default. */
let hold: Promise<void> = Promise.resolve();

@Scheduler({ pattern: '0 5 * * *' })
class RecordsLockedScheduler extends BaseScheduler {
  override async run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
    ran.push(`locked@${ctx.scheduledAt.toISOString()}`);
    await Promise.race([
      hold,
      new Promise<void>((resolve) => {
        ctx.signal.addEventListener('abort', () => {
          resolve();
        });
      }),
    ]);
    if (ctx.signal.aborted) {
      ran.push('locked:aborted');
    }
    return { ok: !ctx.signal.aborted };
  }
}

@Scheduler({ pattern: '0 5 * * *', canOverlap: true })
class RecordsOverlapScheduler extends BaseScheduler {
  override run(): Promise<{ ok: boolean }> {
    return Promise.resolve({ ok: true });
  }
}

/** The lock of `RecordsLockedScheduler`'s running run. */
const LOCKED_KEY = 'scheduler:running:RecordsLockedScheduler';

/** A gate the test opens: `hold` waits for it. */
const gate = (): (() => void) => {
  let open: () => void = () => undefined;
  hold = new Promise<void>((resolve) => {
    open = resolve;
  });
  return open;
};

/** The statuses of a job's runs, oldest first. */
const statusesOf = async (job: string): Promise<string[]> =>
  (await scheduler.history(job)).items
    .map((r) => (r.skipReason === undefined ? r.status : `${r.status}:${r.skipReason}`))
    .reverse();

/**
 * When the dead runs started: a day ago, within the 30 days the scheduler keeps runs, so the purge
 * of a start never removes them before the takeover reads them.
 */
const DEAD_AT = new Date(
  Math.floor(Date.now() / 86_400_000) * 86_400_000 - 86_400_000 + 4 * 3_600_000,
);

/** A run of a pod that died long ago. */
const deadRun = (job: string, runId: string): RunRecord => ({
  job,
  runId,
  trigger: 'schedule',
  scheduledAt: DEAD_AT,
  startedAt: DEAD_AT,
  heartbeatAt: new Date(DEAD_AT.getTime() + 5_000),
  pod: 'gone',
  status: 'running',
  progress: { current: 5, key: 'INV-5' },
  errorCount: 0,
  correlationId: runId,
  isDryRun: false,
  timezone: 'UTC',
});

/** A matcher of whole hours: `0 H * * *` matches minute 0 of hour H in UTC. */
const hourly = (pattern: string, _timezone: string, at: Date): boolean => {
  const [minute, hour] = pattern.split(' ');
  return (
    at.getUTCSeconds() === 0 &&
    at.getUTCMinutes() === Number(minute) &&
    at.getUTCHours() === Number(hour)
  );
};

let units = 0;

/** A unit whose entry defines a lazy job when imported; `loads` counts the imports. */
const lazyUnit = (): { readonly fqn: string; loads: number } => {
  units++;
  const fqn = `test.records.Report${String(units)}Scheduler`;
  const unit = { fqn, loads: 0 };
  defineUnit(`test.records.Report${String(units)}Unit`, {
    entries: {
      [fqn]: () => {
        unit.loads++;
        @Fqn(fqn)
        @Scheduler()
        class ReportScheduler extends BaseScheduler<{ ok: boolean }> {
          override run(): Promise<{ ok: boolean }> {
            return Promise.resolve({ ok: true });
          }
        }
        return Promise.resolve(ReportScheduler);
      },
    },
  });
  return unit;
};

/**
 * The scheduler on the records store `create` gives (new, opened and empty for each test): a dead
 * pod's run taken over, a missed time run once, a lazy job claimed once, a tick that runs once.
 */
export function sharedStoreScenarios(name: string, create: () => Promise<SchedulerStore>): void {
  describe(`the scheduler on the records store (${name})`, () => {
    beforeEach(() => {
      // The records store keeps no overlap itself: the jobs that cannot overlap hold a lock.
      locks.attachMemory();
    });

    afterEach(async () => {
      // Runs still in flight (a detached run, a load) end before the next test, so none of them
      // reads the settings of the next one's scheduler.
      await scheduler.drain();
      await testTool.settle(50);
      ran.length = 0;
      hold = Promise.resolve();
      locks.$testReset();
      schedulerTesting.reset();
      scheduledRounds.$testReset();
      backgroundWork.$testReset();
      logger.$testReset();
    });

    test('[scheduler-t343] a lock release that never confirms holds the run result only until a drain bounds it', async () => {
      locks.$testReset();
      const lockStore = memoryLockStore();
      locks.attach('main', lockStore);
      const release = lockStore.release.bind(lockStore);
      const gate = Promise.withResolvers<undefined>();
      const entered = Promise.withResolvers<undefined>();
      const pending = vi.spyOn(lockStore, 'release').mockImplementationOnce(async (...args) => {
        entered.resolve(undefined);
        await gate.promise;
        return release(...args);
      });
      const store = await create();
      schedulers.attach('main', store);
      ManualSchedulerProvider.create().scheduler({ closeTimeoutMs: 20 }).attach();
      scheduler.mount({ jobs: [RecordsTakeoverScheduler] });
      const run = scheduler.trigger(RecordsTakeoverScheduler);
      let draining: Promise<void> | undefined;
      try {
        await entered.promise;
        // The lock is freed next to the final write, not after it (scheduler-327): the record is
        // written while the release still waits.
        await testTool.until(async () => (await store.findRun(run.runId))?.status === 'success', {
          timeoutMs: 5_000,
        });
        // The release never confirms; the drain bounds it by closeTimeoutMs.
        draining = scheduler.drain();
        assert.equal((await run.finished).status, 'success');
        await draining;
      } finally {
        gate.resolve(undefined);
        await run.finished;
        await draining;
        pending.mockRestore();
      }
    });

    test('[scheduler-t289] at least once: a run of a dead pod is taken over once and goes on from it', async () => {
      const store = await create();
      await store.update(deadRun('RecordsTakeoverScheduler', 'dead-1'));
      schedulers.attach('main', store);
      ManualSchedulerProvider.create().scheduler({ heartbeatMs: 500 }).attach();
      scheduler.mount({ jobs: [RecordsTakeoverScheduler] });
      await scheduler.start();
      await testTool.until(
        async () => (await store.findRun('dead-1'))?.status === 'taken-over' && ran.length > 0,
        { timeoutMs: 20_000 },
      );
      await testTool.settle(100);
      await scheduler.drain();
      testMatch.same(ran, ['takeover:takeover:dead-1']);
      const { items } = await scheduler.history(RecordsTakeoverScheduler);
      testMatch.same(
        items.filter((r) => r.trigger === 'takeover').map((r) => r.status),
        ['success'],
      );
    });

    test('[scheduler-t324] at most once: a dead run is closed abandoned once and never run again; the next run runs', async () => {
      const store = await create();
      await store.update(deadRun('RecordsNightlyScheduler', 'dead-3'));
      const lines = logger.$testCapture();
      schedulers.attach('main', store);
      const timing = ManualSchedulerProvider.create().scheduler({ heartbeatMs: 200 }).attach();
      scheduler.mount({ jobs: [RecordsNightlyScheduler] });
      await scheduler.start();
      timing.tick('RecordsNightlyScheduler', new Date('2026-11-27T03:00:00Z'));
      await testTool.until(async () => (await store.findRun('dead-3'))?.status === 'abandoned', {
        timeoutMs: 20_000,
      });
      await testTool.until(() => ran.length > 0, { timeoutMs: 20_000 });
      await testTool.settle(500);
      await scheduler.drain();
      testMatch.same(ran, ['nightly@2026-11-27T03:00:00.000Z']);
      testMatch.same(
        (await scheduler.history(RecordsNightlyScheduler)).items.map((r) => r.status),
        ['success', 'abandoned'],
      );
      testMatch.like(
        lines.filter((l) => l.message === 'run of a dead pod abandoned, its lease ran out'),
        [{ fields: { job: 'RecordsNightlyScheduler', runId: 'dead-3', pod: 'gone' } }],
      );
    });

    test('[scheduler-t290] run-once: the latest missed time runs once at start, as that time; without planned runs nothing', async () => {
      const store = await create();
      schedulers.attach('main', store);
      const fake = ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
      fake.missed = new Date('2026-11-12T06:00:00Z');
      scheduler.mount({ jobs: [RecordsMissedScheduler] });
      await scheduler.start();
      await testTool.settle(100);
      // No run was ever planned: nothing was missed.
      testMatch.same(ran, []);
      await scheduler.drain();
      schedulerTesting.reset();

      await store.update({
        ...deadRun('RecordsMissedScheduler', 'planned-1'),
        scheduledAt: new Date('2026-11-10T06:00:00Z'),
        startedAt: new Date('2026-11-10T06:00:00Z'),
        status: 'success',
      });
      schedulers.attach('main', store);
      const again = ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
      again.missed = new Date('2026-11-12T06:00:00Z');
      scheduler.mount({ jobs: [RecordsMissedScheduler] });
      await scheduler.start();
      await testTool.until(() => ran.length > 0, { timeoutMs: 20_000 });
      testMatch.same(ran, ['missed:misfire@2026-11-12T06:00:00.000Z']);
      // The time sent again by the pattern is the same run: claimed already.
      again.tick('RecordsMissedScheduler', new Date('2026-11-12T06:00:00Z'));
      await testTool.settle(200);
      await scheduler.drain();
      assert.equal(ran.length, 1);
      testMatch.same(
        await store.lastScheduled?.('RecordsMissedScheduler'),
        new Date('2026-11-12T06:00:00Z'),
      );
    });

    test('[scheduler-t291] a lazy job: a time due twice runs once, and only its claim imports the job', async () => {
      const lazy = lazyUnit();
      const store = await create();
      schedulers.attach('main', store);
      const fake = ManualSchedulerProvider.create().attach();
      scheduler.lazy(lazy.fqn, { pattern: '0 3 * * *' });
      scheduler.mount({ jobs: [] });
      await scheduler.start();
      await scheduler.pause(lazy.fqn, { reason: 'month end' });
      assert.equal((await scheduler.state(lazy.fqn)).isPaused, true);
      await scheduler.resume(lazy.fqn);
      assert.equal(lazy.loads, 0);
      // The same time twice, as two pods would see it: one claim, one import.
      const at = new Date('2026-11-07T03:00:00Z');
      fake.tick(lazy.fqn, at);
      fake.tick(lazy.fqn, at);
      await testTool.until(
        async () => (await scheduler.history(lazy.fqn)).items[0]?.status === 'success',
        { timeoutMs: 20_000 },
      );
      await scheduler.drain();
      assert.equal(lazy.loads, 1);
      testMatch.same(
        (await scheduler.history(lazy.fqn)).items.map((r) => r.status),
        ['success'],
      );
    });

    test('[scheduler-t292] runTick: two ticks of a minute and its timer run the job once; a tick takes over a dead run', async () => {
      const store = await create();
      await store.update(deadRun('RecordsTakeoverScheduler', 'dead-2'));
      schedulers.attach('main', store);
      const timing = ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
      timing.matcher = hourly;
      scheduler.mount({ jobs: [RecordsNightlyScheduler, RecordsTakeoverScheduler] });
      const first = await scheduler.runTick(new Date('2026-11-27T03:00:02Z'));
      const second = await scheduler.runTick(new Date('2026-11-27T03:00:59.999Z'));
      testMatch.same(first.due, ['RecordsNightlyScheduler']);
      testMatch.same(second.records, []);
      // A tick is a beat too: it took the dead run over, once.
      await testTool.until(async () => (await store.findRun('dead-2'))?.status === 'taken-over', {
        timeoutMs: 20_000,
      });
      testMatch.same(
        (await scheduler.history(RecordsTakeoverScheduler)).items
          .filter((r) => r.trigger === 'takeover')
          .map((r) => r.status),
        ['success'],
      );
      await scheduler.start();
      timing.tick('RecordsNightlyScheduler', new Date('2026-11-27T03:00:00Z'));
      await testTool.settle(200);
      await scheduler.drain();
      testMatch.same(
        ran.filter((r) => r.startsWith('nightly')),
        ['nightly@2026-11-27T03:00:00.000Z'],
      );
      testMatch.same(
        (await scheduler.history(RecordsNightlyScheduler)).items.map((r) => r.runId),
        [first.records.find((r) => r.job === 'RecordsNightlyScheduler')?.runId],
      );
    });

    test('[scheduler-t295] two pods: a run of a job whose lock another pod holds is skipped; of two at once one runs', async () => {
      const store = await create();
      schedulers.attach('main', store);
      const timing = ManualSchedulerProvider.create().scheduler({ heartbeatMs: 200 }).attach();
      scheduler.mount({ jobs: [RecordsLockedScheduler] });
      await scheduler.start();
      // The other pod runs the job: it holds the lock.
      const other = await locks.tryAcquire(LOCKED_KEY, { leaseMs: 60_000 });
      assert.ok(other !== undefined);
      timing.tick('RecordsLockedScheduler', new Date('2026-11-07T05:00:00Z'));
      await testTool.until(async () => (await statusesOf('RecordsLockedScheduler')).length === 1, {
        timeoutMs: 20_000,
      });
      testMatch.same(await statusesOf('RecordsLockedScheduler'), ['skipped:overlap']);
      testMatch.same(ran, []);
      await locks.release(other);
      // Two runs of the job at once (two times, as two pods would claim them): one holds the lock.
      const open = gate();
      timing.tick('RecordsLockedScheduler', new Date('2026-11-08T05:00:00Z'));
      timing.tick('RecordsLockedScheduler', new Date('2026-11-09T05:00:00Z'));
      await testTool.until(async () => (await statusesOf('RecordsLockedScheduler')).length === 3, {
        timeoutMs: 20_000,
      });
      testMatch.same((await statusesOf('RecordsLockedScheduler')).slice(1).sort(), [
        'running',
        'skipped:overlap',
      ]);
      assert.equal(await locks.tryAcquire(LOCKED_KEY), undefined);
      open();
      await testTool.until(
        async () => !(await statusesOf('RecordsLockedScheduler')).includes('running'),
        { timeoutMs: 20_000 },
      );
      assert.equal(ran.length, 1);
      // The run that ended freed the lock: the next one runs.
      timing.tick('RecordsLockedScheduler', new Date('2026-11-10T05:00:00Z'));
      await testTool.until(() => ran.length === 2, { timeoutMs: 20_000 });
      await scheduler.drain();
      testMatch.same((await statusesOf('RecordsLockedScheduler')).slice(-1), ['success']);
    });

    test('[scheduler-t296] a lost lock aborts the run with RunLeaseLostError; it ends failed', async () => {
      locks.$testReset();
      const clock = fakeLockClock(Date.parse('2026-11-07T05:00:00Z'));
      locks.attachMemory('main', { clock });
      const store = await create();
      schedulers.attach('main', store);
      const timing = ManualSchedulerProvider.create().scheduler({ heartbeatMs: 100 }).attach();
      scheduler.mount({ jobs: [RecordsLockedScheduler] });
      await scheduler.start();
      gate();
      timing.tick('RecordsLockedScheduler', new Date('2026-11-07T05:00:00Z'));
      await testTool.until(() => ran.length === 1, { timeoutMs: 20_000 });
      // The lease ran out by the lock store's clock, and another pod took the key.
      clock.advance(10_000);
      assert.ok((await locks.tryAcquire(LOCKED_KEY, { leaseMs: 60_000 })) !== undefined);
      await testTool.until(
        async () => (await scheduler.history(RecordsLockedScheduler)).items[0]?.status === 'failed',
        { timeoutMs: 20_000 },
      );
      const [record] = (await scheduler.history(RecordsLockedScheduler)).items;
      assert.equal(record?.error?.name, 'RunLeaseLostError');
      testMatch.same(ran, ['locked@2026-11-07T05:00:00.000Z', 'locked:aborted']);
    });

    test('[scheduler-t297] the lock is renewed every beat while the run runs and freed at its end', async () => {
      const store = await create();
      schedulers.attach('main', store);
      const timing = ManualSchedulerProvider.create().scheduler({ heartbeatMs: 50 }).attach();
      scheduler.mount({ jobs: [RecordsLockedScheduler] });
      await scheduler.start();
      const open = gate();
      timing.tick('RecordsLockedScheduler', new Date('2026-11-07T05:00:00Z'));
      await testTool.until(() => ran.length === 1, { timeoutMs: 20_000 });
      // Four leases of three beats long: renewed, it is still held.
      await testTool.settle(600);
      assert.equal(await locks.tryAcquire(LOCKED_KEY), undefined);
      open();
      await testTool.until(
        async () =>
          (await scheduler.history(RecordsLockedScheduler)).items[0]?.status === 'success',
        { timeoutMs: 20_000 },
      );
      const free = await locks.tryAcquire(LOCKED_KEY);
      assert.ok(free !== undefined);
      await locks.release(free);
    });

    test('[scheduler-t298] a job that cannot overlap without a lock store is a developer error at start', async () => {
      locks.$testReset();
      const store = await create();
      schedulers.attach('main', store);
      ManualSchedulerProvider.create().attach();
      scheduler.mount({ jobs: [RecordsLockedScheduler, RecordsOverlapScheduler] });
      const error = await testTool.rejectionOf(() => scheduler.start());
      testMatch.like(error, {
        code: 'leyyo.scheduler.overlap-without-lock-store',
        params: {
          jobs: ['RecordsLockedScheduler'],
          fix: testMatch.text(/LockRecords.*LockCache/s),
        },
      });
      schedulerTesting.reset();
      // Jobs that may overlap need no lock, and neither does the store in memory.
      schedulers.attach('main', store);
      ManualSchedulerProvider.create().attach();
      scheduler.mount({ jobs: [RecordsOverlapScheduler] });
      await scheduler.start();
      await scheduler.drain();
      schedulerTesting.reset();
      ManualSchedulerProvider.create().attach();
      scheduler.mount({ jobs: [RecordsLockedScheduler] });
      await scheduler.start();
      assert.equal(locks.isConfigured, false);
    });
  });
}

/**
 * Two pods that open at once on a new place and both create the collections and indexes: `race`
 * gives how each open ended.
 */
export function schemaRaceTest(
  name: string,
  race: () => Promise<readonly PromiseSettledResult<void>[]>,
): void {
  test(`[scheduler-t293] on ${name}: two pods that open at once create the collections and indexes quietly`, async () => {
    testMatch.same(
      (await race()).map((r) => r.status),
      ['fulfilled', 'fulfilled'],
    );
  });
}
