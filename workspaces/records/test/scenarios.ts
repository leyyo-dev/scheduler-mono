import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { backgroundWork, defineUnit, Fqn, logger, scheduledRounds } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  BaseScheduler,
  Scheduler,
  scheduler,
  type RunRecord,
  type SchedulerContext,
  type SchedulerStore,
} from '@leyyo/scheduler';
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';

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
    afterEach(async () => {
      // Runs still in flight (a detached run, a load) end before the next test, so none of them
      // reads the settings of the next one's scheduler.
      await scheduler.drain();
      await testTool.settle(50);
      ran.length = 0;
      schedulerTesting.reset();
      scheduledRounds.$testReset();
      backgroundWork.$testReset();
      logger.$testReset();
    });

    test('[scheduler-t289] at least once: a run of a dead pod is taken over once and goes on from it', async () => {
      const store = await create();
      await store.update(deadRun('RecordsTakeoverScheduler', 'dead-1'));
      ManualSchedulerProvider.create().scheduler({ store, heartbeatMs: 500 }).attach();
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

    test('[scheduler-t290] run-once: the latest missed time runs once at start, as that time; without planned runs nothing', async () => {
      const store = await create();
      const fake = ManualSchedulerProvider.create()
        .scheduler({ store, heartbeatMs: 1_000 })
        .attach();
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
      const again = ManualSchedulerProvider.create()
        .scheduler({ store, heartbeatMs: 1_000 })
        .attach();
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
      const fake = ManualSchedulerProvider.create().scheduler({ store }).attach();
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
      const timing = ManualSchedulerProvider.create()
        .scheduler({ store, heartbeatMs: 1_000 })
        .attach();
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
