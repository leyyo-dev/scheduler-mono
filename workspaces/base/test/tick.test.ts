import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  backgroundWork,
  defineUnit,
  Fqn,
  logger,
  scheduledRounds,
  type AnyClass,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { locks, type LockStore } from '@leyyo/lock';
import {
  BaseScheduler,
  memorySchedulerStore,
  Scheduler,
  scheduler,
  schedulers,
  SchedulerHost,
  type RunRecord,
  type SchedulerContext,
  type SchedulerHook,
  type SchedulerStore,
} from '@leyyo/scheduler';
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';

const ran: string[] = [];

@Scheduler({ pattern: '0 3 * * *' })
class NightlyScheduler extends BaseScheduler {
  override run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
    ran.push(`Nightly@${ctx.scheduledAt.toISOString()}`);
    return Promise.resolve({ ok: true });
  }
}

/** Keeps the fence token of each of its runs. */
const fences: (number | undefined)[] = [];

@Scheduler({ pattern: '0 3 * * *' })
class FencedScheduler extends BaseScheduler {
  override run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
    fences.push(ctx.fence);
    return Promise.resolve({ ok: true });
  }
}

@Scheduler({ pattern: '0 3 * * *', timezone: 'Europe/Istanbul' })
class IstanbulScheduler extends BaseScheduler {
  override run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
    ran.push(`Istanbul@${ctx.scheduledAt.toISOString()}`);
    return Promise.resolve({ ok: true });
  }
}

@Scheduler({ pattern: '0 3 * * *', isEnabled: false })
class OffScheduler extends BaseScheduler {
  override run(): Promise<{ ok: boolean }> {
    ran.push('Off');
    return Promise.resolve({ ok: true });
  }
}

@Scheduler({ description: 'only triggered' })
class TriggeredScheduler extends BaseScheduler {
  override run(): Promise<{ ok: boolean }> {
    ran.push('Triggered');
    return Promise.resolve({ ok: true });
  }
}

@Scheduler({ pattern: '0 4 * * *', delivery: 'at-least-once' })
class TakeoverScheduler extends BaseScheduler {
  override run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
    ran.push(`Takeover:${ctx.trigger}`);
    return Promise.resolve({ ok: true });
  }
}

/** A store the pods share, in memory; `isTaken` plays another pod that claimed every run first. */
const podStore = (isTaken = false): SchedulerStore =>
  new Proxy(memorySchedulerStore(), {
    get: (target, key: keyof SchedulerStore) => {
      if (key === 'isShared') {
        return true;
      }
      if (key === 'claim' && isTaken) {
        return () => Promise.resolve('taken' as const);
      }
      return Reflect.get(target, key) as unknown;
    },
  });

/** A matcher of whole hours: `0 H * * *` matches minute 0 of hour H in the job's time zone. */
const hourly = (pattern: string, timezone: string, at: Date): boolean => {
  const [minute, hour] = pattern.split(' ');
  const local = new Intl.DateTimeFormat('en', {
    timeZone: timezone,
    hour: 'numeric',
    minute: 'numeric',
    second: 'numeric',
    hourCycle: 'h23',
  }).formatToParts(at);
  const part = (type: string): number => Number(local.find((p) => p.type === type)?.value);
  return part('second') === 0 && part('minute') === Number(minute) && part('hour') === Number(hour);
};

const attach = (store: SchedulerStore = podStore()): ManualSchedulerProvider => {
  schedulers.attach('main', store);
  const timing = ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
  timing.matcher = hourly;
  return timing;
};

// 03:00 UTC is 06:00 in Istanbul; 03:00 in Istanbul is 00:00 UTC.
const AT_3_UTC = new Date('2026-11-27T03:00:00Z');

afterEach(() => {
  ran.length = 0;
  schedulerTesting.reset();
  scheduledRounds.$testReset();
  backgroundWork.$testReset();
  logger.$testReset();
});

describe('a tick of a platform cron', () => {
  test('[scheduler-t248] runs every job whose pattern matches the minute in its own time zone', async () => {
    const timing = attach();
    scheduler.mount({
      jobs: [NightlyScheduler, IstanbulScheduler, OffScheduler, TriggeredScheduler],
    });
    const round = await scheduler.runTick(new Date('2026-11-27T03:00:41.250Z'), '* * * * *');
    testMatch.same(round.at, AT_3_UTC);
    testMatch.same(round.due, ['NightlyScheduler']);
    testMatch.same(ran, ['Nightly@2026-11-27T03:00:00.000Z']);
    testMatch.like(round.records, [{ job: 'NightlyScheduler', trigger: 'schedule' }]);
    // The provider is asked with the minute and each job's time zone; a job the code disables
    // and a job without a pattern are never asked about.
    testMatch.same(
      timing.matched.map((m) => `${m.pattern}|${m.timezone}|${m.at.toISOString()}`),
      [
        '0 3 * * *|UTC|2026-11-27T03:00:00.000Z',
        '0 3 * * *|Europe/Istanbul|2026-11-27T03:00:00.000Z',
      ],
    );
    const midnight = await scheduler.runTick(new Date('2026-11-27T00:00:00Z'));
    testMatch.same(midnight.due, ['IstanbulScheduler']);
    testMatch.same(ran.at(-1), 'Istanbul@2026-11-27T00:00:00.000Z');
    testMatch.same((await scheduler.runTick(new Date('2026-11-27T03:01:00Z'))).due, []);
    await assert.rejects(
      scheduler.runTick(new Date('not a time')),
      testMatch.error({ code: 'leyyo.scheduler.invalid-tick' }),
    );
  });

  test('[scheduler-t338] the scheduled entry point passes expired deadlines before opening the store', async () => {
    const store = podStore();
    const open = vi.spyOn(store, 'open');
    attach(store);
    scheduler.mount({ jobs: [NightlyScheduler] });
    const host = new SchedulerHost();
    host.schedule();
    try {
      const report = await scheduledRounds.run({ at: AT_3_UTC, deadline: new Date(0) });
      assert.equal(report.isOk, true);
      assert.equal(open.mock.calls.length, 0);
      assert.deepEqual(ran, []);
    } finally {
      host.unschedule();
      open.mockRestore();
    }
  });

  test('[scheduler-t339] a claim returning past the tick deadline is closed without running the job', async () => {
    const store = podStore();
    attach(store);
    scheduler.mount({ jobs: [NightlyScheduler] });
    // The start window runs on the monotonic clock.
    let now = performance.now();
    const clock = vi.spyOn(performance, 'now').mockImplementation(() => now);
    const claim = store.claim.bind(store);
    const late = vi.spyOn(store, 'claim').mockImplementationOnce(async (...args) => {
      const outcome = await claim(...args);
      now += 101;
      return outcome;
    });
    try {
      const result = await scheduler.runTick(AT_3_UTC, undefined, new Date(Date.now() + 100));
      assert.deepEqual(ran, []);
      assert.deepEqual(
        result.records.map((record) => record.status),
        ['interrupted'],
      );
      const record = result.records[0];
      assert.ok(record);
      assert.equal((await store.findRun(record.runId))?.status, 'interrupted');
    } finally {
      late.mockRestore();
      clock.mockRestore();
    }
  });

  test('[scheduler-t345] a wall-clock step back during the claim cannot start a locked job past the tick deadline', async () => {
    // A store without an overlap check: the job holds the lock of @leyyo/lock while it runs.
    const store = new Proxy(podStore(), {
      get: (target, key: keyof SchedulerStore) =>
        key === 'hasOverlapCheck' ? false : (Reflect.get(target, key) as unknown),
    });
    const acquired: string[] = [];
    const lockStore: LockStore = {
      name: 'test',
      open: () => Promise.resolve(),
      acquire: (key) => {
        acquired.push(key);
        return Promise.resolve(1);
      },
      renew: () => Promise.resolve(true),
      release: () => Promise.resolve(true),
      holder: () => Promise.resolve(undefined),
    };
    locks.attach('main', lockStore);
    attach(store);
    scheduler.mount({ jobs: [NightlyScheduler] });
    let mono = performance.now();
    let wall = Date.now();
    const monoClock = vi.spyOn(performance, 'now').mockImplementation(() => mono);
    const wallClock = vi.spyOn(Date, 'now').mockImplementation(() => wall);
    const claim = store.claim.bind(store);
    const late = vi.spyOn(store, 'claim').mockImplementationOnce(async (...args) => {
      const outcome = await claim(...args);
      // The deadline passes while the wall clock is stepped back an hour.
      mono += 101;
      wall -= 3_600_000;
      return outcome;
    });
    onTestFinished(() => {
      late.mockRestore();
      wallClock.mockRestore();
      monoClock.mockRestore();
      locks.$testReset();
    });
    const result = await scheduler.runTick(AT_3_UTC, undefined, new Date(wall + 100));
    assert.deepEqual(ran, []);
    assert.deepEqual(acquired, []);
    assert.deepEqual(
      result.records.map((record) => record.status),
      ['interrupted'],
    );
  });

  test('[scheduler-t340] a stale-run scan returning after the tick deadline leaves takeover for later', async () => {
    const store = podStore();
    const dead = deadRun('TakeoverScheduler', 'deadline-dead');
    await store.update(dead);
    attach(store);
    scheduler.mount({ jobs: [TakeoverScheduler] });
    let now = performance.now();
    const clock = vi.spyOn(performance, 'now').mockImplementation(() => now);
    const list = store.listRuns.bind(store);
    const late = vi.spyOn(store, 'listRuns').mockImplementationOnce(async (...args) => {
      const result = await list(...args);
      now += 101;
      return result;
    });
    try {
      const result = await scheduler.runTick(AT_3_UTC, undefined, new Date(Date.now() + 100));
      assert.deepEqual(result.records, []);
      assert.deepEqual(ran, []);
      assert.equal((await store.findRun(dead.runId))?.status, 'running');
      const next = await scheduler.runTick(AT_3_UTC);
      assert.deepEqual(
        next.records.map((record) => record.trigger),
        ['takeover'],
      );
    } finally {
      late.mockRestore();
      clock.mockRestore();
    }
  });

  test('[scheduler-t304] a tick opens the store only, never the extensions', async () => {
    const events: string[] = [];
    const store = podStore();
    schedulers.attach(
      'main',
      new Proxy(store, {
        get: (target, key: keyof SchedulerStore) =>
          key === 'open'
            ? () => {
                events.push('store');
                return target.open();
              }
            : (Reflect.get(target, key) as unknown),
      }),
    );
    const timing = ManualSchedulerProvider.create()
      .scheduler({
        heartbeatMs: 1_000,
        extensions: [
          {
            name: 'watched-extension',
            open: () => {
              events.push('extension');
              return Promise.resolve();
            },
            close: () => Promise.resolve(),
          },
        ],
      })
      .attach();
    timing.matcher = hourly;
    scheduler.mount({ jobs: [NightlyScheduler] });
    const round = await scheduler.runTick(AT_3_UTC);
    testMatch.same(round.due, ['NightlyScheduler']);
    testMatch.same(ran, ['Nightly@2026-11-27T03:00:00.000Z']);
    assert.equal(events.includes('extension'), false);
    assert.equal(events.includes('store'), true);
  });

  test('[scheduler-t250] two ticks of the same minute, and a timer of it, run the job once', async () => {
    const timing = attach();
    scheduler.mount({ jobs: [NightlyScheduler] });
    const first = await scheduler.runTick(new Date('2026-11-27T03:00:02Z'));
    const second = await scheduler.runTick(new Date('2026-11-27T03:00:59.999Z'));
    testMatch.same(first.due, ['NightlyScheduler']);
    testMatch.same(second.due, ['NightlyScheduler']);
    testMatch.same(second.records, []);
    await scheduler.start();
    timing.tick('NightlyScheduler', AT_3_UTC);
    await testTool.settle(50);
    testMatch.same(ran, ['Nightly@2026-11-27T03:00:00.000Z']);
    const { items } = await scheduler.history(NightlyScheduler);
    testMatch.same(
      items.map((r) => r.runId),
      [first.records[0]?.runId],
    );
  });

  test('[scheduler-t251] a paused, disabled or stopped job is skipped, as at a timed run', async () => {
    attach();
    scheduler.mount({ jobs: [NightlyScheduler] });
    await scheduler.pause(NightlyScheduler, { reason: 'maintenance' });
    testMatch.like((await scheduler.runTick(AT_3_UTC)).records, [
      { status: 'skipped', skipReason: 'paused', trigger: 'schedule' },
    ]);
    await scheduler.resume(NightlyScheduler);
    await scheduler.disable(NightlyScheduler, { reason: 'off' });
    testMatch.like((await scheduler.runTick(new Date('2026-11-28T03:00:00Z'))).records, [
      { status: 'skipped', skipReason: 'disabled' },
    ]);
    await scheduler.enable(NightlyScheduler);
    await scheduler.stopAll({ reason: 'incident' });
    testMatch.like((await scheduler.runTick(new Date('2026-11-29T03:00:00Z'))).records, [
      { status: 'skipped', skipReason: 'stopped' },
    ]);
    testMatch.same(ran, []);
  });

  test('[scheduler-t252] a tick is one beat: it takes over a dead run and tells the hooks', async () => {
    const store = podStore();
    await store.update(deadRun('TakeoverScheduler', 'dead-1'));
    attach(store);
    const beats: unknown[] = [];
    const hook: SchedulerHook = {
      beat: (event) => {
        beats.push(event);
      },
    };
    scheduler.hook(hook);
    scheduler.mount({ jobs: [TakeoverScheduler] });
    const round = await scheduler.runTick(AT_3_UTC);
    testMatch.same(round.due, []);
    testMatch.like(round.records, [{ trigger: 'takeover', status: 'success' }]);
    assert.equal((await store.findRun('dead-1'))?.status, 'taken-over');
    testMatch.same(ran, ['Takeover:takeover']);
    await testTool.until(() => beats.length === 1);
    testMatch.like(beats, [{ runIds: [] }]);
  });

  test('[scheduler-t323] a tick closes the dead run of an at-most-once job abandoned; the runs of such jobs are read once per lease', async () => {
    const store = podStore();
    await store.update(deadRun('NightlyScheduler', 'dead-2'));
    await store.update(deadRun('TakeoverScheduler', 'dead-3'));
    const reads: string[] = [];
    const counted: SchedulerStore = new Proxy(store, {
      get: (target, key: keyof SchedulerStore) =>
        key === 'listRuns'
          ? (job: string, page: { readonly limit: number; readonly offset: number }) => {
              reads.push(job);
              return target.listRuns(job, page);
            }
          : (Reflect.get(target, key) as unknown),
    });
    attach(counted);
    scheduler.mount({ jobs: [NightlyScheduler, TakeoverScheduler] });
    await scheduler.runTick(new Date('2026-11-27T05:00:00Z'));
    assert.equal((await store.findRun('dead-2'))?.status, 'abandoned');
    assert.equal((await store.findRun('dead-3'))?.status, 'taken-over');
    // The next tick, within three beats: the job taken over is read again, the other one not.
    await scheduler.runTick(new Date('2026-11-27T05:01:00Z'));
    testMatch.same(reads.filter((j) => j === 'NightlyScheduler').length, 1);
    testMatch.same(reads.filter((j) => j === 'TakeoverScheduler').length, 2);
    testMatch.same(ran, ['Takeover:takeover']);
  });

  test('[scheduler-t351] the lock of a run is freed while its final record is still being written', async () => {
    // A store without an overlap check, whose final write hangs: a stop at that moment closes it.
    let finish: () => void = () => undefined;
    const held = new Promise<void>((resolve) => {
      finish = resolve;
    });
    const events: string[] = [];
    const base = podStore();
    const store = new Proxy(base, {
      get: (target, key: keyof SchedulerStore) => {
        if (key === 'hasOverlapCheck') {
          return false;
        }
        if (key === 'update') {
          return async (record: RunRecord) => {
            if (record.status === 'success') {
              events.push('final-write');
              await held;
            }
            return target.update(record);
          };
        }
        return Reflect.get(target, key) as unknown;
      },
    });
    const lockStore: LockStore = {
      name: 'test',
      open: () => Promise.resolve(),
      acquire: () => Promise.resolve(1),
      renew: () => Promise.resolve(true),
      release: () => {
        events.push('release');
        return Promise.resolve(true);
      },
      holder: () => Promise.resolve(undefined),
    };
    locks.attach('main', lockStore);
    onTestFinished(() => {
      locks.$testReset();
    });
    attach(store);
    scheduler.mount({ jobs: [NightlyScheduler] });
    const ticking = scheduler.runTick(AT_3_UTC);
    await testTool.settle(50);
    // Freed while the final write still hangs, not after it.
    testMatch.same([...events].sort(), ['final-write', 'release']);
    finish();
    const result = await ticking;
    testMatch.same(
      result.records.map((record) => record.status),
      ['success'],
    );
  });

  test('[scheduler-t363] a job gets the fence token of its lock, a higher one each run; none without a lock', async () => {
    const store = new Proxy(podStore(), {
      get: (target, key: keyof SchedulerStore) =>
        key === 'hasOverlapCheck' ? false : (Reflect.get(target, key) as unknown),
    });
    let fence = 6;
    const lockStore: LockStore = {
      name: 'test',
      open: () => Promise.resolve(),
      acquire: () => Promise.resolve(++fence),
      renew: () => Promise.resolve(true),
      release: () => Promise.resolve(true),
      holder: () => Promise.resolve(undefined),
    };
    locks.attach('main', lockStore);
    onTestFinished(() => {
      locks.$testReset();
      fences.length = 0;
    });
    attach(store);
    scheduler.mount({ jobs: [FencedScheduler] });
    await scheduler.runTick(AT_3_UTC);
    await scheduler.runTick(new Date(AT_3_UTC.getTime() + 86_400_000));
    testMatch.same(fences, [7, 8]);
    // A store with an overlap check of its own takes no lock: no fence.
    schedulerTesting.reset();
    attach();
    scheduler.mount({ jobs: [FencedScheduler] });
    await scheduler.runTick(AT_3_UTC);
    testMatch.same(fences, [7, 8, undefined]);
  });

  test('[scheduler-t408] a drain that begins as a run ends waits until its lock is freed, before the lock store closes', async () => {
    const store = new Proxy(podStore(), {
      get: (target, key: keyof SchedulerStore) =>
        key === 'hasOverlapCheck' ? false : (Reflect.get(target, key) as unknown),
    });
    const entered = Promise.withResolvers<undefined>();
    const gate = Promise.withResolvers<undefined>();
    const events: string[] = [];
    const lockStore: LockStore = {
      name: 'test',
      open: () => Promise.resolve(),
      acquire: () => Promise.resolve(1),
      renew: () => Promise.resolve(true),
      release: async () => {
        entered.resolve(undefined);
        await gate.promise;
        events.push('freed');
        return true;
      },
      holder: () => Promise.resolve(undefined),
    };
    locks.attach('main', lockStore);
    onTestFinished(() => {
      locks.$testReset();
    });
    attach(store);
    scheduler.mount({ jobs: [NightlyScheduler] });
    const run = scheduler.trigger(NightlyScheduler);
    // The job has returned and its lock is on its way back: the moment of the SIGTERM.
    await entered.promise;
    // The shutdown hooks, which close the lock store, come after the drain.
    const draining = scheduler.drain().then(() => {
      events.push('drained');
    });
    await testTool.settle(50);
    testMatch.same(events, []);
    gate.resolve(undefined);
    await draining;
    testMatch.same(events, ['freed', 'drained']);
    assert.equal((await run.finished).status, 'success');
  });
});

let sequence = 0;

interface LazyUnit {
  readonly fqn: string;
  loads: number;
}

/** A unit whose entry defines a lazy job when it is imported, counting the imports. */
const lazyUnit = (): LazyUnit => {
  sequence++;
  const fqn = `test.tick.Report${String(sequence)}Scheduler`;
  const unit: LazyUnit = { fqn, loads: 0 };
  defineUnit(`test.tick.Report${String(sequence)}Unit`, {
    entries: {
      [fqn]: () => {
        unit.loads++;
        const define = (): AnyClass => {
          @Fqn(fqn)
          @Scheduler()
          class ReportScheduler extends BaseScheduler {
            override run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
              ran.push(`${fqn}@${ctx.scheduledAt.toISOString()}`);
              return Promise.resolve({ ok: true });
            }
          }
          return ReportScheduler;
        };
        define();
        return Promise.resolve();
      },
    },
  });
  return unit;
};

describe('a lazy job at a tick', () => {
  test('[scheduler-t249] is claimed, then imported; a claim another pod won imports nothing', async () => {
    const lazy = lazyUnit();
    attach();
    scheduler.lazy(lazy.fqn, { pattern: '0 3 * * *' });
    // Not mounted yet: the tick mounts every job first (the classes of this file among them).
    const round = await scheduler.runTick(AT_3_UTC);
    assert.ok(round.due.includes(lazy.fqn));
    testMatch.like(
      round.records.find((r) => r.job === lazy.fqn),
      { status: 'success' },
    );
    assert.equal(lazy.loads, 1);
    assert.ok(ran.includes(`${lazy.fqn}@2026-11-27T03:00:00.000Z`));
    testMatch.like(await scheduler.state(lazy.fqn), { isLazy: true, isLoaded: true });

    schedulerTesting.reset();
    const other = lazyUnit();
    attach(podStore(true));
    scheduler.lazy(other.fqn, { pattern: '0 3 * * *' });
    scheduler.mount({ jobs: [] });
    const taken = await scheduler.runTick(AT_3_UTC);
    testMatch.same(taken.due, [other.fqn]);
    testMatch.same(taken.records, []);
    assert.equal(other.loads, 0);
    testMatch.like(await scheduler.state(other.fqn), { isLazy: true, isLoaded: false });
  });
});

describe('the scheduled entry point and the background work', () => {
  test('[scheduler-t273] the host hangs runTick on scheduledRounds at bootstrap and takes it off at shutdown', async () => {
    attach();
    scheduler.mount({ jobs: [NightlyScheduler] });
    const host = new SchedulerHost();
    host.schedule();
    host.schedule();
    testMatch.same(scheduledRounds.names, ['leyyo.scheduler']);
    const report = await scheduledRounds.run({ at: new Date('2026-11-27T03:00:12Z') });
    assert.equal(report.isOk, true);
    testMatch.like(
      report.rounds.find((r) => r.name === 'leyyo.scheduler'),
      { isOk: true },
    );
    testMatch.same(ran, ['Nightly@2026-11-27T03:00:00.000Z']);
    host.unschedule();
    testMatch.same(scheduledRounds.names, []);
  });

  test('[scheduler-t274] the takeover a beat starts is pending work until it ends', async () => {
    const store = podStore();
    await store.update(deadRun('TakeoverScheduler', 'dead-2'));
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    let lists = 0;
    const slow = new Proxy(store, {
      get: (target, key: keyof SchedulerStore) =>
        key === 'listRuns'
          ? async (...args: Parameters<SchedulerStore['listRuns']>) => {
              lists++;
              await gate;
              return target.listRuns(...args);
            }
          : (Reflect.get(target, key) as unknown),
    });
    schedulers.attach('main', slow);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 30 }).attach();
    scheduler.mount({ jobs: [TakeoverScheduler] });
    await scheduler.start();
    await testTool.until(() => lists > 0);
    assert.ok(backgroundWork.pending >= 1);
    release();
    await backgroundWork.settle();
    await testTool.until(() => ran.includes('Takeover:takeover'));
    await scheduler.drain();
  });

  test('[scheduler-t275] a heartbeat on its way to the store is pending work', async () => {
    const store = memorySchedulerStore();
    let holdUpdates = false;
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    let held = 0;
    const slow = new Proxy(store, {
      get: (target, key: keyof SchedulerStore) =>
        key === 'update'
          ? async (record: RunRecord) => {
              if (holdUpdates) {
                held++;
                await gate;
              }
              return target.update(record);
            }
          : (Reflect.get(target, key) as unknown),
    });
    schedulers.attach('main', slow);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 30 }).attach();
    let finish: () => void = () => undefined;
    const busy = new Promise<void>((resolve) => {
      finish = resolve;
    });
    @Scheduler()
    class BusyBeatScheduler extends BaseScheduler {
      override async run(): Promise<{ ok: boolean }> {
        holdUpdates = true;
        await busy;
        return { ok: true };
      }
    }
    const run = scheduler.trigger(BusyBeatScheduler);
    await testTool.until(() => held > 0);
    assert.ok(backgroundWork.pending >= 1);
    holdUpdates = false;
    release();
    finish();
    assert.equal((await run.finished).status, 'success');
    await backgroundWork.settle();
    assert.equal(backgroundWork.pending, 0);
  });
});

/**
 * When the dead runs started: a day ago, within the 30 days the scheduler keeps runs, so the purge
 * of a start never removes them before the takeover reads them (a fixed date ages out).
 */
const DEAD_AT = new Date(
  Math.floor(Date.now() / 86_400_000) * 86_400_000 - 86_400_000 + 4 * 3_600_000,
);
/** A run of a pod that died long ago. */
function deadRun(job: string, runId: string): RunRecord {
  return {
    job,
    runId,
    trigger: 'schedule',
    scheduledAt: DEAD_AT,
    startedAt: DEAD_AT,
    heartbeatAt: new Date(DEAD_AT.getTime() + 5_000),
    pod: 'gone',
    status: 'running',
    errorCount: 0,
    correlationId: runId,
    isDryRun: false,
    timezone: 'UTC',
  };
}
