import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { once } from 'node:events';
import {
  asl,
  callLanguage,
  BadRequestError,
  config,
  ConfigLoadError,
  DeveloperError,
  developerWarnings,
  Fqn,
  Injectable,
  logger,
  OnServe,
  OnVerify,
  Overridable,
  Overrider,
  scheduledRounds,
  ServiceUnavailableError,
  type AnyClass,
  type HookTransport,
  ConflictError,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  BaseScheduler,
  DryRunRefusedError,
  JobNotFoundError,
  memorySchedulerStore,
  RunNotStuckError,
  Scheduler,
  scheduler,
  schedulers,
  SchedulerHost,
  type RunRecord,
  type SchedulerContext,
  type SchedulerHook,
  type SchedulerStore,
  SCHEDULER_COMMAND_CHANNELS,
  SchedulerConfig,
  schedulerMetrics,
} from '@leyyo/scheduler';
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';

const UUID_V7 = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

@Scheduler({ description: 'Counts to three' })
class CountScheduler extends BaseScheduler<{ counted: number }, { upTo?: number }> {
  override run(ctx: SchedulerContext<{ upTo?: number }>): Promise<{ counted: number }> {
    const upTo = ctx.payload?.upTo ?? 3;
    for (let index = 0; index < upTo; index++) {
      ctx.setProgress({ current: index + 1, total: upTo, key: `item-${String(index)}` });
    }
    return Promise.resolve({ counted: upTo });
  }
}

/** Answers the language of its run. */
@Scheduler()
class LanguageScheduler extends BaseScheduler<{ language: string | undefined }> {
  override run(): Promise<{ language: string | undefined }> {
    return Promise.resolve({ language: callLanguage.given });
  }
}

@Scheduler({ onError: 'continue' })
class LenientScheduler extends BaseScheduler {
  override run(ctx: SchedulerContext): Promise<{ sent: number }> {
    let sent = 0;
    for (const ref of ['a', 'b', 'c']) {
      try {
        if (ref !== 'b') {
          throw new BadRequestError('Bad item', { ref });
        }
        sent++;
      } catch (e) {
        ctx.addError(e, { ref });
      }
    }
    return Promise.resolve({ sent });
  }
}

@Scheduler()
class StrictScheduler extends BaseScheduler {
  override run(ctx: SchedulerContext): Promise<{ sent: number }> {
    try {
      throw new BadRequestError('First item is bad');
    } catch (e) {
      ctx.addError(e, { ref: 'first' });
    }
    return Promise.resolve({ sent: 1 });
  }
}

@Scheduler()
class ThrowingScheduler extends BaseScheduler {
  override run(): Promise<{ sent: number }> {
    return Promise.reject(new BadRequestError('Nothing to send'));
  }
}

@Scheduler({ canDryRun: true })
class DryScheduler extends BaseScheduler {
  override run(ctx: SchedulerContext): Promise<{ isDryRun: boolean }> {
    return Promise.resolve({ isDryRun: ctx.isDryRun });
  }
}

@Scheduler({ timeoutMs: 30 })
class SlowScheduler extends BaseScheduler {
  override async run(ctx: SchedulerContext): Promise<{ aborted: boolean }> {
    await testTool.settle(80);
    return { aborted: ctx.signal.aborted };
  }
}

let release: () => void = () => undefined;

@Scheduler({ pattern: '* * * * *' })
class LongScheduler extends BaseScheduler {
  override async run(): Promise<{ done: boolean }> {
    await new Promise<void>((resolve) => {
      release = resolve;
    });
    return { done: true };
  }
}

@Scheduler({ pattern: '0 3 * * *', timezone: 'Europe/Istanbul' })
class NightlyScheduler extends BaseScheduler {
  override run(): Promise<{ ok: boolean }> {
    return Promise.resolve({ ok: true });
  }
}

@Scheduler({ pattern: 'bad' })
class BadPatternScheduler extends BaseScheduler {}

@Scheduler({ timezone: 'Mars/Olympus' })
class BadZoneScheduler extends BaseScheduler {}

@Scheduler()
class NoRunScheduler extends BaseScheduler {}

const recording = (): SchedulerHook & { events: string[] } => {
  const events: string[] = [];
  return {
    events,
    started: (r) => {
      events.push(`started:${r.job}`);
      return Promise.resolve();
    },
    finished: (r) => {
      events.push(`finished:${r.status}`);
      return Promise.resolve();
    },
  };
};

afterEach(() => {
  release();
  schedulerTesting.reset();
});

describe('a manual run', () => {
  test('[scheduler-t103] runs the job and records its result, progress and ids', async () => {
    const record = await schedulerTesting.run(CountScheduler, { payload: { upTo: 5 } });
    assert.equal(record.status, 'success');
    testMatch.same(record.result, { counted: 5 });
    testMatch.same(record.progress, { current: 5, total: 5, key: 'item-4' });
    assert.equal(record.job, 'CountScheduler');
    assert.equal(record.trigger, 'manual');
    assert.match(record.runId, UUID_V7);
    assert.equal(record.correlationId, record.runId);
    assert.equal(record.errorCount, 0);
  });

  test('[scheduler-t104] takes the correlation id of the call that triggered it', async () => {
    const record = await schedulerTesting.run(CountScheduler, { correlationId: 'panel-click-1' });
    assert.equal(record.correlationId, 'panel-click-1');
  });

  test('[scheduler-t361] takes the correlation id of the call it is triggered in (scheduler-317)', async () => {
    const run = asl.run('http', () => scheduler.trigger(CountScheduler), {
      correlationId: 'call-7',
    });
    const record = await run.finished;
    assert.equal(record.correlationId, 'call-7');
  });

  test('[scheduler-t362] takes the language of the call it is triggered in (scheduler-317)', async () => {
    const run = asl.run('http', () => {
      callLanguage.set('tr');
      return scheduler.trigger(LanguageScheduler);
    });
    testMatch.same((await run.finished).result, { language: 'tr' });
    const alone = await scheduler.trigger(LanguageScheduler).finished;
    testMatch.same(alone.result, { language: undefined });
  });

  test('[scheduler-t105] gives the run id at once', async () => {
    const run = scheduler.trigger(CountScheduler);
    assert.match(run.runId, UUID_V7);
    assert.equal((await run.finished).runId, run.runId);
  });

  test('[scheduler-t106] an unknown job is refused', () => {
    assert.throws(() => scheduler.trigger('NoSuchScheduler'), JobNotFoundError);
  });

  test('[scheduler-t107] a job that does not write run fails', async () => {
    const record = await schedulerTesting.run(NoRunScheduler);
    assert.equal(record.status, 'failed');
    assert.equal(record.errorCount, 1);
  });
});

describe('errors', () => {
  test('[scheduler-t108] with continue, errors are collected and the run is partial', async () => {
    const record = await schedulerTesting.run(LenientScheduler);
    assert.equal(record.status, 'partial');
    testMatch.same(record.result, { sent: 1 });
    assert.equal(record.errorCount, 2);
    testMatch.same(record.error, { name: 'BadRequestError', message: 'Bad item', ref: 'a' });
  });

  test('[scheduler-t109] with stop, the first error ends the run', async () => {
    const record = await schedulerTesting.run(StrictScheduler);
    assert.equal(record.status, 'failed');
    assert.equal(record.errorCount, 1);
    testMatch.same(record.error, {
      name: 'BadRequestError',
      message: 'First item is bad',
      ref: 'first',
    });
  });

  test('[scheduler-t110] a thrown error fails the run', async () => {
    const record = await schedulerTesting.run(ThrowingScheduler);
    assert.equal(record.status, 'failed');
    assert.equal(record.errorCount, 1);
    assert.equal(record.error?.name, 'BadRequestError');
  });
});

describe('dry runs and time limits', () => {
  test('[scheduler-t111] a dry run of a job without canDryRun is refused', () => {
    assert.throws(() => scheduler.trigger(CountScheduler, { isDryRun: true }), DryRunRefusedError);
  });

  test('[scheduler-t112] a job with canDryRun gets isDryRun', async () => {
    const record = await schedulerTesting.run(DryScheduler, { isDryRun: true });
    testMatch.same(record.result, { isDryRun: true });
    assert.equal(record.isDryRun, true);
  });

  test('[scheduler-t113] a run past timeoutMs ends timeout and its late end changes nothing', async () => {
    const record = await schedulerTesting.run(SlowScheduler);
    assert.equal(record.status, 'timeout');
    assert.equal(record.error?.name, 'RunTimeoutError');
    await testTool.settle(100);
    const { items } = await scheduler.history(SlowScheduler);
    assert.equal(items[0]?.status, 'timeout');
  });
});

describe('scheduled runs', () => {
  const start = async (
    options: { store?: SchedulerStore } = {},
  ): Promise<ManualSchedulerProvider> => {
    const fake = ManualSchedulerProvider.create()
      .scheduler({ ...options, heartbeatMs: 1_000 })
      .attach();
    scheduler.mount({ jobs: [LongScheduler, NightlyScheduler] });
    await scheduler.start();
    return fake;
  };

  test('[scheduler-t114] jobs with a pattern are handed to the provider with their time zone', async () => {
    const fake = await start();
    assert.equal(fake.isStarted, true);
    assert.equal(fake.jobs.get('NightlyScheduler')?.timezone, 'Europe/Istanbul');
    assert.equal(fake.jobs.get('NightlyScheduler')?.pattern, '0 3 * * *');
  });

  test('[scheduler-t115] one tick runs once, also when it comes twice (one claim per time)', async () => {
    const fake = await start();
    const at = new Date('2026-11-07T00:00:00.400Z');
    fake.tick('NightlyScheduler', at);
    fake.tick('NightlyScheduler', at);
    await testTool.settle(20);
    const { items } = await scheduler.history(NightlyScheduler);
    assert.equal(items.length, 1);
    assert.equal(items[0]?.scheduledAt.toISOString(), '2026-11-07T00:00:00.000Z');
    assert.equal(items[0].trigger, 'schedule');
  });

  test('[scheduler-t116] a run due while the previous one goes on is skipped (overlap)', async () => {
    const fake = await start();
    fake.tick('LongScheduler', new Date('2026-11-07T00:00:00Z'));
    await testTool.settle(20);
    fake.tick('LongScheduler', new Date('2026-11-07T00:01:00Z'));
    await testTool.settle(20);
    release();
    await testTool.settle(20);
    const { items } = await scheduler.history(LongScheduler);
    testMatch.same(items.map((r) => r.status).sort(), ['skipped', 'success']);
    assert.equal(items.find((r) => r.status === 'skipped')?.skipReason, 'overlap');
  });

  test('[scheduler-t117] a paused job is skipped until resumed', async () => {
    const fake = await start();
    await scheduler.pause(NightlyScheduler, { reason: 'maintenance', by: 'ops' });
    assert.equal((await scheduler.state(NightlyScheduler)).isPaused, true);
    fake.tick('NightlyScheduler', new Date('2026-11-07T00:00:00Z'));
    await testTool.settle(20);
    await scheduler.resume(NightlyScheduler);
    fake.tick('NightlyScheduler', new Date('2026-11-08T00:00:00Z'));
    await testTool.settle(20);
    const { items } = await scheduler.history(NightlyScheduler);
    testMatch.same(items.map((r) => `${r.status}:${r.skipReason ?? ''}`).sort(), [
      'skipped:paused',
      'success:',
    ]);
  });

  test('[scheduler-t118] a pause with a passed until does not hold', async () => {
    const fake = await start();
    await scheduler.pause(NightlyScheduler, { reason: 'short', until: new Date(Date.now() - 1) });
    fake.tick('NightlyScheduler', new Date('2026-11-07T00:00:00Z'));
    await testTool.settle(20);
    assert.equal((await scheduler.history(NightlyScheduler)).items[0]?.status, 'success');
  });

  test('[scheduler-t119] a store that cannot be reached skips the run (store-down)', async () => {
    const store = memorySchedulerStore();
    store.claim = () => Promise.reject(new BadRequestError('down'));
    const notifier = recording();
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().attach();
    scheduler.hook(notifier);
    scheduler.mount({ jobs: [NightlyScheduler] });
    await scheduler.start();
    const fake = (await import('@leyyo/core')).provider.get(ManualSchedulerProvider);
    fake.tick('NightlyScheduler', new Date('2026-11-07T00:00:00Z'));
    await testTool.settle(20);
    testMatch.same(notifier.events, ['finished:skipped']);
  });

  test('[scheduler-t120] state and history answer as lists do', async () => {
    const fake = await start();
    for (const day of ['07', '08', '09']) {
      fake.tick('NightlyScheduler', new Date(`2026-11-${day}T00:00:00Z`));
      await testTool.settle(20);
    }
    const page = await scheduler.history(NightlyScheduler, { limit: 2, offset: 1 });
    testMatch.same(page.pagination, { limit: 2, offset: 1, total: 3 });
    assert.equal(page.items.length, 2);
    const state = await scheduler.state(NightlyScheduler);
    assert.equal(state.last?.status, 'success');
    assert.equal(state.pattern, '0 3 * * *');
    assert.equal(state.isEnabled, true);
  });
});

describe('notifiers and clearing', () => {
  test('[scheduler-t121] notifiers hear the start and the end; a failing one changes nothing', async () => {
    const notifier = recording();
    const broken: SchedulerHook = {
      finished: () => Promise.reject(new BadRequestError('down')),
    };
    ManualSchedulerProvider.create().scheduler({}).attach();
    scheduler.hook(notifier);
    scheduler.hook(broken);
    const record = await schedulerTesting.run(CountScheduler);
    assert.equal(record.status, 'success');
    testMatch.same(notifier.events, ['started:CountScheduler', 'finished:success']);
  });

  test('[scheduler-t122] a stuck run is cleared to abandoned; a finished one is not', async () => {
    const store = memorySchedulerStore();
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    const stuck: RunRecord = {
      job: 'CountScheduler',
      runId: 'stuck-1',
      trigger: 'schedule',
      scheduledAt: new Date('2026-11-01T00:00:00Z'),
      startedAt: new Date('2026-11-01T00:00:00Z'),
      heartbeatAt: new Date('2026-11-01T00:00:01Z'),
      pod: 'gone',
      status: 'running',
      errorCount: 0,
      correlationId: 'stuck-1',
      isDryRun: false,
      timezone: 'UTC',
    };
    await store.update(stuck);
    assert.equal((await scheduler.clear('stuck-1')).status, 'abandoned');
    await assert.rejects(scheduler.clear('stuck-1'), RunNotStuckError);
  });

  test('[scheduler-t355] a heartbeat that lands between the read and the write of clear wins (scheduler-326)', async () => {
    const store = memorySchedulerStore();
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    const stuck: RunRecord = {
      job: 'CountScheduler',
      runId: 'late-beat',
      trigger: 'schedule',
      scheduledAt: new Date('2026-11-01T00:00:00Z'),
      startedAt: new Date('2026-11-01T00:00:00Z'),
      heartbeatAt: new Date('2026-11-01T00:00:01Z'),
      pod: 'slow',
      status: 'running',
      errorCount: 0,
      correlationId: 'late-beat',
      isDryRun: false,
      timezone: 'UTC',
    };
    await store.update(stuck);
    const read = store.findRun.bind(store);
    let reads = 0;
    vi.spyOn(store, 'findRun').mockImplementation(async (runId) => {
      const found = await read(runId);
      reads++;
      if (reads === 1) {
        // The pod beats right after clear read the run.
        await store.update({ ...stuck, heartbeatAt: new Date() });
      }
      return found;
    });
    await assert.rejects(scheduler.clear('late-beat'), RunNotStuckError);
    vi.restoreAllMocks();
    assert.equal((await store.findRun('late-beat'))?.status, 'running');
  });
});

describe('checks at start', () => {
  test('[scheduler-t123] a job with a pattern needs a provider', () => {
    assert.throws(
      () => {
        scheduler.mount({ jobs: [NightlyScheduler] });
      },
      testMatch.error({ code: 'leyyo.scheduler.no-provider' }),
    );
  });

  test('[scheduler-t124] the provider checks the patterns', () => {
    ManualSchedulerProvider.create().attach();
    assert.throws(
      () => {
        scheduler.mount({ jobs: [BadPatternScheduler] });
      },
      testMatch.error({ code: 'leyyo.scheduler.invalid-pattern' }),
    );
  });

  test('[scheduler-t125] an unknown time zone fails', () => {
    assert.throws(
      () => {
        scheduler.mount({ jobs: [BadZoneScheduler] });
      },
      testMatch.error({ code: 'leyyo.scheduler.invalid-timezone' }),
    );
  });

  test('[scheduler-t126] two jobs with one identity fail', () => {
    const make = (): AnyClass => {
      @Fqn('test.SameJob')
      @Scheduler()
      class Same extends BaseScheduler {}
      return Same;
    };
    const first = make();
    assert.throws(() => make(), DeveloperError);
    testMatch.same(scheduler.jobs, []);
    scheduler.mount({ jobs: [first] });
    testMatch.same(scheduler.jobs, ['test.SameJob']);
  });

  test('[scheduler-t127] invalid options of @Scheduler fail when declared', () => {
    assert.throws(
      () => {
        @Scheduler({ timeoutMs: -1 })
        class Negative extends BaseScheduler {}
        return Negative;
      },
      testMatch.error({ code: 'leyyo.scheduler.invalid-job' }),
    );
  });
});

const seen: { trigger: string; previous: unknown }[] = [];

@Scheduler({ pattern: '0 4 * * *', delivery: 'at-least-once', canResume: true })
class TakeoverScheduler extends BaseScheduler {
  override run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
    seen.push({ trigger: ctx.trigger, previous: ctx.previous });
    ctx.setProgress({ current: 1, key: 'INV-6' });
    return Promise.resolve({ ok: true });
  }
}

@Scheduler({ pattern: '0 5 * * *' })
class OnceScheduler extends BaseScheduler {
  override run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
    seen.push({ trigger: ctx.trigger, previous: ctx.previous });
    return Promise.resolve({ ok: true });
  }
}

let shouldFail = false;

@Scheduler({ canResume: true })
class ResumeScheduler extends BaseScheduler {
  override run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
    seen.push({ trigger: ctx.trigger, previous: ctx.previous });
    ctx.setProgress({ current: 2, key: 'INV-2' });
    return shouldFail
      ? Promise.reject(new BadRequestError('Broken'))
      : Promise.resolve({ ok: true });
  }
}

@Scheduler({ canResume: true })
class KeylessScheduler extends BaseScheduler {
  override run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
    ctx.setProgress({ current: 1 });
    return Promise.resolve({ ok: true });
  }
}

const dryRuns: boolean[] = [];

@Scheduler({ pattern: '0 4 * * *', delivery: 'at-least-once', canDryRun: true })
class DryTakeoverScheduler extends BaseScheduler {
  override run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
    dryRuns.push(ctx.isDryRun);
    return Promise.resolve({ ok: true });
  }
}

const cuts: { trigger: string; payload: unknown; previous: unknown }[] = [];
let shouldEnd = false;

/** Works until its signal is aborted, unless `shouldEnd`. */
@Scheduler({ pattern: '0 4 * * *', delivery: 'at-least-once', canResume: true })
class CutScheduler extends BaseScheduler<{ ok: boolean }, unknown> {
  override async run(ctx: SchedulerContext<unknown>): Promise<{ ok: boolean }> {
    cuts.push({ trigger: ctx.trigger, payload: ctx.payload, previous: ctx.previous });
    ctx.setProgress({ current: 1, key: 'INV-1' });
    if (!shouldEnd) {
      await once(ctx.signal, 'abort');
    }
    return { ok: true };
  }
}

@Scheduler()
class CutOnceScheduler extends BaseScheduler<{ ok: boolean }> {
  override async run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
    await once(ctx.signal, 'abort');
    return { ok: true };
  }
}

/** A store in memory the tests take as shared by the pods. */
const sharedStore = (): SchedulerStore => {
  const memory = memorySchedulerStore();
  return {
    name: 'shared-memory',
    isShared: true,
    open: () => memory.open(),
    claim: (r, o) => memory.claim(r, o),
    update: (r) => memory.update(r),
    findRun: (id) => memory.findRun(id),
    listRuns: (job, page) => memory.listRuns(job, page),
    findControl: (job) => memory.findControl(job),
    setControl: (job, control) => memory.setControl(job, control),
    claimChange: (claim) => memory.claimChange?.(claim) ?? Promise.resolve(true),
    lastScheduled: (job) => memory.lastScheduled?.(job) ?? Promise.resolve(undefined),
    purge: (before) => memory.purge(before),
  };
};

/** A run of a pod that died long ago. */
/**
 * When the dead runs started: a day ago, within the 30 days the scheduler keeps runs, so the purge
 * of a start never removes them before the takeover reads them (a fixed date ages out).
 */
const DEAD_AT = new Date(
  Math.floor(Date.now() / 86_400_000) * 86_400_000 - 86_400_000 + 4 * 3_600_000,
);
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

describe('at least once and resuming', () => {
  afterEach(() => {
    seen.length = 0;
    dryRuns.length = 0;
    cuts.length = 0;
    shouldEnd = false;
    shouldFail = false;
  });

  test('[scheduler-t128] at least once needs a store the pods share', async () => {
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [TakeoverScheduler] });
    await assert.rejects(
      scheduler.start(),
      testMatch.error({
        code: 'leyyo.scheduler.at-least-once-without-store',
      }),
    );
  });

  test('[scheduler-t129] a run of a dead pod is taken over and goes on from its progress', async () => {
    const store = sharedStore();
    await store.update(deadRun('TakeoverScheduler', 'dead-1'));
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 20 }).attach();
    scheduler.mount({ jobs: [TakeoverScheduler] });
    await scheduler.start();
    await testTool.settle(150);
    assert.equal((await store.findRun('dead-1'))?.status, 'taken-over');
    const { items } = await scheduler.history(TakeoverScheduler);
    const takeover = items.filter((r) => r.trigger === 'takeover');
    // One takeover, however many beats saw the dead run.
    testMatch.same(
      takeover.map((r) => r.status),
      ['success'],
    );
    testMatch.same(seen, [
      {
        trigger: 'takeover',
        previous: {
          runId: 'dead-1',
          status: 'taken-over',
          startedAt: DEAD_AT,
          progress: { current: 5, key: 'INV-5' },
        },
      },
    ]);
  });

  test('[scheduler-t393] a takeover whose claim got through without an answer closes the dead run, and is taken over itself', async () => {
    vi.useFakeTimers({
      toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'Date'],
    });
    onTestFinished(() => {
      vi.useRealTimers();
      logger.$testReset();
    });
    const memory = sharedStore();
    const lines = logger.$testCapture();
    let claims = 0;
    const store: SchedulerStore = {
      ...memory,
      claim: async (record, options) => {
        const outcome = await memory.claim(record, options);
        return ++claims === 1 ? new Promise<never>(() => undefined) : outcome;
      },
    };
    await store.update(deadRun('TakeoverScheduler', 'dead-7'));
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [TakeoverScheduler] });
    await scheduler.start();
    await vi.advanceTimersByTimeAsync(60_000);
    const { items } = await scheduler.history(TakeoverScheduler);
    const statuses = items.map((r) => `${r.trigger} ${r.status}`).sort();
    assert.deepEqual(statuses, ['schedule taken-over', 'takeover success', 'takeover taken-over']);
    assert.equal(seen.length, 1);
    // The beats after it leave the closed runs alone.
    const claimed = claims;
    await vi.advanceTimersByTimeAsync(30_000);
    assert.equal(claims, claimed);
    const closed = lines.filter((l) => l.message.startsWith('run of a dead pod taken over'));
    assert.equal(closed.length, 2);
  });

  test('[scheduler-t222] a takeover skipped for a disabled job closes the dead run as abandoned', async () => {
    const store = sharedStore();
    await store.update(deadRun('TakeoverScheduler', 'dead-3'));
    const at = new Date('2026-11-02T00:00:00Z');
    await store.setControl('TakeoverScheduler', { disabled: { at, reason: 'broken' } });
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 20 }).attach();
    scheduler.mount({ jobs: [TakeoverScheduler] });
    await scheduler.start();
    await testTool.settle(150);
    const dead = await store.findRun('dead-3');
    // Never left running for good: its takeover id holds a skipped record now.
    assert.equal(dead?.status, 'abandoned');
    assert.equal(dead.skipReason, 'disabled');
    assert.ok(dead.finishedAt !== undefined);
    const { items } = await scheduler.history(TakeoverScheduler);
    testMatch.same(
      items.filter((r) => r.trigger === 'takeover').map((r) => [r.status, r.skipReason]),
      [['skipped', 'disabled']],
    );
    testMatch.same(seen, []);
  });

  test('[scheduler-t397] the takeover of a dead dry run is a dry run too', async () => {
    const store = sharedStore();
    await store.update({ ...deadRun('DryTakeoverScheduler', 'dead-dry'), isDryRun: true });
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 20 }).attach();
    scheduler.mount({ jobs: [DryTakeoverScheduler] });
    await scheduler.start();
    await testTool.until(() => dryRuns.length > 0);
    // Not for real: the run it takes over changed nothing either.
    assert.deepEqual(dryRuns, [true]);
    const { items } = await scheduler.history(DryTakeoverScheduler);
    assert.equal(items.find((r) => r.trigger === 'takeover')?.isDryRun, true);
  });

  test('[scheduler-t398] an at-least-once run a shutdown cut short runs again on another pod, once, and goes on from its progress', async () => {
    const store = sharedStore();
    const startPod = async (): Promise<void> => {
      schedulerTesting.reset();
      schedulers.attach('main', store);
      ManualSchedulerProvider.create()
        .scheduler({ heartbeatMs: 20, shutdownWaitMs: 1_000 })
        .attach();
      scheduler.mount({ jobs: [CutScheduler] });
      await scheduler.start();
    };
    await startPod();
    const run = scheduler.trigger(CutScheduler, { payload: { day: '2026-12-25' } });
    await testTool.until(() => cuts.length === 1);
    await scheduler.drain();
    const cut = await run.finished;
    assert.equal(cut.status, 'interrupted');
    shouldEnd = true;
    await startPod();
    await testTool.until(() => cuts.length === 2);
    await testTool.settle(150);
    testMatch.same(cuts, [
      { trigger: 'manual', payload: { day: '2026-12-25' }, previous: undefined },
      {
        trigger: 'takeover',
        payload: { day: '2026-12-25' },
        previous: {
          runId: cut.runId,
          status: 'interrupted',
          startedAt: cut.startedAt,
          progress: { current: 1, key: 'INV-1' },
        },
      },
    ]);
    const { items } = await scheduler.history(CutScheduler);
    // The history keeps how the first run ended.
    assert.deepEqual(items.map((r) => `${r.trigger} ${r.status}`).sort(), [
      'manual interrupted',
      'takeover success',
    ]);
  });

  test('[scheduler-t402] a run that said its work is done keeps its end when a shutdown cuts it, and never runs again', async () => {
    const store = sharedStore();
    const seen: string[] = [];
    @Scheduler({ delivery: 'at-least-once', onError: 'continue' })
    @Fqn('velo.sales.DoneScheduler')
    class DoneScheduler extends BaseScheduler<{ ok: boolean }, { how: string }> {
      override async run(ctx: SchedulerContext<{ how: string }>): Promise<{ ok: boolean }> {
        const how = ctx.payload?.how ?? '';
        seen.push(`${ctx.trigger} ${how}`);
        if (how === 'partial') {
          ctx.addError(new ConflictError('one item'));
        }
        ctx.markDone();
        await new Promise<void>((resolve) => {
          if (how !== 'hangs') {
            ctx.signal.addEventListener('abort', () => {
              resolve();
            });
          }
        });
        if (how === 'throws') {
          throw new ConflictError('the clean-up was cut');
        }
        return { ok: true };
      }
    }
    const statuses: string[] = [];
    for (const how of ['returns', 'partial', 'throws', 'hangs']) {
      schedulerTesting.reset();
      schedulers.attach('main', store);
      ManualSchedulerProvider.create().scheduler({ heartbeatMs: 20, shutdownWaitMs: 60 }).attach();
      scheduler.mount({ jobs: [DoneScheduler] });
      await scheduler.start();
      const run = scheduler.trigger(DoneScheduler, { payload: { how } });
      await testTool.until(() => seen.some((s) => s.endsWith(how)));
      await scheduler.drain();
      // The job that hangs never ends; its record does.
      const ended = (await store.listRuns('velo.sales.DoneScheduler', { limit: 9, offset: 0 }))
        .items;
      statuses.push(`${how} ${ended.find((r) => r.runId === run.runId)?.status ?? ''}`);
    }
    schedulerTesting.reset();
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 20 }).attach();
    scheduler.mount({ jobs: [DoneScheduler] });
    await scheduler.start();
    await testTool.settle(150);
    testMatch.same(statuses, [
      'returns success',
      'partial partial',
      'throws failed',
      'hangs success',
    ]);
    assert.ok(!seen.some((s) => s.startsWith('takeover')), seen.join());
  });

  test('[scheduler-t399] a cut run waits a lease before it runs again: its pod may still be working', async () => {
    const store = sharedStore();
    const endedAt = new Date();
    await store.update({
      ...deadRun('CutScheduler', 'cut-now'),
      status: 'interrupted',
      startedAt: endedAt,
      heartbeatAt: endedAt,
      finishedAt: endedAt,
      shouldRunAgain: true,
    });
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 100 }).attach();
    scheduler.mount({ jobs: [CutScheduler] });
    shouldEnd = true;
    await scheduler.start();
    await testTool.until(() => cuts.length === 1);
    assert.ok(Date.now() - endedAt.getTime() >= 300);
  });

  test('[scheduler-t400] a cut run without the mark is left alone: at most once, or of a version before', async () => {
    const store = sharedStore();
    const finishedAt = new Date(DEAD_AT.getTime() + 5_000);
    await store.update({
      ...deadRun('CutScheduler', 'cut-before'),
      status: 'interrupted',
      finishedAt,
    });
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 20, shutdownWaitMs: 1_000 }).attach();
    scheduler.mount({ jobs: [CutScheduler, CutOnceScheduler] });
    await scheduler.start();
    const running = scheduler.trigger(CutOnceScheduler);
    await testTool.settle(150);
    await scheduler.drain();
    const record = await running.finished;
    assert.equal(record.status, 'interrupted');
    assert.equal(record.shouldRunAgain, undefined);
    assert.deepEqual(cuts, []);
  });

  test('[scheduler-t401] a cut run of a paused job is asked for once: its takeover is recorded skipped', async () => {
    const memory = sharedStore();
    let claims = 0;
    const store: SchedulerStore = {
      ...memory,
      claim: (record, options) => {
        claims++;
        return memory.claim(record, options);
      },
    };
    await store.update({
      ...deadRun('CutScheduler', 'cut-paused'),
      status: 'interrupted',
      finishedAt: new Date(DEAD_AT.getTime() + 5_000),
      shouldRunAgain: true,
    });
    await store.setControl('CutScheduler', {
      pause: { at: DEAD_AT, reason: 'a release' },
    });
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 20 }).attach();
    scheduler.mount({ jobs: [CutScheduler] });
    await scheduler.start();
    await testTool.settle(200);
    const { items } = await scheduler.history(CutScheduler);
    assert.deepEqual(items.map((r) => `${r.trigger} ${r.status}`).sort(), [
      'schedule interrupted',
      'takeover skipped',
    ]);
    assert.equal(claims, 0);
    assert.deepEqual(cuts, []);
  });

  test('[scheduler-t223] the control is written by compare-and-set when the store has it', async () => {
    const memory = memorySchedulerStore();
    const at = new Date('2026-11-02T00:00:00Z');
    let replaced = 0;
    let isFirst = true;
    const store: SchedulerStore = {
      ...sharedStore(),
      findControl: (job) => memory.findControl(job),
      setControl: (job, control) => {
        replaced++;
        return memory.setControl(job, control);
      },
      changeControl: async (job, change) => {
        if (isFirst) {
          isFirst = false;
          // Another pod stops the job between this pod's read and its write.
          await memory.setControl(job, { stopped: { at } });
        }
        return memory.changeControl?.(job, change) ?? Promise.resolve({});
      },
    };
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [OnceScheduler] });
    await scheduler.start();
    await scheduler.commands.disable('OnceScheduler', { reason: 'broken', by: 'ops' });
    const control = await memory.findControl('OnceScheduler');
    // The stop written between stays; only the injected write replaced the control.
    assert.ok(control?.stopped !== undefined);
    assert.equal(control.disabled?.reason, 'broken');
    assert.equal(replaced, 0);
  });

  test('[scheduler-t130] at most once (the default) never runs a dead run again: it is closed abandoned, and gives no previous run', async () => {
    const store = sharedStore();
    await store.update(deadRun('OnceScheduler', 'dead-2'));
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 20 }).attach();
    scheduler.mount({ jobs: [OnceScheduler] });
    await scheduler.start();
    await testTool.settle(150);
    assert.equal((await store.findRun('dead-2'))?.status, 'abandoned');
    testMatch.same(seen, []);
    await scheduler.trigger(OnceScheduler).finished;
    testMatch.same(seen, [{ trigger: 'manual', previous: undefined }]);
  });

  test('[scheduler-t320] at most once: the next pod closes a dead run abandoned once, with a warning naming the job, the run, its pod and the end of its lease', async () => {
    onTestFinished(() => {
      logger.$testReset();
    });
    const lines = logger.$testCapture();
    // A store without `abandon`: the scheduler reads the run again and writes it.
    const store = sharedStore();
    assert.equal('abandon' in store, false);
    await store.update(deadRun('OnceScheduler', 'dead-4'));
    const finished: RunRecord[] = [];
    scheduler.hook({
      finished: (record) => {
        finished.push(record);
      },
    });
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 20 }).attach();
    scheduler.mount({ jobs: [OnceScheduler] });
    await scheduler.start();
    await testTool.settle(200);
    const dead = await store.findRun('dead-4');
    assert.equal(dead?.status, 'abandoned');
    assert.equal(dead.skipReason, undefined);
    assert.ok(dead.finishedAt !== undefined);
    assert.equal(dead.durationMs, dead.finishedAt.getTime() - DEAD_AT.getTime());
    // Never run again, logged and told once, however many beats saw it.
    testMatch.same(seen, []);
    const warnings = lines.filter(
      (l) => l.message === 'run of a dead pod abandoned, its lease ran out',
    );
    assert.equal(warnings.length, 1);
    testMatch.same(warnings[0]?.level, 'warn');
    testMatch.same(warnings[0]?.fields, {
      job: 'OnceScheduler',
      runId: 'dead-4',
      pod: 'gone',
      // Its last heartbeat and three beats of 20 ms.
      leaseEndedAt: new Date(DEAD_AT.getTime() + 5_060).toISOString(),
      scheduledAt: DEAD_AT.toISOString(),
    });
    testMatch.like(
      finished.filter((r) => r.runId === 'dead-4'),
      [{ status: 'abandoned', pod: 'gone' }],
    );
  });

  test('[scheduler-t321] at most once on the memory store: a dead run is closed also after the next run ended success; a fresh run of another pod stays running', async () => {
    const store = memorySchedulerStore();
    await store.update(deadRun('OnceScheduler', 'dead-5'));
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 50 }).attach();
    scheduler.mount({ jobs: [OnceScheduler] });
    assert.equal((await scheduler.trigger(OnceScheduler).finished).status, 'success');
    // Another pod's run with a fresh heartbeat: alive, not this pod's to close.
    const now = new Date();
    await store.update({
      ...deadRun('OnceScheduler', 'alive-1'),
      startedAt: now,
      heartbeatAt: new Date(now.getTime() + 60_000),
    });
    // The job is disabled by now: its dead run is closed anyway, it is never run again.
    await scheduler.disable(OnceScheduler, { reason: 'broken' });
    await scheduler.start();
    await testTool.until(async () => (await store.findRun('dead-5'))?.status === 'abandoned');
    assert.equal((await store.findRun('alive-1'))?.status, 'running');
    testMatch.same(
      seen.map((s) => s.trigger),
      ['manual'],
    );
  });

  test('[scheduler-t386] a store that never answers a look for dead runs ends only that look: the next one closes them', async () => {
    vi.useFakeTimers({
      toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'Date'],
    });
    onTestFinished(() => {
      vi.useRealTimers();
    });
    const store = memorySchedulerStore();
    await store.update(deadRun('OnceScheduler', 'dead-6'));
    const list = store.listRuns.bind(store);
    let looks = 0;
    store.listRuns = (job, page) =>
      ++looks === 1 ? new Promise(() => undefined) : list(job, page);
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [OnceScheduler] });
    await scheduler.start();
    await vi.advanceTimersByTimeAsync(25_000);
    assert.ok(looks > 1);
    assert.equal((await store.findRun('dead-6'))?.status, 'abandoned');
  });

  test('[scheduler-t389] a run that waited for a place starts when it gets it: it is not dead at its birth, and the wait is not its duration', async () => {
    const store = memorySchedulerStore();
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 50, maxConcurrency: 1 }).attach();
    scheduler.mount({ jobs: [LongScheduler, OnceScheduler] });
    const holder = scheduler.trigger(LongScheduler);
    await testTool.until(async () => (await store.findRun(holder.runId)) !== undefined);
    const waiting = scheduler.trigger(OnceScheduler);
    // Longer than the three beats after which another pod takes a run for dead.
    await testTool.settle(300);
    const claimed: number[] = [];
    const claim = store.claim.bind(store);
    store.claim = (run, options) => {
      claimed.push(Date.now() - (run.heartbeatAt ?? run.startedAt).getTime());
      return claim(run, options);
    };
    release();
    const record = await waiting.finished;
    assert.equal(record.status, 'success');
    assert.ok((claimed[0] ?? Infinity) < 100, `age of the claim: ${String(claimed[0])}`);
    assert.ok((record.durationMs ?? Infinity) < 100);
    await holder.finished;
  });

  test('[scheduler-t387] a claim that never answers skips its run and frees its place', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval'] });
    onTestFinished(() => {
      vi.useRealTimers();
    });
    const store = memorySchedulerStore();
    const claim = store.claim.bind(store);
    let claims = 0;
    store.claim = (run, options) =>
      ++claims === 1 ? new Promise(() => undefined) : claim(run, options);
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000, maxConcurrency: 1 }).attach();
    scheduler.mount({ jobs: [OnceScheduler] });
    const first = scheduler.trigger(OnceScheduler).finished;
    const second = scheduler.trigger(OnceScheduler).finished;
    await vi.advanceTimersByTimeAsync(16_000);
    const pending = Promise.resolve('pending');
    testMatch.like(await Promise.race([first, pending]), {
      status: 'skipped',
      skipReason: 'store-down',
    });
    testMatch.like(await Promise.race([second, pending]), { status: 'success' });
  });

  test('[scheduler-t403] storeTimeoutMs sets how long a call to the store is waited for', async () => {
    const store = memorySchedulerStore();
    store.claim = () => new Promise(() => undefined);
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ storeTimeoutMs: 30 }).attach();
    scheduler.mount({ jobs: [OnceScheduler] });
    const run = await Promise.race([
      scheduler.trigger(OnceScheduler).finished,
      testTool.settle(1_500).then(() => undefined),
    ]);
    testMatch.like(run, { status: 'skipped', skipReason: 'store-down' });
    assert.throws(() => ManualSchedulerProvider.create().scheduler({ storeTimeoutMs: 0 }).attach());
  });

  test('[scheduler-t322] canResume: the run after a dead run closed abandoned goes on from its progress', async () => {
    const store = sharedStore();
    await store.update({
      ...deadRun('ResumeScheduler', 'dead-6'),
      progress: { current: 7, key: 'INV-7' },
    });
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 20 }).attach();
    scheduler.mount({ jobs: [ResumeScheduler] });
    await scheduler.start();
    await testTool.until(async () => (await store.findRun('dead-6'))?.status === 'abandoned');
    await scheduler.trigger(ResumeScheduler).finished;
    testMatch.same(seen, [
      {
        trigger: 'manual',
        previous: {
          runId: 'dead-6',
          status: 'abandoned',
          startedAt: DEAD_AT,
          progress: { current: 7, key: 'INV-7' },
        },
      },
    ]);
  });

  test('[scheduler-t131] canResume gives the previous run that did not finish; after a finished one, none', async () => {
    shouldFail = true;
    assert.equal((await scheduler.trigger(ResumeScheduler).finished).status, 'failed');
    shouldFail = false;
    await scheduler.trigger(ResumeScheduler).finished;
    await scheduler.trigger(ResumeScheduler).finished;
    testMatch.like(
      seen.map((s) => s.previous),
      [undefined, { status: 'failed', progress: { current: 2, key: 'INV-2' } }, undefined],
    );
  });

  test('[scheduler-t301] a resumable job that writes no key is logged once, not at every run', async () => {
    const lines = logger.$testCapture();
    onTestFinished(() => {
      logger.$testReset();
    });
    ManualSchedulerProvider.create().attach();
    scheduler.mount({ jobs: [KeylessScheduler, ResumeScheduler] });
    await scheduler.trigger(KeylessScheduler).finished;
    await scheduler.trigger(KeylessScheduler).finished;
    await scheduler.trigger(ResumeScheduler).finished;
    testMatch.same(
      lines
        .filter(
          (l) =>
            l.message === 'a resumable job wrote no key; its next run has nowhere to go on from',
        )
        .map((l) => l.fields?.['job']),
      ['KeylessScheduler'],
    );
  });
});

const ran: string[] = [];

@Scheduler({ pattern: '0 6 * * *', misfirePolicy: 'run-once' })
class MissedScheduler extends BaseScheduler {
  override run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
    ran.push(`${ctx.trigger}@${ctx.scheduledAt.toISOString()}`);
    return Promise.resolve({ ok: true });
  }
}

@Scheduler({ pattern: '0 7 * * *', isEnabled: false })
class SwitchedOffScheduler extends BaseScheduler {
  override run(): Promise<{ ok: boolean }> {
    return Promise.resolve({ ok: true });
  }
}

/** A run of the nightly job planned at a time. */
const plannedRun = (runId: string, at: string): RunRecord => ({
  ...deadRun('MissedScheduler', runId),
  scheduledAt: new Date(at),
  startedAt: new Date(at),
  status: 'success',
});

describe('missed times and outside triggers', () => {
  afterEach(() => {
    ran.length = 0;
  });

  test('[scheduler-t132] run-once needs a shared store and a provider that knows the times', async () => {
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [MissedScheduler] });
    await assert.rejects(
      scheduler.start(),
      testMatch.error({
        code: 'leyyo.scheduler.run-once-without-store',
      }),
    );
    schedulerTesting.reset();
    schedulers.attach('main', sharedStore());
    const fake = ManualSchedulerProvider.create().attach();
    (fake as { lastDue?: unknown }).lastDue = undefined;
    scheduler.mount({ jobs: [MissedScheduler] });
    await assert.rejects(
      scheduler.start(),
      testMatch.error({
        code: 'leyyo.scheduler.run-once-not-supported',
      }),
    );
  });

  test('[scheduler-t133] the latest missed time runs once at start, as that time', async () => {
    // Times of the last days: the start removes runs older than 30 days (a fixed date expired).
    const missedAt = daysAgoAt(1, 6);
    const store = sharedStore();
    await store.update(plannedRun('planned-1', daysAgoAt(3, 6).toISOString()));
    schedulers.attach('main', store);
    const fake = ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    fake.missed = missedAt;
    scheduler.mount({ jobs: [MissedScheduler] });
    await scheduler.start();
    await testTool.settle(50);
    testMatch.same(ran, [`misfire@${missedAt.toISOString()}`]);
    // The time sent again by the pattern is the same run: claimed already.
    fake.tick('MissedScheduler', missedAt);
    await testTool.settle(50);
    assert.equal(ran.length, 1);
    const { items } = await scheduler.history(MissedScheduler);
    testMatch.same(
      items.map((r) => `${r.trigger}:${r.status}`),
      ['misfire:success', 'schedule:success'],
    );
  });

  test('[scheduler-t302] without run-once a time missed while no pod ran is skipped at start', async () => {
    seen.length = 0;
    const store = sharedStore();
    await store.update({
      ...plannedRun('planned-2', '2026-11-10T05:00:00Z'),
      job: 'OnceScheduler',
    });
    schedulers.attach('main', store);
    const fake = ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    fake.missed = new Date('2026-11-12T05:00:00Z');
    scheduler.mount({ jobs: [OnceScheduler] });
    await scheduler.start();
    await testTool.settle(50);
    testMatch.same(seen, []);
    testMatch.same(
      (await scheduler.history(OnceScheduler)).items.map((r) => r.runId),
      ['planned-2'],
    );
  });

  test('[scheduler-t134] a job without planned runs has missed nothing', async () => {
    schedulers.attach('main', sharedStore());
    const fake = ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    fake.missed = new Date('2026-11-12T06:00:00Z');
    scheduler.mount({ jobs: [MissedScheduler] });
    await scheduler.start();
    await testTool.settle(50);
    testMatch.same(ran, []);
  });

  test('[scheduler-t135] runDue runs a job as its scheduled run once and gives its record', async () => {
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [MissedScheduler, SwitchedOffScheduler] });
    const at = new Date('2026-11-13T06:00:00.400Z');
    const record = await scheduler.runDue('MissedScheduler', at);
    testMatch.like(record, { status: 'success', trigger: 'schedule' });
    testMatch.same(record?.scheduledAt, new Date('2026-11-13T06:00:00Z'));
    assert.equal(await scheduler.runDue(MissedScheduler, at), undefined);
    testMatch.same(ran, ['schedule@2026-11-13T06:00:00.000Z']);
    testMatch.like(await scheduler.runDue(SwitchedOffScheduler, at), {
      status: 'skipped',
      skipReason: 'disabled',
    });
  });
});

/** A job that never looks at its signal: it returns only when the test lets it. */
let letDeafGo: () => void = () => undefined;

@Scheduler({ timeoutMs: 30 })
class DeafScheduler extends BaseScheduler {
  override async run(): Promise<{ done: boolean }> {
    await new Promise<void>((resolve) => {
      letDeafGo = resolve;
    });
    return { done: true };
  }
}

/** A job that takes a while, so a heartbeat is written while it runs. */
@Scheduler()
class QuickScheduler extends BaseScheduler {
  override async run(): Promise<{ ok: boolean }> {
    await testTool.settle(50);
    return { ok: true };
  }
}

/** A shared store that records its writes and can fail the final ones or slow the heartbeats. */
const watchedStore = (
  options: { failFinal?: number; beatMs?: number } = {},
): SchedulerStore & { writes: string[] } => {
  const store = sharedStore();
  const writes: string[] = [];
  let failFinal = options.failFinal ?? 0;
  return {
    ...store,
    writes,
    update: async (r) => {
      if (r.status === 'running') {
        writes.push('beat:start');
        if (options.beatMs !== undefined) {
          await testTool.settle(options.beatMs);
        }
        await store.update(r);
        writes.push('beat:end');
        return;
      }
      writes.push(`final:${r.status}`);
      if (failFinal > 0) {
        failFinal--;
        throw new ServiceUnavailableError('Store down');
      }
      await store.update(r);
    },
  };
};

describe('closing a run safely', () => {
  afterEach(() => {
    vi.useRealTimers();
    letDeafGo();
    logger.$testReset();
  });

  test('[scheduler-t136] a failed final write is retried while the heartbeat goes on; no takeover', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval'] });
    const store = watchedStore({ failFinal: 2 });
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [CountScheduler] });
    const { runId, finished } = scheduler.trigger(CountScheduler);
    // Tries at 0 s (fails), 2 s (fails), 6 s (written).
    await vi.advanceTimersByTimeAsync(6_000);
    assert.equal((await finished).status, 'success');
    assert.equal((await store.findRun(runId))?.status, 'success');
    const finals = store.writes.filter((w) => w.startsWith('final:'));
    assert.equal(finals.length, 3);
    // The heartbeat kept the record fresh between the tries.
    const first = store.writes.indexOf('final:success');
    assert.ok(store.writes.slice(first).filter((w) => w === 'beat:end').length > 0);
    // Written: the heartbeat stops.
    const count = store.writes.length;
    await vi.advanceTimersByTimeAsync(5_000);
    assert.equal(store.writes.length, count);
  });

  test('[scheduler-t137] after the last try the failure is logged as an error and the heartbeat stops', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval'] });
    const lines = logger.$testCapture();
    const store = watchedStore({ failFinal: 99 });
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [CountScheduler] });
    const { finished } = scheduler.trigger(CountScheduler);
    await vi.advanceTimersByTimeAsync(31_000);
    await finished;
    assert.equal(store.writes.filter((w) => w.startsWith('final:')).length, 5);
    assert.equal(
      lines.filter((l) => l.level === 'error' && l.message === 'run record not written').length,
      1,
    );
    const count = store.writes.length;
    await vi.advanceTimersByTimeAsync(5_000);
    assert.equal(store.writes.length, count);
  });

  test('[scheduler-t138] a job that ignores its signal loses its place after a grace period', async () => {
    const lines = logger.$testCapture();
    const store = watchedStore();
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 20 }).attach();
    scheduler.mount({ jobs: [DeafScheduler] });
    const first = scheduler.trigger(DeafScheduler);
    // The timeout (30 ms), then one beat of grace.
    await testTool.settle(120);
    assert.equal((await store.findRun(first.runId))?.status, 'timeout');
    assert.equal(
      lines.some((l) => l.level === 'error' && l.message.includes('ignored its signal')),
      true,
    );
    // The heartbeat stopped, so the record is not kept fresh and the next run is no overlap.
    const count = store.writes.length;
    await testTool.settle(60);
    assert.equal(store.writes.length, count);
    letDeafGo();
    await first.finished;
    const second = scheduler.trigger(DeafScheduler);
    await testTool.settle(10);
    assert.equal((await store.findRun(second.runId))?.status, 'running');
    letDeafGo();
    await second.finished;
  });

  test('[scheduler-t139] the final write waits for a heartbeat still on its way', async () => {
    // Fake timers: the job ends at 50 ms while the beat of 30 ms is on its way (until 90 ms), and
    // before two beats without a written heartbeat (60 ms) would abort it (1.9.6).
    vi.useFakeTimers({
      toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'Date'],
    });
    const store = watchedStore({ beatMs: 60 });
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 30 }).attach();
    scheduler.mount({ jobs: [QuickScheduler] });
    const { finished } = scheduler.trigger(QuickScheduler);
    await vi.advanceTimersByTimeAsync(500);
    const record = await finished;
    assert.equal(record.status, 'success');
    const final = store.writes.indexOf('final:success');
    const started = store.writes.slice(0, final).filter((w) => w === 'beat:start').length;
    const ended = store.writes.slice(0, final).filter((w) => w === 'beat:end').length;
    assert.ok(started > 0);
    assert.equal(ended, started);
  });

  test.each(['heartbeat', 'final'] as const)(
    '[scheduler-t341] during a drain, run completion is bounded when a %s write never confirms',
    async (blockedPhase) => {
      vi.useFakeTimers({
        toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'Date'],
      });
      const durable = sharedStore();
      const hold = Promise.withResolvers<undefined>();
      let trapped = false;
      const writes: string[] = [];
      const store: SchedulerStore = {
        ...durable,
        update: async (record) => {
          writes.push(record.status);
          const isBeat = record.status === 'running';
          if (!trapped && isBeat === (blockedPhase === 'heartbeat')) {
            trapped = true;
            await hold.promise;
          }
          await durable.update(record);
        },
      };
      schedulers.attach('main', store);
      ManualSchedulerProvider.create().scheduler({ heartbeatMs: 30, closeTimeoutMs: 20 }).attach();
      scheduler.mount({ jobs: [QuickScheduler] });
      const { finished } = scheduler.trigger(QuickScheduler);
      const completion: RunRecord[] = [];
      void finished.then((record) => {
        completion.push(record);
      });
      let draining: Promise<void> | undefined;
      try {
        await vi.advanceTimersByTimeAsync(1_000);
        assert.equal(trapped, true);
        assert.equal(completion.length, 0);
        draining = scheduler.drain();
        await vi.advanceTimersByTimeAsync(31_000);
        assert.equal(completion[0]?.status, 'success');
        const sentBeforeRelease = writes.length;
        hold.resolve(undefined);
        await vi.advanceTimersByTimeAsync(100);
        assert.equal(writes.length, sentBeforeRelease);
      } finally {
        hold.resolve(undefined);
        await vi.advanceTimersByTimeAsync(100);
        await finished;
        await draining;
      }
    },
  );

  test('[scheduler-t346] outside a drain, a final write slower than the drain budget completes and the record is final', async () => {
    vi.useFakeTimers({
      toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'Date'],
    });
    const durable = sharedStore();
    const hold = Promise.withResolvers<undefined>();
    const entered = Promise.withResolvers<undefined>();
    const store: SchedulerStore = {
      ...durable,
      update: async (record) => {
        if (record.status === 'success') {
          entered.resolve(undefined);
          await hold.promise;
        }
        await durable.update(record);
      },
    };
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ closeTimeoutMs: 20 }).attach();
    scheduler.mount({ jobs: [CountScheduler] });
    const run = scheduler.trigger(CountScheduler);
    let isFinished = false;
    void run.finished.then(() => {
      isFinished = true;
    });
    try {
      await vi.advanceTimersByTimeAsync(0);
      await entered.promise;
      // Far past the drain budget of these settings (20 ms and the retries, about 30 s).
      await vi.advanceTimersByTimeAsync(120_000);
      assert.equal(isFinished, false);
      hold.resolve(undefined);
      assert.equal((await run.finished).status, 'success');
      assert.equal((await durable.findRun(run.runId))?.status, 'success');
    } finally {
      hold.resolve(undefined);
      await run.finished;
    }
  });

  test('[scheduler-t342] a stalled history purge neither blocks completion nor starts an overlapping purge', async () => {
    const gate = Promise.withResolvers<number>();
    let now = Date.now();
    const clock = vi.spyOn(Date, 'now').mockImplementation(() => now);
    const purge = vi
      .fn<SchedulerStore['purge']>()
      .mockReturnValueOnce(gate.promise)
      .mockResolvedValue(0);
    const store: SchedulerStore = { ...sharedStore(), purge };
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().attach();
    scheduler.mount({ jobs: [CountScheduler] });
    const first = scheduler.trigger(CountScheduler).finished;
    try {
      // The purge never settles here: the run's result does not wait for it.
      assert.equal((await first).status, 'success');
      assert.equal(purge.mock.calls.length, 1);
      now += 2 * 86_400_000;
      assert.equal((await scheduler.trigger(CountScheduler).finished).status, 'success');
      assert.equal(purge.mock.calls.length, 1);
      gate.resolve(0);
      await gate.promise;
      assert.equal((await scheduler.trigger(CountScheduler).finished).status, 'success');
      assert.equal(purge.mock.calls.length, 2);
    } finally {
      gate.resolve(0);
      await first;
      clock.mockRestore();
    }
  });

  test('[scheduler-t344] drain waits for a final write that began before drain', async () => {
    vi.useFakeTimers({
      toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'Date'],
    });
    const entered = Promise.withResolvers<undefined>();
    const gate = Promise.withResolvers<undefined>();
    const durable = sharedStore();
    const store: SchedulerStore = {
      ...durable,
      update: async (record) => {
        if (record.status === 'success') {
          entered.resolve(undefined);
          await gate.promise;
        }
        await durable.update(record);
      },
    };
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().attach();
    scheduler.mount({ jobs: [CountScheduler] });
    await scheduler.start();
    const run = scheduler.trigger(CountScheduler);
    await vi.advanceTimersByTimeAsync(0);
    await entered.promise;
    let isDrained = false;
    const draining = scheduler.drain().then(() => {
      isDrained = true;
    });
    try {
      // Every timer of the first second fired: only the pending final write holds the drain.
      await vi.advanceTimersByTimeAsync(1_000);
      assert.equal(isDrained, false);
    } finally {
      gate.resolve(undefined);
      await vi.advanceTimersByTimeAsync(100);
      await draining;
      await run.finished;
    }
    assert.equal((await store.findRun(run.runId))?.status, 'success');
  });

  test('[scheduler-t140] a run whose heartbeats the store stops taking is aborted before another pod can take it over; its end is written later', async () => {
    vi.useFakeTimers({
      toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'Date'],
    });
    const lines = logger.$testCapture();
    const base = sharedStore();
    let isDown = false;
    const store: SchedulerStore = {
      ...base,
      update: async (r) => {
        if (isDown) {
          throw new ServiceUnavailableError('Store down');
        }
        await base.update(r);
      },
    };
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [AbortableScheduler] });
    const { runId, finished } = scheduler.trigger(AbortableScheduler);
    await vi.advanceTimersByTimeAsync(10);
    isDown = true;
    // Beat 1 fails; at beat 2 no heartbeat was taken for two beats: one beat before a takeover.
    await vi.advanceTimersByTimeAsync(1_000);
    assert.equal(
      lines.some((l) => l.message.startsWith('run aborted: no heartbeat')),
      false,
    );
    await vi.advanceTimersByTimeAsync(1_000);
    testMatch.like(lines.find((l) => l.message.startsWith('run aborted: no heartbeat'))?.fields, {
      runId,
      fenceMs: 2_000,
    });
    // The store comes back: the retries of the final write record the end.
    isDown = false;
    await vi.advanceTimersByTimeAsync(10_000);
    const record = await finished;
    assert.equal(record.status, 'failed');
    assert.equal(record.error?.name, 'RunLeaseLostError');
    testMatch.like(await store.findRun(runId), { status: 'failed' });
  });

  test('[scheduler-t141] a failure while a run is closed is logged, never unhandled, and the run still ends', async () => {
    const lines = logger.$testCapture();
    vi.spyOn(schedulerMetrics, 'executed').mockImplementation(() => {
      throw new BadRequestError('metrics registry is broken');
    });
    onTestFinished(() => {
      vi.restoreAllMocks();
    });
    ManualSchedulerProvider.create().scheduler({}).attach();
    scheduler.mount({ jobs: [CountScheduler] });
    const record = await scheduler.trigger(CountScheduler).finished;
    assert.equal(record.status, 'success');
    testMatch.like(lines.find((l) => l.message === 'a run could not be closed')?.fields, {
      runId: record.runId,
    });
  });
});

/** A job that ends as soon as its signal is aborted. */
@Scheduler()
class AbortableScheduler extends BaseScheduler {
  override async run(ctx: SchedulerContext): Promise<{ aborted: boolean }> {
    await new Promise<void>((resolve) => {
      ctx.signal.addEventListener('abort', () => {
        resolve();
      });
    });
    return { aborted: ctx.signal.aborted };
  }
}

/** A job that drains the scheduler itself and tells how long the drain kept it. */
@Scheduler()
class SelfDrainingScheduler extends BaseScheduler<{ waitedMs: number; aborted: boolean }> {
  override async run(ctx: SchedulerContext): Promise<{ waitedMs: number; aborted: boolean }> {
    const started = performance.now();
    await scheduler.drain();
    return { waitedMs: performance.now() - started, aborted: ctx.signal.aborted };
  }
}

describe('draining and opening', () => {
  afterEach(() => {
    logger.$testReset();
  });

  test('[scheduler-t142] a drain aborts the runs first; a channel or an extension that never stops is given up', async () => {
    const lines = logger.$testCapture();
    const never = (): Promise<void> => new Promise<void>(() => undefined);
    const transport: HookTransport = {
      send: () => Promise.resolve(),
      request: () => Promise.reject(new ServiceUnavailableError('No answers here')),
      consume: () => Promise.resolve(never),
    };
    scheduler.hook(transport);
    ManualSchedulerProvider.create()
      .scheduler({
        extensions: [{ name: 'stuck-extension', open: () => Promise.resolve(), close: never }],
        closeTimeoutMs: 30,
        shutdownWaitMs: 1_000,
      })
      .attach();
    scheduler.mount({ jobs: [AbortableScheduler] });
    await scheduler.start();
    const { finished } = scheduler.trigger(AbortableScheduler);
    await testTool.settle(20);
    const started = performance.now();
    await scheduler.drain();
    assert.ok(performance.now() - started < 500);
    testMatch.like((await finished).result, { aborted: true });
    testMatch.like(
      lines.find(
        (l) =>
          l.message === 'a close step timed out' && l.fields?.['step'] === 'extension not closed',
      )?.fields,
      {
        extension: 'stuck-extension',
        timeoutMs: 30,
      },
    );
    assert.ok(
      lines.some(
        (l) =>
          l.message === 'a close step timed out' &&
          l.fields?.['step'] === 'a command channel not stopped' &&
          typeof l.fields['channel'] === 'string',
      ),
    );
  });

  test('[scheduler-t143] a failed opening of the store is forgotten; concurrent callers share one try', async () => {
    let opens = 0;
    const store: SchedulerStore = {
      ...sharedStore(),
      open: async () => {
        opens++;
        await testTool.settle(5);
        if (opens === 1) {
          throw new ServiceUnavailableError('Store down');
        }
      },
    };
    // Tried once: the retries of `openRetry` are the subject of 1.10.4.
    schedulers.attach('main', store);
    ManualSchedulerProvider.create()
      .scheduler({ openRetry: { times: 0 } })
      .attach();
    scheduler.mount({ jobs: [CountScheduler] });
    const first = await Promise.allSettled([
      scheduler.history(CountScheduler),
      scheduler.history(CountScheduler),
    ]);
    testMatch.same(
      first.map((r) => r.status),
      ['rejected', 'rejected'],
    );
    assert.equal(opens, 1);
    // The database is back: the next call opens again, and once.
    testMatch.like(await scheduler.history(CountScheduler), { items: [] });
    await scheduler.history(CountScheduler);
    assert.equal(opens, 2);
  });

  test('[scheduler-t144] the drain budget covers the wait for the runs and the final writes', () => {
    ManualSchedulerProvider.create().attach();
    assert.equal(scheduler.drainBudgetMs, 80_000);
    schedulerTesting.reset();
    ManualSchedulerProvider.create()
      .scheduler({ shutdownWaitMs: 5_000, closeTimeoutMs: 8_000 })
      .attach();
    assert.equal(scheduler.drainBudgetMs, 54_000);
  });

  test('[scheduler-t145] a store down for a moment at start is opened again by the retry, with a warning per try', async () => {
    const lines = logger.$testCapture();
    let opens = 0;
    const store: SchedulerStore = {
      ...sharedStore(),
      open: () => {
        opens++;
        return opens <= 2
          ? Promise.reject(new ServiceUnavailableError('Store down'))
          : Promise.resolve();
      },
    };
    schedulers.attach('main', store);
    ManualSchedulerProvider.create()
      .scheduler({ openRetry: { times: 3, delayMs: 1, jitter: 'none' } })
      .attach();
    scheduler.mount({ jobs: [CountScheduler] });
    await scheduler.start();
    assert.equal(opens, 3);
    testMatch.same(
      lines
        .filter((l) => l.message === 'the scheduler store did not open; trying again')
        .map((l) => l.fields?.['attempt']),
      [1, 2],
    );
    assert.equal((await schedulerTesting.run(CountScheduler)).status, 'success');
  });

  test('[scheduler-t146] the tries end with the last error; a drain ends the waits; a bad openRetry is refused', async () => {
    let opens = 0;
    const store: SchedulerStore = {
      ...sharedStore(),
      open: () => {
        opens++;
        return Promise.reject(new ServiceUnavailableError('Store down'));
      },
    };
    schedulers.attach('main', store);
    ManualSchedulerProvider.create()
      .scheduler({ openRetry: { times: 5, delayMs: 60_000, jitter: 'none' } })
      .attach();
    scheduler.mount({ jobs: [CountScheduler] });
    const starting = scheduler.start();
    await testTool.settle(20);
    const started = performance.now();
    await scheduler.drain();
    await assert.rejects(starting, ServiceUnavailableError);
    assert.ok(performance.now() - started < 1_000);
    assert.equal(opens, 1);
    schedulerTesting.reset();
    assert.throws(
      () =>
        ManualSchedulerProvider.create()
          .scheduler({ openRetry: { times: -1 } })
          .attach(),
      testMatch.error({ code: 'leyyo.util.retry.invalid-options' }),
    );
  });
  test('[scheduler-t305] a developer error of the store at start is never tried again', async () => {
    let opens = 0;
    const store: SchedulerStore = {
      ...sharedStore(),
      open: () => {
        opens++;
        return Promise.reject(new DeveloperError('leyyo.test.store-setup', 'Collections missing'));
      },
    };
    schedulers.attach('main', store);
    ManualSchedulerProvider.create()
      .scheduler({ openRetry: { times: 5, delayMs: 1, jitter: 'none' } })
      .attach();
    scheduler.mount({ jobs: [CountScheduler] });
    await assert.rejects(scheduler.start(), testMatch.error({ code: 'leyyo.test.store-setup' }));
    assert.equal(opens, 1);
  });
  test('[scheduler-t147] SCHEDULER_* sets what the code leaves out; the code wins; TZ of CommonConfig times the jobs', () => {
    config.load({
      sources: [
        testTool.source({
          SCHEDULER_SHUTDOWN_WAIT_MS: '7000',
          SCHEDULER_CLOSE_TIMEOUT_MS: '3000',
          TZ: 'Europe/Istanbul',
        }),
      ],
    });
    try {
      testMatch.like(config.get(SchedulerConfig), {
        shutdownWaitMs: 7_000,
        closeTimeoutMs: 3_000,
        heartbeatMs: 10_000,
        maxConcurrency: undefined,
      });
      ManualSchedulerProvider.create().attach();
      assert.equal(scheduler.drainBudgetMs, 43_000);
      schedulerTesting.reset();
      ManualSchedulerProvider.create().scheduler({ shutdownWaitMs: 1_000 }).attach();
      assert.equal(scheduler.drainBudgetMs, 39_000);
      @Scheduler({ pattern: '0 4 * * *' })
      class ZonedScheduler extends BaseScheduler<{ counted: number }> {
        override run(): Promise<{ counted: number }> {
          return Promise.resolve({ counted: 0 });
        }
      }
      const lines = logger.$testCapture();
      scheduler.mount({ jobs: [ZonedScheduler] });
      testMatch.like(lines.find((l) => l.message === 'jobs')?.fields, {
        jobs: [{ job: 'ZonedScheduler', timezone: 'Europe/Istanbul' }],
      });
      config.$testReset();
      assert.throws(() => {
        config.load({ sources: [testTool.source({ SCHEDULER_HEARTBEAT_MS: '0' })] });
      }, ConfigLoadError);
    } finally {
      config.$testReset();
    }
  });

  test('[scheduler-t148] a transport that does not answer holds the start once; a late channel takes commands; one after the drain is stopped', async () => {
    const lines = logger.$testCapture();
    const pending: (() => void)[] = [];
    const handlers = new Map<string, (data: unknown) => Promise<void>>();
    const stopped: string[] = [];
    const transport: HookTransport = {
      send: () => Promise.resolve(),
      request: () => Promise.reject(new ServiceUnavailableError('No answers here')),
      consume: (channel, handler) =>
        new Promise((resolve) => {
          pending.push(() => {
            handlers.set(channel, handler);
            resolve(() => {
              stopped.push(channel);
              return Promise.resolve();
            });
          });
        }),
    };
    scheduler.hook(transport);
    ManualSchedulerProvider.create().scheduler({ openTimeoutMs: 40 }).attach();
    scheduler.mount({ jobs: [CountScheduler] });
    const started = performance.now();
    await scheduler.start();
    // Every channel is waited for at once: one timeout, not one per channel.
    assert.ok(performance.now() - started < 400);
    const channels = Object.values(SCHEDULER_COMMAND_CHANNELS);
    const timedOut = lines.filter(
      (l) =>
        l.message === 'a command channel not consumed: timed out; the scheduler goes on without it',
    );
    assert.equal(timedOut.length, channels.length);
    testMatch.like(timedOut[0]?.fields, { timeoutMs: 40 });
    assert.equal((await schedulerTesting.run(CountScheduler)).status, 'success');
    // The transport answers late for the first channel: it takes commands from then on.
    pending[0]?.();
    await testTool.settle(5);
    assert.ok(lines.some((l) => l.message === 'a command channel consumed late'));
    assert.equal(handlers.size, 1);
    await scheduler.drain();
    assert.equal(stopped.length, 1);
    // The others answer after the drain: each is stopped at once, none is left consumed.
    for (const resolve of pending.slice(1)) {
      resolve();
    }
    await testTool.settle(5);
    assert.equal(stopped.length, channels.length);
    testMatch.same([...stopped].sort(), [...channels].sort());
  });

  test('[scheduler-t149] an extension that does not open in time is left opening; it works when it opens and the drain closes it', async () => {
    const lines = logger.$testCapture();
    let opened: () => void = () => undefined;
    const events: string[] = [];
    const slow = {
      name: 'slow-extension',
      open: () =>
        new Promise<void>((resolve) => {
          events.push('open');
          opened = resolve;
        }),
      close: () => {
        events.push('close');
        return Promise.resolve();
      },
    };
    ManualSchedulerProvider.create()
      .scheduler({ extensions: [slow], openTimeoutMs: 30 })
      .attach();
    scheduler.mount({ jobs: [CountScheduler] });
    await scheduler.start();
    testMatch.like(
      lines.find(
        (l) =>
          l.message ===
          'extension not opened: timed out; the scheduler goes on without waiting for it',
      )?.fields,
      { extension: 'slow-extension', timeoutMs: 30 },
    );
    // Runs do not wait for it, and it is not opened twice.
    assert.equal((await schedulerTesting.run(CountScheduler)).status, 'success');
    opened();
    await testTool.settle(5);
    assert.ok(lines.some((l) => l.message === 'extension opened late'));
    await scheduler.drain();
    testMatch.same(events, ['open', 'close']);
  });

  test('[scheduler-t150] an extension that opens after the drain is closed then; one that fails in time fails the start', async () => {
    let opened: () => void = () => undefined;
    const events: string[] = [];
    ManualSchedulerProvider.create()
      .scheduler({
        extensions: [
          {
            name: 'late-extension',
            open: () =>
              new Promise<void>((resolve) => {
                opened = resolve;
              }),
            close: () => {
              events.push('close');
              return Promise.resolve();
            },
          },
        ],
        openTimeoutMs: 20,
        closeTimeoutMs: 20,
      })
      .attach();
    scheduler.mount({ jobs: [CountScheduler] });
    await scheduler.start();
    await scheduler.drain();
    testMatch.same(events, []);
    opened();
    await testTool.settle(5);
    testMatch.same(events, ['close']);
    schedulerTesting.reset();
    ManualSchedulerProvider.create()
      .scheduler({
        extensions: [
          {
            name: 'broken-extension',
            open: () => Promise.reject(new ServiceUnavailableError('Broker down')),
          },
        ],
      })
      .attach();
    scheduler.mount({ jobs: [CountScheduler] });
    await assert.rejects(scheduler.start(), ServiceUnavailableError);
  });

  test('[scheduler-t151] openTimeoutMs 0 waits without a limit; SCHEDULER_OPEN_TIMEOUT_MS sets it; a bad value is refused', async () => {
    const lines = logger.$testCapture();
    ManualSchedulerProvider.create()
      .scheduler({
        extensions: [
          {
            name: 'patient-extension',
            open: () => testTool.settle(30),
          },
        ],
        openTimeoutMs: 0,
      })
      .attach();
    scheduler.mount({ jobs: [CountScheduler] });
    await scheduler.start();
    assert.ok(!lines.some((l) => l.message.startsWith('extension not opened')));
    schedulerTesting.reset();
    assert.throws(
      () => ManualSchedulerProvider.create().scheduler({ openTimeoutMs: -1 }).attach(),
      testMatch.error({ code: 'leyyo.scheduler.invalid-options' }),
    );
    try {
      config.load({ sources: [testTool.source({ SCHEDULER_OPEN_TIMEOUT_MS: '0' })] });
      testMatch.like(config.get(SchedulerConfig), { openTimeoutMs: 0, closeTimeoutMs: 10_000 });
      config.$testReset();
      config.load({ sources: [testTool.source({})] });
      testMatch.like(config.get(SchedulerConfig), { openTimeoutMs: 30_000 });
      config.$testReset();
      assert.throws(() => {
        config.load({ sources: [testTool.source({ SCHEDULER_OPEN_TIMEOUT_MS: '-5' })] });
      }, ConfigLoadError);
    } finally {
      config.$testReset();
    }
  });

  test('[scheduler-t152] after a failed opening a slow extension is taken over, never opened twice nor closed by a late close', async () => {
    const lines = logger.$testCapture();
    const events: string[] = [];
    let opened: () => void = () => undefined;
    let bTries = 0;
    const slow = {
      name: 'slow-extension',
      open: () =>
        new Promise<void>((resolve) => {
          events.push('slow open');
          opened = resolve;
        }),
      close: () => {
        events.push('slow close');
        return Promise.resolve();
      },
    };
    const flaky = {
      name: 'flaky-extension',
      open: () => {
        bTries++;
        return bTries === 1
          ? Promise.reject(new ServiceUnavailableError('Broker down'))
          : Promise.resolve();
      },
    };
    ManualSchedulerProvider.create()
      .scheduler({ extensions: [slow, flaky], openTimeoutMs: 20, closeTimeoutMs: 20 })
      .attach();
    scheduler.mount({ jobs: [CountScheduler] });
    await assert.rejects(scheduler.start(), ServiceUnavailableError);
    await scheduler.start();
    // The first opening of the slow extension is taken over: one open, no close.
    opened();
    await testTool.settle(5);
    testMatch.same(events, ['slow open']);
    assert.ok(lines.some((l) => l.message === 'extension opened late'));
    await scheduler.drain();
    testMatch.same(events, ['slow open', 'slow close']);
  });

  test('[scheduler-t153] an extension whose close after a failed opening has not ended is not opened again', async () => {
    const lines = logger.$testCapture();
    const events: string[] = [];
    let closed: () => void = () => undefined;
    let bTries = 0;
    ManualSchedulerProvider.create()
      .scheduler({
        extensions: [
          {
            name: 'slow-closing',
            open: () => {
              events.push('open');
              return Promise.resolve();
            },
            close: () =>
              new Promise<void>((resolve) => {
                events.push('close');
                closed = resolve;
              }),
          },
          {
            name: 'flaky-extension',
            open: () => {
              bTries++;
              return bTries === 1
                ? Promise.reject(new ServiceUnavailableError('Broker down'))
                : Promise.resolve();
            },
          },
        ],
        openTimeoutMs: 20,
        closeTimeoutMs: 20,
      })
      .attach();
    scheduler.mount({ jobs: [CountScheduler] });
    await assert.rejects(scheduler.start(), ServiceUnavailableError);
    await scheduler.start();
    testMatch.same(events, ['open', 'close']);
    testMatch.like(
      lines.find((l) => l.message === 'extension not opened: its last close has not ended')?.fields,
      { extension: 'slow-closing', timeoutMs: 20 },
    );
    closed();
    await scheduler.drain();
    testMatch.same(events, ['open', 'close']);
  });

  test('[scheduler-t154] a job that drains the scheduler does not wait for itself; the drain ends once it returns', async () => {
    ManualSchedulerProvider.create().scheduler({ shutdownWaitMs: 5_000 }).attach();
    scheduler.mount({ jobs: [SelfDrainingScheduler] });
    await scheduler.start();
    const started = performance.now();
    const { finished } = scheduler.trigger(SelfDrainingScheduler);
    const record = await finished;
    assert.ok(performance.now() - started < 1_000);
    testMatch.like(record.result, { aborted: true });
    assert.ok((record.result?.['waitedMs'] as number) < 1_000);
    assert.throws(() => scheduler.trigger(SelfDrainingScheduler), ServiceUnavailableError);
  });
});

describe('jobs of the application', () => {
  test('[scheduler-t328] startup rollback stops timing, command subscriptions and extensions', async () => {
    const open = vi.fn(() => Promise.resolve());
    const close = vi.fn(() => Promise.resolve());
    const unsubscribe = vi.fn(() => Promise.resolve());
    const consume = vi.fn(() => Promise.resolve(unsubscribe));
    scheduler.hook({
      send: () => Promise.resolve(),
      request: () => Promise.reject(new ServiceUnavailableError('No answers here')),
      consume,
    });
    const timing = ManualSchedulerProvider.create()
      .scheduler({ extensions: [{ name: 'probe', open, close }] })
      .attach();
    let didServe = false;

    // A serve hook after the scheduler's fails: the scheduler started and is rolled back.
    @Injectable()
    class Refused {
      @OnServe({ after: [SchedulerHost] })
      check(): void {
        assert.equal(timing.isStarted, true);
        assert.equal(open.mock.calls.length, 1);
        didServe = true;
        throw new Error('injected serve failure');
      }
    }

    const lifecycle = testTool.lifecycle([SchedulerHost, CountScheduler, Refused]);
    await assert.rejects(lifecycle.start());
    assert.equal(didServe, true);
    assert.equal(timing.isStarted, false);
    assert.equal(close.mock.calls.length, 1);
    assert.equal(consume.mock.calls.length, Object.keys(SCHEDULER_COMMAND_CHANNELS).length);
    assert.equal(unsubscribe.mock.calls.length, consume.mock.calls.length);
    assert.ok(!scheduledRounds.names.includes('leyyo.scheduler'));
  });

  test('[scheduler-t353] a start that fails its checks never starts timing: the scheduler starts in @OnServe', async () => {
    const open = vi.fn(() => Promise.resolve());
    const timing = ManualSchedulerProvider.create()
      .scheduler({ extensions: [{ name: 'probe', open, close: () => Promise.resolve() }] })
      .attach();
    let didVerify = false;

    @Injectable()
    class Refused {
      @OnVerify()
      check(): void {
        assert.equal(timing.isStarted, false);
        didVerify = true;
        throw new Error('injected verify failure');
      }
    }

    await assert.rejects(testTool.lifecycle([SchedulerHost, CountScheduler, Refused]).start());
    assert.equal(didVerify, true);
    assert.equal(timing.isStarted, false);
    assert.equal(open.mock.calls.length, 0);
  });

  test('[scheduler-t278] the lifecycle mounts only the jobs of its application, from its container', async () => {
    // The other jobs of this file are defined in the process but not in the application; some of
    // them (a bad pattern, a bad time zone) would fail the mount.
    const lifecycle = testTool.lifecycle([SchedulerHost, CountScheduler]);
    onTestFinished(async () => {
      await lifecycle.stop();
    });
    await lifecycle.start();
    testMatch.same(scheduler.jobs, ['CountScheduler']);
  });

  test('[scheduler-t280] a job list given by hand mounts an overridden job once, as its overrider', async () => {
    let runs: string[] = [];
    @Scheduler({ pattern: '0 4 * * *' })
    class ReportScheduler extends BaseScheduler {
      @Overridable()
      override run(): Promise<{ by: string }> {
        runs.push('library');
        return Promise.resolve({ by: 'library' });
      }
    }
    @Overrider(ReportScheduler)
    class MyReportScheduler extends ReportScheduler {
      override run(): Promise<{ by: string }> {
        runs.push('application');
        return Promise.resolve({ by: 'application' });
      }
    }
    ManualSchedulerProvider.create().attach();
    // Either order: the overrider listed before or after its target.
    for (const jobs of [
      [ReportScheduler, MyReportScheduler],
      [MyReportScheduler, ReportScheduler],
    ]) {
      scheduler.$testReset();
      runs = [];
      scheduler.mount({ jobs });
      testMatch.same(scheduler.jobs, ['ReportScheduler']);
      const record = await schedulerTesting.run(ReportScheduler);
      testMatch.same(record.result, { by: 'application' });
      assert.equal(record.job, 'ReportScheduler');
      testMatch.same(runs, ['application']);
    }
  });

  test('[scheduler-t281] a job asked for before the mount, by its target or its overrider, is one job run as the overrider', async () => {
    const runs: string[] = [];
    @Scheduler()
    class ExportScheduler extends BaseScheduler {
      @Overridable()
      override run(): Promise<{ by: string }> {
        runs.push('library');
        return Promise.resolve({ by: 'library' });
      }
    }
    @Overrider(ExportScheduler)
    class MyExportScheduler extends ExportScheduler {
      override run(): Promise<{ by: string }> {
        runs.push('application');
        return Promise.resolve({ by: 'application' });
      }
    }
    const first = await schedulerTesting.run(ExportScheduler);
    const second = await schedulerTesting.run(MyExportScheduler);
    testMatch.same([first.result, second.result], [{ by: 'application' }, { by: 'application' }]);
    assert.equal(second.job, 'ExportScheduler');
    testMatch.same(runs, ['application', 'application']);
    testMatch.same(scheduler.jobs, ['ExportScheduler']);
    // Mounted later with the overrider: the job asked for before is the same job, not a duplicate.
    scheduler.mount({ jobs: [MyExportScheduler] });
    testMatch.same(scheduler.jobs, ['ExportScheduler']);
  });
});

describe('a job asked for before the scheduler was mounted', () => {
  test('[scheduler-t313] warns once that its instance comes from the global container, and not once mounted', async () => {
    const warned = vi.spyOn(developerWarnings, 'warn');
    onTestFinished(() => {
      warned.mockRestore();
      developerWarnings.$testReset();
    });
    const keys = (): string[] =>
      warned.mock.calls.map((c) => c[0]).filter((k) => k === 'leyyo.scheduler.unmounted');
    await schedulerTesting.run(CountScheduler);
    await schedulerTesting.run(CountScheduler);
    testMatch.same(keys(), ['leyyo.scheduler.unmounted']);
    assert.equal(warned.mock.calls[0]?.[2]?.['job'], 'CountScheduler');
    schedulerTesting.reset();
    warned.mockClear();
    // Mounted (as SchedulerHost does when the application gets ready), it warns nothing.
    ManualSchedulerProvider.create().attach();
    scheduler.mount({ jobs: [CountScheduler] });
    await schedulerTesting.run(CountScheduler);
    testMatch.same(keys(), []);
  });
});

/** The given hour (UTC) of the day `days` before today. */
function daysAgoAt(days: number, hour: number): Date {
  const at = new Date(Date.now() - days * 86_400_000);
  at.setUTCHours(hour, 0, 0, 0);
  return at;
}
