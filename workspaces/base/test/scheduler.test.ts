import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  BadRequestError,
  DeveloperError,
  Fqn,
  logger,
  ServiceUnavailableError,
  type AnyClass,
} from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import {
  BaseScheduler,
  DryRunRefusedError,
  JobNotFoundError,
  memorySchedulerStore,
  RunNotStuckError,
  Scheduler,
  scheduler,
  type RunRecord,
  type SchedulerContext,
  type SchedulerHook,
  type SchedulerStore,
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

describe('[1.1] a manual run', () => {
  it('[1.1.1] runs the job and records its result, progress and ids', async () => {
    const record = await schedulerTesting.run(CountScheduler, { payload: { upTo: 5 } });
    expect(record.status).toBe('success');
    expect(record.result).toEqual({ counted: 5 });
    expect(record.progress).toEqual({ current: 5, total: 5, key: 'item-4' });
    expect(record.job).toBe('CountScheduler');
    expect(record.trigger).toBe('manual');
    expect(record.runId).toMatch(UUID_V7);
    expect(record.correlationId).toBe(record.runId);
    expect(record.errorCount).toBe(0);
  });

  it('[1.1.2] takes the correlation id of the call that triggered it', async () => {
    const record = await schedulerTesting.run(CountScheduler, { correlationId: 'panel-click-1' });
    expect(record.correlationId).toBe('panel-click-1');
  });

  it('[1.1.3] gives the run id at once', async () => {
    const run = scheduler.trigger(CountScheduler);
    expect(run.runId).toMatch(UUID_V7);
    expect((await run.finished).runId).toBe(run.runId);
  });

  it('[1.1.4] an unknown job is refused', () => {
    expect(() => scheduler.trigger('NoSuchScheduler')).toThrow(JobNotFoundError);
  });

  it('[1.1.5] a job that does not write run fails', async () => {
    const record = await schedulerTesting.run(NoRunScheduler);
    expect(record.status).toBe('failed');
    expect(record.errorCount).toBe(1);
  });
});

describe('[1.2] errors', () => {
  it('[1.2.1] with continue, errors are collected and the run is partial', async () => {
    const record = await schedulerTesting.run(LenientScheduler);
    expect(record.status).toBe('partial');
    expect(record.result).toEqual({ sent: 1 });
    expect(record.errorCount).toBe(2);
    expect(record.error).toEqual({ name: 'BadRequestError', message: 'Bad item', ref: 'a' });
  });

  it('[1.2.2] with stop, the first error ends the run', async () => {
    const record = await schedulerTesting.run(StrictScheduler);
    expect(record.status).toBe('failed');
    expect(record.errorCount).toBe(1);
    expect(record.error).toEqual({
      name: 'BadRequestError',
      message: 'First item is bad',
      ref: 'first',
    });
  });

  it('[1.2.3] a thrown error fails the run', async () => {
    const record = await schedulerTesting.run(ThrowingScheduler);
    expect(record.status).toBe('failed');
    expect(record.errorCount).toBe(1);
    expect(record.error?.name).toBe('BadRequestError');
  });
});

describe('[1.3] dry runs and time limits', () => {
  it('[1.3.1] a dry run of a job without canDryRun is refused', () => {
    expect(() => scheduler.trigger(CountScheduler, { isDryRun: true })).toThrow(DryRunRefusedError);
  });

  it('[1.3.2] a job with canDryRun gets isDryRun', async () => {
    const record = await schedulerTesting.run(DryScheduler, { isDryRun: true });
    expect(record.result).toEqual({ isDryRun: true });
    expect(record.isDryRun).toBe(true);
  });

  it('[1.3.3] a run past timeoutMs ends timeout and its late end changes nothing', async () => {
    const record = await schedulerTesting.run(SlowScheduler);
    expect(record.status).toBe('timeout');
    expect(record.error?.name).toBe('RunTimeoutError');
    await testTool.settle(100);
    const { items } = await scheduler.history(SlowScheduler);
    expect(items[0]?.status).toBe('timeout');
  });
});

describe('[1.4] scheduled runs', () => {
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

  it('[1.4.1] jobs with a pattern are handed to the provider with their time zone', async () => {
    const fake = await start();
    expect(fake.isStarted).toBe(true);
    expect(fake.jobs.get('NightlyScheduler')?.timezone).toBe('Europe/Istanbul');
    expect(fake.jobs.get('NightlyScheduler')?.pattern).toBe('0 3 * * *');
  });

  it('[1.4.2] one tick runs once, also when it comes twice (one claim per time)', async () => {
    const fake = await start();
    const at = new Date('2026-11-07T00:00:00.400Z');
    fake.tick('NightlyScheduler', at);
    fake.tick('NightlyScheduler', at);
    await testTool.settle(20);
    const { items } = await scheduler.history(NightlyScheduler);
    expect(items).toHaveLength(1);
    expect(items[0]?.scheduledAt.toISOString()).toBe('2026-11-07T00:00:00.000Z');
    expect(items[0]?.trigger).toBe('schedule');
  });

  it('[1.4.3] a run due while the previous one goes on is skipped (overlap)', async () => {
    const fake = await start();
    fake.tick('LongScheduler', new Date('2026-11-07T00:00:00Z'));
    await testTool.settle(20);
    fake.tick('LongScheduler', new Date('2026-11-07T00:01:00Z'));
    await testTool.settle(20);
    release();
    await testTool.settle(20);
    const { items } = await scheduler.history(LongScheduler);
    expect(items.map((r) => r.status).sort()).toEqual(['skipped', 'success']);
    expect(items.find((r) => r.status === 'skipped')?.skipReason).toBe('overlap');
  });

  it('[1.4.4] a paused job is skipped until resumed', async () => {
    const fake = await start();
    await scheduler.pause(NightlyScheduler, { reason: 'maintenance', by: 'ops' });
    expect((await scheduler.state(NightlyScheduler)).isPaused).toBe(true);
    fake.tick('NightlyScheduler', new Date('2026-11-07T00:00:00Z'));
    await testTool.settle(20);
    await scheduler.resume(NightlyScheduler);
    fake.tick('NightlyScheduler', new Date('2026-11-08T00:00:00Z'));
    await testTool.settle(20);
    const { items } = await scheduler.history(NightlyScheduler);
    expect(items.map((r) => `${r.status}:${r.skipReason ?? ''}`).sort()).toEqual([
      'skipped:paused',
      'success:',
    ]);
  });

  it('[1.4.5] a pause with a passed until does not hold', async () => {
    const fake = await start();
    await scheduler.pause(NightlyScheduler, { reason: 'short', until: new Date(Date.now() - 1) });
    fake.tick('NightlyScheduler', new Date('2026-11-07T00:00:00Z'));
    await testTool.settle(20);
    expect((await scheduler.history(NightlyScheduler)).items[0]?.status).toBe('success');
  });

  it('[1.4.6] a store that cannot be reached skips the run (store-down)', async () => {
    const store = memorySchedulerStore();
    store.claim = () => Promise.reject(new BadRequestError('down'));
    const notifier = recording();
    ManualSchedulerProvider.create().scheduler({ store }).attach();
    scheduler.hook(notifier);
    scheduler.mount({ jobs: [NightlyScheduler] });
    await scheduler.start();
    const fake = (await import('@leyyo/core')).provider.get(ManualSchedulerProvider);
    fake.tick('NightlyScheduler', new Date('2026-11-07T00:00:00Z'));
    await testTool.settle(20);
    expect(notifier.events).toEqual(['finished:skipped']);
  });

  it('[1.4.7] state and history answer as lists do', async () => {
    const fake = await start();
    for (const day of ['07', '08', '09']) {
      fake.tick('NightlyScheduler', new Date(`2026-11-${day}T00:00:00Z`));
      await testTool.settle(20);
    }
    const page = await scheduler.history(NightlyScheduler, { limit: 2, offset: 1 });
    expect(page.pagination).toEqual({ limit: 2, offset: 1, total: 3 });
    expect(page.items).toHaveLength(2);
    const state = await scheduler.state(NightlyScheduler);
    expect(state.last?.status).toBe('success');
    expect(state.pattern).toBe('0 3 * * *');
    expect(state.isEnabled).toBe(true);
  });
});

describe('[1.5] notifiers and clearing', () => {
  it('[1.5.1] notifiers hear the start and the end; a failing one changes nothing', async () => {
    const notifier = recording();
    const broken: SchedulerHook = {
      finished: () => Promise.reject(new BadRequestError('down')),
    };
    ManualSchedulerProvider.create().scheduler({}).attach();
    scheduler.hook(notifier);
    scheduler.hook(broken);
    const record = await schedulerTesting.run(CountScheduler);
    expect(record.status).toBe('success');
    expect(notifier.events).toEqual(['started:CountScheduler', 'finished:success']);
  });

  it('[1.5.2] a stuck run is cleared to abandoned; a finished one is not', async () => {
    const store = memorySchedulerStore();
    ManualSchedulerProvider.create().scheduler({ store, heartbeatMs: 1_000 }).attach();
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
    expect((await scheduler.clear('stuck-1')).status).toBe('abandoned');
    await expect(scheduler.clear('stuck-1')).rejects.toThrow(RunNotStuckError);
  });
});

describe('[1.6] checks at start', () => {
  it('[1.6.1] a job with a pattern needs a provider', () => {
    expect(() => {
      scheduler.mount({ jobs: [NightlyScheduler] });
    }).toThrow(expect.objectContaining({ code: 'leyyo.scheduler.no-provider' }));
  });

  it('[1.6.2] the provider checks the patterns', () => {
    ManualSchedulerProvider.create().attach();
    expect(() => {
      scheduler.mount({ jobs: [BadPatternScheduler] });
    }).toThrow(expect.objectContaining({ code: 'leyyo.scheduler.invalid-pattern' }));
  });

  it('[1.6.3] an unknown time zone fails', () => {
    expect(() => {
      scheduler.mount({ jobs: [BadZoneScheduler] });
    }).toThrow(expect.objectContaining({ code: 'leyyo.scheduler.invalid-timezone' }));
  });

  it('[1.6.4] two jobs with one identity fail', () => {
    const make = (): AnyClass => {
      @Fqn('test.SameJob')
      @Scheduler()
      class Same extends BaseScheduler {}
      return Same;
    };
    const first = make();
    expect(() => make()).toThrow(DeveloperError);
    expect(scheduler.jobs).toEqual([]);
    scheduler.mount({ jobs: [first] });
    expect(scheduler.jobs).toEqual(['test.SameJob']);
  });

  it('[1.6.5] invalid options of @Scheduler fail when declared', () => {
    expect(() => {
      @Scheduler({ timeoutMs: -1 })
      class Negative extends BaseScheduler {}
      return Negative;
    }).toThrow(expect.objectContaining({ code: 'leyyo.scheduler.invalid-job' }));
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
const deadRun = (job: string, runId: string): RunRecord => ({
  job,
  runId,
  trigger: 'schedule',
  scheduledAt: new Date('2026-11-01T04:00:00Z'),
  startedAt: new Date('2026-11-01T04:00:00Z'),
  heartbeatAt: new Date('2026-11-01T04:00:05Z'),
  pod: 'gone',
  status: 'running',
  progress: { current: 5, key: 'INV-5' },
  errorCount: 0,
  correlationId: runId,
  isDryRun: false,
  timezone: 'UTC',
});

describe('[1.7] at least once and resuming', () => {
  afterEach(() => {
    seen.length = 0;
    shouldFail = false;
  });

  it('[1.7.1] at least once needs a store the pods share', async () => {
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [TakeoverScheduler] });
    await expect(scheduler.start()).rejects.toMatchObject({
      code: 'leyyo.scheduler.at-least-once-without-store',
    });
  });

  it('[1.7.2] a run of a dead pod is taken over and goes on from its progress', async () => {
    const store = sharedStore();
    await store.update(deadRun('TakeoverScheduler', 'dead-1'));
    ManualSchedulerProvider.create().scheduler({ store, heartbeatMs: 20 }).attach();
    scheduler.mount({ jobs: [TakeoverScheduler] });
    await scheduler.start();
    await testTool.settle(150);
    expect((await store.findRun('dead-1'))?.status).toBe('taken-over');
    const { items } = await scheduler.history(TakeoverScheduler);
    const takeover = items.filter((r) => r.trigger === 'takeover');
    // One takeover, however many beats saw the dead run.
    expect(takeover.map((r) => r.status)).toEqual(['success']);
    expect(seen).toEqual([
      {
        trigger: 'takeover',
        previous: {
          runId: 'dead-1',
          status: 'taken-over',
          startedAt: new Date('2026-11-01T04:00:00Z'),
          progress: { current: 5, key: 'INV-5' },
        },
      },
    ]);
  });

  it('[1.7.3] at most once (the default) leaves a dead run stuck and gives no previous run', async () => {
    const store = sharedStore();
    await store.update(deadRun('OnceScheduler', 'dead-2'));
    ManualSchedulerProvider.create().scheduler({ store, heartbeatMs: 20 }).attach();
    scheduler.mount({ jobs: [OnceScheduler] });
    await scheduler.start();
    await testTool.settle(150);
    expect((await store.findRun('dead-2'))?.status).toBe('running');
    await scheduler.trigger(OnceScheduler).finished;
    expect(seen).toEqual([{ trigger: 'manual', previous: undefined }]);
  });

  it('[1.7.4] canResume gives the previous run that did not finish; after a finished one, none', async () => {
    shouldFail = true;
    expect((await scheduler.trigger(ResumeScheduler).finished).status).toBe('failed');
    shouldFail = false;
    await scheduler.trigger(ResumeScheduler).finished;
    await scheduler.trigger(ResumeScheduler).finished;
    expect(seen.map((s) => s.previous)).toEqual([
      undefined,
      expect.objectContaining({ status: 'failed', progress: { current: 2, key: 'INV-2' } }),
      undefined,
    ]);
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

describe('[1.8] missed times and outside triggers', () => {
  afterEach(() => {
    ran.length = 0;
  });

  it('[1.8.1] run-once needs a shared store and a provider that knows the times', async () => {
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [MissedScheduler] });
    await expect(scheduler.start()).rejects.toMatchObject({
      code: 'leyyo.scheduler.run-once-without-store',
    });
    schedulerTesting.reset();
    const fake = ManualSchedulerProvider.create().scheduler({ store: sharedStore() }).attach();
    (fake as { lastDue?: unknown }).lastDue = undefined;
    scheduler.mount({ jobs: [MissedScheduler] });
    await expect(scheduler.start()).rejects.toMatchObject({
      code: 'leyyo.scheduler.run-once-not-supported',
    });
  });

  it('[1.8.2] the latest missed time runs once at start, as that time', async () => {
    const store = sharedStore();
    await store.update(plannedRun('planned-1', '2026-11-10T06:00:00Z'));
    const fake = ManualSchedulerProvider.create().scheduler({ store, heartbeatMs: 1_000 }).attach();
    fake.missed = new Date('2026-11-12T06:00:00Z');
    scheduler.mount({ jobs: [MissedScheduler] });
    await scheduler.start();
    await testTool.settle(50);
    expect(ran).toEqual(['misfire@2026-11-12T06:00:00.000Z']);
    // The time sent again by the pattern is the same run: claimed already.
    fake.tick('MissedScheduler', new Date('2026-11-12T06:00:00Z'));
    await testTool.settle(50);
    expect(ran).toHaveLength(1);
    const { items } = await scheduler.history(MissedScheduler);
    expect(items.map((r) => `${r.trigger}:${r.status}`)).toEqual([
      'misfire:success',
      'schedule:success',
    ]);
  });

  it('[1.8.3] a job without planned runs has missed nothing', async () => {
    const fake = ManualSchedulerProvider.create()
      .scheduler({ store: sharedStore(), heartbeatMs: 1_000 })
      .attach();
    fake.missed = new Date('2026-11-12T06:00:00Z');
    scheduler.mount({ jobs: [MissedScheduler] });
    await scheduler.start();
    await testTool.settle(50);
    expect(ran).toEqual([]);
  });

  it('[1.8.4] runDue runs a job as its scheduled run once and gives its record', async () => {
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [MissedScheduler, SwitchedOffScheduler] });
    const at = new Date('2026-11-13T06:00:00.400Z');
    const record = await scheduler.runDue('MissedScheduler', at);
    expect(record).toMatchObject({ status: 'success', trigger: 'schedule' });
    expect(record?.scheduledAt).toEqual(new Date('2026-11-13T06:00:00Z'));
    expect(await scheduler.runDue(MissedScheduler, at)).toBeUndefined();
    expect(ran).toEqual(['schedule@2026-11-13T06:00:00.000Z']);
    expect(await scheduler.runDue(SwitchedOffScheduler, at)).toMatchObject({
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

describe('[1.9] closing a run safely', () => {
  afterEach(() => {
    vi.useRealTimers();
    letDeafGo();
    logger.$testReset();
  });

  it('[1.9.1] a failed final write is retried while the heartbeat goes on; no takeover', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval'] });
    const store = watchedStore({ failFinal: 2 });
    ManualSchedulerProvider.create().scheduler({ store, heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [CountScheduler] });
    const { runId, finished } = scheduler.trigger(CountScheduler);
    // Tries at 0 s (fails), 2 s (fails), 6 s (written).
    await vi.advanceTimersByTimeAsync(6_000);
    expect((await finished).status).toBe('success');
    expect((await store.findRun(runId))?.status).toBe('success');
    const finals = store.writes.filter((w) => w.startsWith('final:'));
    expect(finals).toHaveLength(3);
    // The heartbeat kept the record fresh between the tries.
    const first = store.writes.indexOf('final:success');
    expect(store.writes.slice(first).filter((w) => w === 'beat:end').length).toBeGreaterThan(0);
    // Written: the heartbeat stops.
    const count = store.writes.length;
    await vi.advanceTimersByTimeAsync(5_000);
    expect(store.writes).toHaveLength(count);
  });

  it('[1.9.2] after the last try the failure is logged as an error and the heartbeat stops', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval'] });
    const lines = logger.$testCapture();
    const store = watchedStore({ failFinal: 99 });
    ManualSchedulerProvider.create().scheduler({ store, heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [CountScheduler] });
    const { finished } = scheduler.trigger(CountScheduler);
    await vi.advanceTimersByTimeAsync(31_000);
    await finished;
    expect(store.writes.filter((w) => w.startsWith('final:'))).toHaveLength(5);
    expect(
      lines.filter((l) => l.level === 'error' && l.message === 'run record not written'),
    ).toHaveLength(1);
    const count = store.writes.length;
    await vi.advanceTimersByTimeAsync(5_000);
    expect(store.writes).toHaveLength(count);
  });

  it('[1.9.3] a job that ignores its signal loses its place after a grace period', async () => {
    const lines = logger.$testCapture();
    const store = watchedStore();
    ManualSchedulerProvider.create().scheduler({ store, heartbeatMs: 20 }).attach();
    scheduler.mount({ jobs: [DeafScheduler] });
    const first = scheduler.trigger(DeafScheduler);
    // The timeout (30 ms), then one beat of grace.
    await testTool.settle(120);
    expect((await store.findRun(first.runId))?.status).toBe('timeout');
    expect(lines.some((l) => l.level === 'error' && l.message.includes('ignored its signal'))).toBe(
      true,
    );
    // The heartbeat stopped, so the record is not kept fresh and the next run is no overlap.
    const count = store.writes.length;
    await testTool.settle(60);
    expect(store.writes).toHaveLength(count);
    const second = scheduler.trigger(DeafScheduler);
    await testTool.settle(10);
    expect((await store.findRun(second.runId))?.status).toBe('running');
    letDeafGo();
  });

  it('[1.9.4] the final write waits for a heartbeat still on its way', async () => {
    const store = watchedStore({ beatMs: 60 });
    ManualSchedulerProvider.create().scheduler({ store, heartbeatMs: 20 }).attach();
    scheduler.mount({ jobs: [QuickScheduler] });
    const record = await scheduler.trigger(QuickScheduler).finished;
    expect(record.status).toBe('success');
    const final = store.writes.indexOf('final:success');
    const started = store.writes.slice(0, final).filter((w) => w === 'beat:start').length;
    const ended = store.writes.slice(0, final).filter((w) => w === 'beat:end').length;
    expect(started).toBeGreaterThan(0);
    expect(ended).toBe(started);
  });
});
