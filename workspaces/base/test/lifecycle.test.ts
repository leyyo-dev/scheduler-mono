import { afterEach, describe, expect, it, vi } from 'vitest';
import { getFqn } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import {
  BaseScheduler,
  memorySchedulerStore,
  DryRunRefusedError,
  ErrorModeItems,
  InvalidChangeError,
  InvalidTimeError,
  JobControlActionItems,
  JobNotFoundError,
  MisfirePolicyItems,
  RunCancelledError,
  RunNotActiveError,
  RunNotFoundError,
  RunNotStuckError,
  RunStatusItems,
  RunTimeoutError,
  RunTriggerItems,
  ScheduledActionItems,
  Scheduler,
  scheduler,
  SkipReasonItems,
  type SchedulerContext,
} from '@leyyo/scheduler';
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';
import en from '../src/assets/i18n/en.json' with { type: 'json' };

let running = 0;
let most = 0;

@Scheduler({ canOverlap: true })
class BusyScheduler extends BaseScheduler {
  override async run(): Promise<{ ok: boolean }> {
    running++;
    most = Math.max(most, running);
    await testTool.settle(30);
    running--;
    return { ok: true };
  }
}

@Scheduler({ shouldRunOnStart: true })
class WarmScheduler extends BaseScheduler {
  override run(ctx: SchedulerContext): Promise<{ trigger: string }> {
    return Promise.resolve({ trigger: ctx.trigger });
  }
}

@Scheduler()
class EndlessScheduler extends BaseScheduler {
  override async run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
    await new Promise<void>((resolve) => {
      ctx.signal.addEventListener('abort', () => {
        resolve();
      });
    });
    return Promise.reject(new RunTimeoutError({ job: ctx.job, runId: ctx.runId, timeoutMs: 0 }));
  }
}

@Scheduler()
class DeafScheduler extends BaseScheduler {
  override async run(): Promise<{ ok: boolean }> {
    await testTool.settle(200);
    return { ok: true };
  }
}

let releaseDeaf: () => void = () => undefined;
let lateRuns = 0;

@Scheduler({ timeoutMs: 20, canOverlap: true })
class StubbornScheduler extends BaseScheduler {
  override async run(): Promise<{ ok: boolean }> {
    await new Promise<void>((resolve) => {
      releaseDeaf = resolve;
    });
    return { ok: true };
  }
}

@Scheduler()
class SecretScheduler extends BaseScheduler {
  override run(): Promise<{ note: string }> {
    return Promise.resolve({ note: 'private-value-123' });
  }
}

@Scheduler()
class LateScheduler extends BaseScheduler {
  override run(): Promise<{ ok: boolean }> {
    lateRuns++;
    return Promise.resolve({ ok: true });
  }
}

afterEach(() => {
  releaseDeaf();
  schedulerTesting.reset();
});

describe('[2.1] limits and the lifecycle', () => {
  it('[2.1.1] maxConcurrency makes runs wait for a place', async () => {
    ManualSchedulerProvider.create().scheduler({ maxConcurrency: 2 }).attach();
    running = 0;
    most = 0;
    const runs = [1, 2, 3, 4].map(() => schedulerTesting.run(BusyScheduler));
    const records = await Promise.all(runs);
    expect(records.every((r) => r.status === 'success')).toBe(true);
    expect(most).toBe(2);
  });

  it('[2.1.2] a start job runs once when the scheduler starts', async () => {
    ManualSchedulerProvider.create().attach();
    scheduler.mount({ jobs: [WarmScheduler] });
    await scheduler.start();
    await testTool.settle(20);
    const { items } = await scheduler.history(WarmScheduler);
    expect(items.map((r) => r.result)).toEqual([{ trigger: 'start' }]);
  });

  it('[2.1.3] a drain aborts the runs; one that listens ends interrupted', async () => {
    ManualSchedulerProvider.create().scheduler({ shutdownWaitMs: 1_000 }).attach();
    const run = scheduler.trigger(EndlessScheduler);
    await testTool.settle(20);
    await scheduler.drain();
    expect((await run.finished).status).toBe('interrupted');
    expect(() => scheduler.trigger(EndlessScheduler)).toThrow(/shutting down/);
  });

  it('[2.1.4] a run that does not end within shutdownWaitMs is recorded interrupted', async () => {
    ManualSchedulerProvider.create().scheduler({ shutdownWaitMs: 20 }).attach();
    const run = scheduler.trigger(DeafScheduler);
    await testTool.settle(5);
    await scheduler.drain();
    expect((await run.finished).status).toBe('interrupted');
    await testTool.settle(250);
    expect((await scheduler.history(DeafScheduler)).items[0]?.status).toBe('interrupted');
  });

  it('[2.1.5] invalid setup options are developer errors', () => {
    expect(() =>
      ManualSchedulerProvider.create().scheduler({ maxConcurrency: 0 }).attach(),
    ).toThrow(expect.objectContaining({ code: 'leyyo.scheduler.invalid-options' }));
  });

  it('[2.1.6] clearing an unknown run is refused', async () => {
    await expect(scheduler.clear('no-such-run')).rejects.toThrow(RunNotFoundError);
  });

  it('[2.1.7] a timed out run keeps its place and its running record until its job returns', async () => {
    const store = memorySchedulerStore();
    ManualSchedulerProvider.create().scheduler({ maxConcurrency: 1, store }).attach();
    lateRuns = 0;
    const first = scheduler.trigger(StubbornScheduler);
    await testTool.settle(60);
    const second = scheduler.trigger(LateScheduler);
    await testTool.settle(20);
    expect(lateRuns).toBe(0);
    expect((await store.findRun(first.runId))?.status).toBe('running');
    releaseDeaf();
    const record = await first.finished;
    expect(record.status).toBe('timeout');
    expect(record.error?.name).toBe('RunTimeoutError');
    expect((await second.finished).status).toBe('success');
    expect(lateRuns).toBe(1);
  });

  it('[2.1.8] a run waiting for a place when a drain begins never starts', async () => {
    ManualSchedulerProvider.create()
      .scheduler({ maxConcurrency: 1, shutdownWaitMs: 1_000 })
      .attach();
    lateRuns = 0;
    const first = scheduler.trigger(EndlessScheduler);
    await testTool.settle(20);
    const second = scheduler.trigger(LateScheduler);
    const refused = testTool.rejectionOf(second.finished);
    await testTool.settle(20);
    await scheduler.drain();
    expect((await first.finished).status).toBe('interrupted');
    expect(await refused).toMatchObject({ name: 'ServiceUnavailableError' });
    await testTool.settle(20);
    expect(lateRuns).toBe(0);
  });

  it('[2.1.9] the log of a finished run carries the shape of its result, never its values', async () => {
    const lines: string[] = [];
    const keep = (...args: unknown[]): void => {
      lines.push(args.map((a) => (typeof a === 'string' ? a : JSON.stringify(a))).join(' '));
    };
    const spies = (['log', 'info', 'debug', 'warn', 'error'] as const).map((m) =>
      vi.spyOn(console, m).mockImplementation(keep),
    );
    const out = vi.spyOn(process.stdout, 'write').mockImplementation((chunk: unknown) => {
      keep(String(chunk));
      return true;
    });
    try {
      ManualSchedulerProvider.create().attach();
      const record = await schedulerTesting.run(SecretScheduler);
      expect(record.result).toEqual({ note: 'private-value-123' });
    } finally {
      spies.forEach((s) => {
        s.mockRestore();
      });
      out.mockRestore();
    }
    const finished = lines.filter((l) => l.includes('run finished'));
    expect(finished.length).toBeGreaterThan(0);
    expect(finished.join('\n')).not.toContain('private-value-123');
  });

  it('[2.1.10] timer options longer than a Node.js timer are refused', () => {
    expect(() =>
      ManualSchedulerProvider.create().scheduler({ heartbeatMs: 2_147_483_648 }).attach(),
    ).toThrow(expect.objectContaining({ code: 'leyyo.scheduler.invalid-options' }));
    expect(() =>
      ManualSchedulerProvider.create().scheduler({ shutdownWaitMs: 2_147_483_648 }).attach(),
    ).toThrow(expect.objectContaining({ code: 'leyyo.scheduler.invalid-options' }));
    expect(() => {
      @Scheduler({ timeoutMs: 2_147_483_648 })
      class TooLongScheduler extends BaseScheduler {}
      return TooLongScheduler;
    }).toThrow(expect.objectContaining({ code: 'leyyo.scheduler.invalid-job' }));
  });
});

// Every exported literal value and error class has an en text (the leyyo `txt` rule).
const texts = en as Record<string, Record<string, string> | undefined>;

describe('[2.2] en texts', () => {
  it('[2.2.1] every literal value has a text', () => {
    const check = (fqn: string, items: readonly string[]): void => {
      expect(getFqn(items), fqn).toBe(fqn);
      expect(Object.keys(texts[fqn] ?? {}).sort(), fqn).toEqual([...items].sort());
    };
    check('leyyo.scheduler.RunStatus', RunStatusItems);
    check('leyyo.scheduler.RunTrigger', RunTriggerItems);
    check('leyyo.scheduler.SkipReason', SkipReasonItems);
    check('leyyo.scheduler.ErrorMode', ErrorModeItems);
    check('leyyo.scheduler.MisfirePolicy', MisfirePolicyItems);
    check('leyyo.scheduler.ScheduledAction', ScheduledActionItems);
    check('leyyo.scheduler.JobControlAction', JobControlActionItems);
  });

  it('[2.2.2] every error class has a text', () => {
    const errors = texts['leyyo.scheduler.error'] ?? {};
    for (const cls of [
      DryRunRefusedError,
      JobNotFoundError,
      RunNotFoundError,
      RunNotStuckError,
      RunTimeoutError,
      RunNotActiveError,
      RunCancelledError,
      InvalidTimeError,
      InvalidChangeError,
    ]) {
      expect(errors[cls.name], cls.name).toBeTypeOf('string');
    }
  });
});
