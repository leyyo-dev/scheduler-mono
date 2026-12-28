import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  getFqn,
  runtimeInfo,
  scheduledRounds,
  ServiceUnavailableError,
  systemInfo,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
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
  JobRunCancelledError,
  RunNotActiveError,
  RunNotFoundError,
  RunNotStuckError,
  JobControlConflictError,
  RunStatusItems,
  RunTimeoutError,
  RunTriggerItems,
  ScheduledActionItems,
  Scheduler,
  SchedulerHost,
  SCHEDULER_COMMAND_CHANNELS,
  scheduler,
  schedulers,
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

@Scheduler({ pattern: '* * * * *' })
class TimedScheduler extends BaseScheduler {
  override run(): Promise<{ ok: boolean }> {
    return Promise.resolve({ ok: true });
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
  vi.useRealTimers();
  releaseDeaf();
  schedulerTesting.reset();
});

describe('limits and the lifecycle', () => {
  test('[scheduler-t82] maxConcurrency makes runs wait for a place', async () => {
    ManualSchedulerProvider.create().scheduler({ maxConcurrency: 2 }).attach();
    running = 0;
    most = 0;
    const runs = [1, 2, 3, 4].map(() => schedulerTesting.run(BusyScheduler));
    const records = await Promise.all(runs);
    assert.equal(
      records.every((r) => r.status === 'success'),
      true,
    );
    assert.equal(most, 2);
  });

  test('[scheduler-t83] a start job runs once when the scheduler starts', async () => {
    ManualSchedulerProvider.create().attach();
    scheduler.mount({ jobs: [WarmScheduler] });
    await scheduler.start();
    await testTool.settle(20);
    const { items } = await scheduler.history(WarmScheduler);
    testMatch.same(
      items.map((r) => r.result),
      [{ trigger: 'start' }],
    );
  });

  test('[scheduler-t329] startup retains due work and rejects external commands until ready', async () => {
    vi.useFakeTimers();
    let ready = false;
    const provider = ManualSchedulerProvider.create().attach();
    scheduler.mount({ jobs: [WarmScheduler, TimedScheduler] });
    const host = new SchedulerHost();
    host.schedule({
      stage: 'bootstrap',
      signal: new AbortController().signal,
      timeoutMs: 1000,
      isStartupComplete: () => ready,
    });
    try {
      await scheduler.start(() => ready);
      const due = new Date('2026-12-06T10:00:00Z');
      provider.tick('TimedScheduler', due);
      provider.tick('TimedScheduler', due);
      await vi.advanceTimersByTimeAsync(500);
      assert.equal((await scheduler.history(WarmScheduler)).items.length, 0);
      assert.equal((await scheduler.history(TimedScheduler)).items.length, 0);
      assert.equal((await scheduledRounds.run({ at: due })).isOk, false);
      await assert.rejects(
        scheduler.runCommand(SCHEDULER_COMMAND_CHANNELS.triggerJob, { job: 'WarmScheduler' }),
        ServiceUnavailableError,
      );

      ready = true;
      await vi.advanceTimersByTimeAsync(200);
      const starts = (await scheduler.history(WarmScheduler)).items;
      assert.deepEqual(
        starts.map((run) => run.trigger),
        ['start'],
      );
      const timed = (await scheduler.history(TimedScheduler)).items;
      assert.equal(timed.length, 1);
      assert.equal(timed[0]?.scheduledAt.toISOString(), due.toISOString());
    } finally {
      host.unschedule();
      await scheduler.drain();
    }
  });

  test('[scheduler-t330] rollback discards timing callbacks and cancels pending startup work', async () => {
    vi.useFakeTimers();
    let ready = false;
    const provider = ManualSchedulerProvider.create().attach();
    scheduler.mount({ jobs: [WarmScheduler, TimedScheduler] });
    await scheduler.start(() => ready);
    provider.tick('TimedScheduler', new Date());
    await scheduler.drain();

    ready = true;
    await vi.advanceTimersByTimeAsync(500);
    assert.equal(provider.isStarted, false);
    assert.equal((await scheduler.history(WarmScheduler)).items.length, 0);
    assert.equal((await scheduler.history(TimedScheduler)).items.length, 0);
  });

  test('[scheduler-t303] the start run is claimed once per application version on a shared store', async () => {
    onTestFinished(() => {
      runtimeInfo.$testReset();
    });
    const memory = memorySchedulerStore();
    // The pods share the store in memory.
    const store = new Proxy(memory, {
      get: (target, key) => (key === 'isShared' ? true : (Reflect.get(target, key) as unknown)),
    });
    const startPod = async (): Promise<void> => {
      schedulerTesting.reset();
      schedulers.attach('main', store);
      ManualSchedulerProvider.create().attach();
      scheduler.mount({ jobs: [WarmScheduler] });
      await scheduler.start();
      await testTool.settle(20);
    };
    const starts = async (): Promise<number> =>
      (await memory.listRuns('WarmScheduler', { limit: 10, offset: 0 })).items.filter(
        (r) => r.trigger === 'start',
      ).length;
    runtimeInfo.use({ version: '1.4.0' });
    assert.equal(systemInfo.version, '1.4.0');
    await startPod();
    await startPod();
    assert.equal(await starts(), 1);
    runtimeInfo.use({ version: '1.5.0' });
    await startPod();
    assert.equal(await starts(), 2);
  });

  test('[scheduler-t84] a drain aborts the runs; one that listens ends interrupted', async () => {
    ManualSchedulerProvider.create().scheduler({ shutdownWaitMs: 1_000 }).attach();
    const run = scheduler.trigger(EndlessScheduler);
    await testTool.settle(20);
    await scheduler.drain();
    assert.equal((await run.finished).status, 'interrupted');
    assert.throws(() => scheduler.trigger(EndlessScheduler), { message: /shutting down/ });
  });

  test('[scheduler-t333] a timing provider stop failure does not interrupt scheduler cleanup', async () => {
    const entered = Promise.withResolvers<AbortSignal>();
    @Scheduler()
    class TimingStopJob extends BaseScheduler {
      override async run(ctx: SchedulerContext): Promise<{ ok: boolean }> {
        entered.resolve(ctx.signal);
        await new Promise<void>((resolve) => {
          ctx.signal.addEventListener(
            'abort',
            () => {
              resolve();
            },
            { once: true },
          );
        });
        return { ok: true };
      }
    }

    const provider = ManualSchedulerProvider.create().scheduler({ shutdownWaitMs: 100 }).attach();
    scheduler.mount({ jobs: [TimingStopJob] });
    await scheduler.start();
    const run = scheduler.trigger(TimingStopJob);
    const signal = await entered.promise;
    const stop = vi.spyOn(provider, 'stop').mockImplementationOnce(() => {
      throw new Error('the timing provider stopped with an error');
    });
    try {
      await scheduler.drain();
      assert.equal(signal.aborted, true);
      // It watched its signal and returned because of the drain.
      assert.equal((await run.finished).status, 'interrupted');
    } finally {
      stop.mockRestore();
      await scheduler.drain();
    }
  });

  test('[scheduler-t85] a run that does not end within shutdownWaitMs is recorded interrupted', async () => {
    ManualSchedulerProvider.create().scheduler({ shutdownWaitMs: 20 }).attach();
    const run = scheduler.trigger(DeafScheduler);
    await testTool.settle(5);
    await scheduler.drain();
    assert.equal((await run.finished).status, 'interrupted');
    await testTool.settle(250);
    assert.equal((await scheduler.history(DeafScheduler)).items[0]?.status, 'interrupted');
  });

  test('[scheduler-t380] a job that breaks its loop at a drain ends interrupted with its result; the next run goes on from it', async () => {
    const before: (string | undefined)[] = [];
    @Scheduler({ canResume: true, onError: 'continue' })
    class LoopJob extends BaseScheduler<{ sent: number }> {
      override async run(ctx: SchedulerContext): Promise<{ sent: number }> {
        before.push(ctx.previous?.status);
        const from = Number(ctx.previous?.progress?.key ?? 0);
        let sent = 0;
        for (let index = from + 1; index <= 20; index++) {
          if (ctx.signal.aborted) {
            break;
          }
          await testTool.settle(5);
          sent++;
          ctx.setProgress({ current: index, total: 20, key: String(index) });
        }
        return { sent };
      }
    }

    const store = memorySchedulerStore();
    const mountPod = (): void => {
      schedulers.attach('main', store);
      ManualSchedulerProvider.create().scheduler({ shutdownWaitMs: 1_000 }).attach();
      scheduler.mount({ jobs: [LoopJob] });
    };
    mountPod();
    await scheduler.start();
    const run = scheduler.trigger(LoopJob);
    await testTool.settle(30);
    await scheduler.drain();
    const cut = await run.finished;
    assert.equal(cut.status, 'interrupted');
    const sent = Number(cut.result?.['sent']);
    assert.ok(sent > 0 && sent < 20);
    // The next pod.
    schedulerTesting.reset();
    mountPod();
    await scheduler.start();
    const next = await scheduler.trigger(LoopJob).finished;
    assert.deepEqual(before, [undefined, 'interrupted']);
    testMatch.like(next, { status: 'success', result: { sent: 20 - sent } });
  });

  test('[scheduler-t381] a job that never looks at its signal and ends within the drain is a success', async () => {
    ManualSchedulerProvider.create().scheduler({ shutdownWaitMs: 1_000 }).attach();
    const run = scheduler.trigger(DeafScheduler);
    await testTool.settle(5);
    await scheduler.drain();
    assert.equal((await run.finished).status, 'success');
  });

  test('[scheduler-t86] invalid setup options are developer errors', () => {
    assert.throws(
      () => ManualSchedulerProvider.create().scheduler({ maxConcurrency: 0 }).attach(),
      testMatch.error({ code: 'leyyo.scheduler.invalid-options' }),
    );
  });

  test('[scheduler-t87] clearing an unknown run is refused', async () => {
    await assert.rejects(scheduler.clear('no-such-run'), RunNotFoundError);
  });

  test('[scheduler-t88] a timed out run keeps its place and its running record until its job returns', async () => {
    const store = memorySchedulerStore();
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ maxConcurrency: 1 }).attach();
    lateRuns = 0;
    const first = scheduler.trigger(StubbornScheduler);
    await testTool.settle(60);
    const second = scheduler.trigger(LateScheduler);
    await testTool.settle(20);
    assert.equal(lateRuns, 0);
    assert.equal((await store.findRun(first.runId))?.status, 'running');
    releaseDeaf();
    const record = await first.finished;
    assert.equal(record.status, 'timeout');
    assert.equal(record.error?.name, 'RunTimeoutError');
    assert.equal((await second.finished).status, 'success');
    assert.equal(lateRuns, 1);
  });

  test('[scheduler-t89] a run waiting for a place when a drain begins never starts', async () => {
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
    assert.equal((await first.finished).status, 'interrupted');
    testMatch.like(await refused, { name: 'ServiceUnavailableError' });
    await testTool.settle(20);
    assert.equal(lateRuns, 0);
  });

  test('[scheduler-t90] the log of a finished run carries the shape of its result, never its values', async () => {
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
      testMatch.same(record.result, { note: 'private-value-123' });
    } finally {
      spies.forEach((s) => {
        s.mockRestore();
      });
      out.mockRestore();
    }
    const finished = lines.filter((l) => l.includes('run finished'));
    assert.ok(finished.length > 0);
    assert.ok(!finished.join('\n').includes('private-value-123'));
  });

  test('[scheduler-t91] timer options longer than a Node.js timer are refused', () => {
    assert.throws(
      () => ManualSchedulerProvider.create().scheduler({ heartbeatMs: 2_147_483_648 }).attach(),
      testMatch.error({ code: 'leyyo.scheduler.invalid-options' }),
    );
    assert.throws(
      () => ManualSchedulerProvider.create().scheduler({ shutdownWaitMs: 2_147_483_648 }).attach(),
      testMatch.error({ code: 'leyyo.scheduler.invalid-options' }),
    );
    assert.throws(
      () => {
        @Scheduler({ timeoutMs: 2_147_483_648 })
        class TooLongScheduler extends BaseScheduler {}
        return TooLongScheduler;
      },
      testMatch.error({ code: 'leyyo.scheduler.invalid-job' }),
    );
  });
});

// Every exported literal value and error class has an en text (the leyyo `txt` rule).
const texts = en as Record<string, Record<string, string> | undefined>;

describe('en texts', () => {
  test('[scheduler-t92] every literal value has a text', () => {
    const check = (fqn: string, items: readonly string[]): void => {
      assert.equal(getFqn(items), fqn, fqn);
      testMatch.same(Object.keys(texts[fqn] ?? {}).sort(), [...items].sort(), fqn);
    };
    check('leyyo.scheduler.RunStatus', RunStatusItems);
    check('leyyo.scheduler.RunTrigger', RunTriggerItems);
    check('leyyo.scheduler.SkipReason', SkipReasonItems);
    check('leyyo.scheduler.ErrorMode', ErrorModeItems);
    check('leyyo.scheduler.MisfirePolicy', MisfirePolicyItems);
    check('leyyo.scheduler.ScheduledAction', ScheduledActionItems);
    check('leyyo.scheduler.JobControlAction', JobControlActionItems);
  });

  test('[scheduler-t93] every error class has a text', () => {
    const errors = texts['leyyo.scheduler.error'] ?? {};
    for (const cls of [
      DryRunRefusedError,
      JobNotFoundError,
      RunNotFoundError,
      RunNotStuckError,
      JobControlConflictError,
      RunTimeoutError,
      RunNotActiveError,
      JobRunCancelledError,
      InvalidTimeError,
      InvalidChangeError,
    ]) {
      assert.equal(typeof errors[cls.name], 'string', cls.name);
    }
  });
});
