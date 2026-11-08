import { afterEach, describe, expect, it } from 'vitest';
import { getFqn } from '@leyyo/core';
import {
  BaseScheduler,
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
import { schedulerTesting } from '@leyyo/scheduler/testing';
import en from '../src/assets/i18n/en.json' with { type: 'json' };
import { FakeProvider, settle } from './fake.ts';

let running = 0;
let most = 0;

@Scheduler({ canOverlap: true })
class BusyScheduler extends BaseScheduler {
  override async run(): Promise<{ ok: boolean }> {
    running++;
    most = Math.max(most, running);
    await new Promise((resolve) => setTimeout(resolve, 30));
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
    await new Promise((resolve) => setTimeout(resolve, 200));
    return { ok: true };
  }
}

afterEach(() => {
  schedulerTesting.reset();
});

describe('[2.1] limits and the lifecycle', () => {
  it('[2.1.1] maxConcurrency makes runs wait for a place', async () => {
    FakeProvider.create().scheduler({ maxConcurrency: 2 }).attach();
    running = 0;
    most = 0;
    const runs = [1, 2, 3, 4].map(() => schedulerTesting.run(BusyScheduler));
    const records = await Promise.all(runs);
    expect(records.every((r) => r.status === 'success')).toBe(true);
    expect(most).toBe(2);
  });

  it('[2.1.2] a start job runs once when the scheduler starts', async () => {
    FakeProvider.create().attach();
    scheduler.mount({ jobs: [WarmScheduler] });
    await scheduler.start();
    await settle();
    const { items } = await scheduler.history(WarmScheduler);
    expect(items.map((r) => r.result)).toEqual([{ trigger: 'start' }]);
  });

  it('[2.1.3] a drain aborts the runs; one that listens ends interrupted', async () => {
    FakeProvider.create().scheduler({ shutdownWaitMs: 1_000 }).attach();
    const run = scheduler.trigger(EndlessScheduler);
    await settle();
    await scheduler.drain();
    expect((await run.finished).status).toBe('interrupted');
    expect(() => scheduler.trigger(EndlessScheduler)).toThrow(/shutting down/);
  });

  it('[2.1.4] a run that does not end within shutdownWaitMs is recorded interrupted', async () => {
    FakeProvider.create().scheduler({ shutdownWaitMs: 20 }).attach();
    const run = scheduler.trigger(DeafScheduler);
    await settle(5);
    await scheduler.drain();
    expect((await run.finished).status).toBe('interrupted');
    await settle(250);
    expect((await scheduler.history(DeafScheduler)).items[0]?.status).toBe('interrupted');
  });

  it('[2.1.5] invalid setup options are developer errors', () => {
    expect(() => FakeProvider.create().scheduler({ maxConcurrency: 0 }).attach()).toThrow(
      expect.objectContaining({ code: 'leyyo.scheduler.invalid-options' }),
    );
  });

  it('[2.1.6] clearing an unknown run is refused', async () => {
    await expect(scheduler.clear('no-such-run')).rejects.toThrow(RunNotFoundError);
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
