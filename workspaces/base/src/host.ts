import {
  containerOf,
  drainNeeds,
  Injectable,
  isolated,
  OnBootstrap,
  OnDrain,
  OnReady,
  OnShutdown,
  scheduledRounds,
} from '@leyyo/core';
import { scheduler } from './scheduler.ts';

/** The name of the scheduler's round in `scheduledRounds` of `@leyyo/core`. */
const ROUND = 'leyyo.scheduler';

/**
 * Puts the scheduler into the lifecycle: jobs are mounted and timed when the application gets
 * ready; when it drains, timing stops and the running runs get `shutdownWaitMs` to end. It tells
 * `drainNeeds` of `@leyyo/core` how long the drain takes (`drainBudgetMs`), so the shutdown
 * package the application plugs in warns when its force exit comes sooner; `schedulerMetrics`
 * measures the runs through `metricFactory`. It also puts the scheduler into the "scheduled" entry
 * point of `@leyyo/core`: the round `leyyo.scheduler` of `scheduledRounds`, added at bootstrap and
 * removed at shutdown, runs `scheduler.runTick(at, cron)` at every tick of a platform cron (a
 * Workers `scheduled` handler, a CronJob), so a process that times nothing itself runs its jobs.
 */
@Injectable()
export class SchedulerHost {
  /** Removes the round added at bootstrap; a no-op once the rounds of core were reset. */
  private static _removeRound: (() => void) | undefined;

  /**
   * Adds the round of the scheduler to `scheduledRounds`, once. Always, not only without a timing
   * provider: the round runs only when a platform cron calls `scheduledRounds.run`, a tick of a
   * minute a timer ran already runs nothing twice (the run ids and claims are the same), and a
   * process without jobs makes a tick a no-op. In the worker of an isolated job it does nothing.
   */
  @OnBootstrap()
  schedule(): void {
    // Asked of the rounds, not kept here: a test may reset the rounds of core in between.
    if (isolated.isWorker || scheduledRounds.names.includes(ROUND)) {
      return;
    }
    SchedulerHost._removeRound = scheduledRounds.add(ROUND, (t) => scheduler.runTick(t.at, t.cron));
  }

  /**
   * Mounts the jobs of the application this host runs in (those of its container, not every job
   * of the process) and starts timing them. The host joins the lifecycle whenever the package is
   * imported, so without a job and without a timing provider (`scheduler.isConfigured`) it starts
   * nothing and tells no drain need. In the worker of an isolated job it does nothing.
   */
  @OnReady()
  async start(): Promise<void> {
    if (isolated.isWorker) {
      // The worker of an isolated job runs that one run; the scheduler is the main thread's.
      return;
    }
    scheduler.mount({ container: containerOf(this) });
    if (!scheduler.isConfigured) {
      return;
    }
    // The force exit of the shutdown must cover the drain; the shutdown package warns when not.
    drainNeeds.need('scheduler', scheduler.drainBudgetMs);
    await scheduler.start();
  }

  /** Stops timing and waits for the running runs; the scheduler's own wait bounds it. */
  @OnDrain({ timeoutMs: 600_000 })
  async stop(): Promise<void> {
    if (isolated.isWorker) {
      return;
    }
    await scheduler.drain();
  }

  /** Removes the round of the scheduler from `scheduledRounds`. */
  @OnShutdown()
  unschedule(): void {
    SchedulerHost._removeRound?.();
    SchedulerHost._removeRound = undefined;
  }
}
