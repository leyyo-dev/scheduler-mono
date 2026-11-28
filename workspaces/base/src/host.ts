import { drainNeeds, Injectable, isolated, OnDrain, OnReady } from '@leyyo/core';
import { scheduler } from './scheduler.ts';

/**
 * Puts the scheduler into the lifecycle: jobs are mounted and timed when the application gets
 * ready; when it drains, timing stops and the running runs get `shutdownWaitMs` to end. It tells
 * `drainNeeds` of `@leyyo/core` how long the drain takes (`drainBudgetMs`), so the shutdown
 * package the application plugs in warns when its force exit comes sooner; `schedulerMetrics`
 * measures the runs through `metricFactory`.
 */
@Injectable()
export class SchedulerHost {
  /**
   * Mounts the jobs and starts timing them. The host joins the lifecycle whenever the package is
   * imported, so without a job and without a timing provider (`scheduler.isConfigured`) it starts
   * nothing and tells no drain need. In the worker of an isolated job it does nothing.
   */
  @OnReady()
  async start(): Promise<void> {
    if (isolated.isWorker) {
      // The worker of an isolated job runs that one run; the scheduler is the main thread's.
      return;
    }
    scheduler.mount();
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
}
