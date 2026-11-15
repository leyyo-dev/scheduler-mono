import { Injectable, OnDrain, OnReady, packageGuard } from '@leyyo/core';
import { schedulerMetrics } from './metrics.ts';
import { scheduler } from './scheduler.ts';

/** The part of `shutdown` of `@leyyo/app-infra` that takes how long a drain needs. */
interface DrainNeeds {
  need(owner: string, ms: number): void;
}

/**
 * Puts the scheduler into the lifecycle: jobs are mounted and timed when the application gets
 * ready; when it drains, timing stops and the running runs get `shutdownWaitMs` to end. When the
 * application has imported `@leyyo/app-infra`, `schedulerMetrics` measures the runs and its
 * shutdown learns how long the drain takes (`drainBudgetMs`), so it warns when its force exit
 * comes sooner.
 */
@Injectable()
export class SchedulerHost {
  /**
   * Mounts the jobs and starts timing them. The host joins the lifecycle whenever the package is
   * imported, so without a job and without a timing provider (`scheduler.isConfigured`) it starts
   * nothing, not even the metrics.
   */
  @OnReady()
  async start(): Promise<void> {
    scheduler.mount();
    if (!scheduler.isConfigured) {
      return;
    }
    await this._attachInfra();
    await scheduler.start();
  }

  /** Stops timing and waits for the running runs; the scheduler's own wait bounds it. */
  @OnDrain({ timeoutMs: 600_000 })
  async stop(): Promise<void> {
    await scheduler.drain();
  }

  /**
   * The metrics of `schedulerMetrics`, when the application has imported `@leyyo/app-infra`; it
   * is never loaded from here, so an application without it gets no infra endpoints.
   */
  private async _attachInfra(): Promise<void> {
    if (!packageGuard.has('@leyyo/app-infra')) {
      return;
    }
    const infra = await import('@leyyo/app-infra');
    schedulerMetrics.attach(infra.metrics);
    // The force exit of the shutdown must cover the drain; infra warns when it does not. An older
    // `@leyyo/app-infra` has no `need`.
    const shutdown: object = infra.shutdown;
    if (this._hasNeed(shutdown)) {
      shutdown.need('scheduler', scheduler.drainBudgetMs);
    }
  }

  /** Whether the shutdown of `@leyyo/app-infra` takes drain needs (`shutdown.need`). */
  private _hasNeed(shutdown: object): shutdown is DrainNeeds {
    return typeof (shutdown as Partial<DrainNeeds>).need === 'function';
  }
}
