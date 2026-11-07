import { Injectable, OnDrain, OnReady, packageGuard } from '@leyyo/core';
import { schedulerMetrics } from './metrics.ts';
import { scheduler } from './scheduler.ts';

/**
 * Puts the scheduler into the lifecycle: jobs are mounted and timed when the application gets
 * ready; when it drains, timing stops and the running runs get `shutdownWaitMs` to end. When the
 * application has imported `@leyyo/app-infra`, `schedulerMetrics` measures the runs.
 */
@Injectable()
export class SchedulerHost {
  /** Mounts the jobs and starts timing them. */
  @OnReady()
  async start(): Promise<void> {
    await this._attachInfra();
    scheduler.mount();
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
  }
}
