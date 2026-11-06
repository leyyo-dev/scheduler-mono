import { Injectable, OnDrain, OnReady } from '@leyyo/core';
import { scheduler } from './scheduler.ts';

/**
 * Puts the scheduler into the lifecycle: jobs are mounted and timed when the application gets
 * ready; when it drains, timing stops and the running runs get `shutdownWaitMs` to end.
 */
@Injectable()
export class SchedulerHost {
  /** Mounts the jobs and starts timing them. */
  @OnReady()
  async start(): Promise<void> {
    scheduler.mount();
    await scheduler.start();
  }

  /** Stops timing and waits for the running runs; the scheduler's own wait bounds it. */
  @OnDrain({ timeoutMs: 600_000 })
  async stop(): Promise<void> {
    await scheduler.drain();
  }
}
