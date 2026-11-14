import { afterEach, describe, expect, it } from 'vitest';
import { BadRequestError, config } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { MetricsService } from '@leyyo/app-infra';
import {
  BaseScheduler,
  Scheduler,
  schedulerMetrics,
  type SchedulerContext,
} from '@leyyo/scheduler';
import { schedulerTesting } from '@leyyo/scheduler/testing';

@Scheduler({ onError: 'continue' })
class MeteredScheduler extends BaseScheduler<{ sent: number }, { isBroken?: boolean }> {
  override run(ctx: SchedulerContext<{ isBroken?: boolean }>): Promise<{ sent: number }> {
    if (ctx.payload?.isBroken === true) {
      ctx.addError(new BadRequestError('Bad item'), { ref: 'a' });
      return Promise.reject(new BadRequestError('Nothing to send'));
    }
    return Promise.resolve({ sent: 1 });
  }
}

afterEach(() => {
  schedulerMetrics.$testReset();
  schedulerTesting.reset();
  config.$testReset();
});

describe('[6.1] metrics', () => {
  it('[6.1.1] runs are counted by status, executed runs measured, errors counted by name', async () => {
    config.load({ sources: [testTool.source()] });
    const service = new MetricsService();
    schedulerMetrics.attach(service);
    schedulerMetrics.attach(service);
    expect((await schedulerTesting.run(MeteredScheduler)).status).toBe('success');
    const broken = await schedulerTesting.run(MeteredScheduler, { payload: { isBroken: true } });
    expect(broken.status).toBe('failed');
    expect(broken.errorCount).toBe(2);
    const text = await service.render();
    const job = 'job="MeteredScheduler"';
    expect(text).toContain(`scheduler_runs_total{${job},status="success"} 1`);
    expect(text).toContain(`scheduler_runs_total{${job},status="failed"} 1`);
    expect(text).toContain(`scheduler_run_duration_seconds_count{${job}} 2`);
    expect(text).toContain(`scheduler_run_errors_total{${job},name="BadRequestError"} 2`);
  });
});
