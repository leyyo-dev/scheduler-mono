import type { RunStatus } from './run-status.ts';
import { metricFactory, testResets, type MetricCounter, type MetricHistogram } from '@leyyo/core';

/**
 * The Prometheus metrics of the scheduler, created through `metricFactory` of `@leyyo/core` at
 * their first use. Nothing is measured until the application plugs a metrics package into the
 * core.
 */
export interface SchedulerMetrics {
  /** Counts a run that got its final status, skipped and cleared runs included. */
  finished(job: string, status: RunStatus): void;
  /**
   * Measures a run that was executed: how long it took and its errors, by their class names
   * (the errors its `errorCount` counts).
   */
  executed(job: string, seconds: number, errorNames: readonly string[]): void;
  /** Only for tests: forgets the metrics; they are created again at their first use. */
  $testReset(): void;
}

/** The metrics, once created. */
interface SchedulerMetricSet {
  readonly runs: MetricCounter;
  readonly duration: MetricHistogram;
  readonly errors: MetricCounter;
}

class SchedulerMetricsImpl implements SchedulerMetrics {
  private _metrics: SchedulerMetricSet | undefined;

  finished(job: string, status: RunStatus): void {
    this._create().runs.inc({ job, status });
  }

  executed(job: string, seconds: number, errorNames: readonly string[]): void {
    const metrics = this._create();
    metrics.duration.observe({ job }, seconds);
    for (const name of errorNames) {
      metrics.errors.inc({ job, name });
    }
  }

  $testReset(): void {
    this._metrics = undefined;
  }

  /** Creates the metrics in `metricFactory` once. */
  private _create(): SchedulerMetricSet {
    this._metrics ??= {
      runs: metricFactory.createCounter({
        name: 'scheduler_runs_total',
        help: 'Runs of a job, by their final status',
        labelNames: ['job', 'status'],
      }),
      duration: metricFactory.createHistogram({
        name: 'scheduler_run_duration_seconds',
        help: 'How long an executed run of a job took',
        labelNames: ['job'],
      }),
      errors: metricFactory.createCounter({
        name: 'scheduler_run_errors_total',
        help: 'Errors of the runs of a job, by their class name',
        labelNames: ['job', 'name'],
      }),
    };
    return this._metrics;
  }
}

/** The metrics of the scheduler of the process. */
export const schedulerMetrics: SchedulerMetrics = new SchedulerMetricsImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.scheduler.metrics', () => {
  schedulerMetrics.$testReset();
});
