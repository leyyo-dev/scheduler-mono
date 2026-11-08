import type { RunStatus } from './run-status.ts';
import { testResets } from '@leyyo/core';

/** A counter of `@leyyo/app-infra`, as far as the scheduler uses it. */
interface MetricCounter {
  inc(labels: Readonly<Record<string, string>>, value?: number): void;
}

/** A histogram of `@leyyo/app-infra`, as far as the scheduler uses it. */
interface MetricHistogram {
  observe(labels: Readonly<Record<string, string>>, value: number): void;
}

/** The part of `metrics` of `@leyyo/app-infra` the scheduler needs. */
export interface MetricFactory {
  createCounter(config: {
    name: string;
    help: string;
    labelNames: readonly string[];
  }): MetricCounter;
  createHistogram(config: {
    name: string;
    help: string;
    labelNames: readonly string[];
  }): MetricHistogram;
}

/**
 * The Prometheus metrics of the scheduler. Nothing is measured until the host attaches them, which
 * it does only when the application has imported `@leyyo/app-infra`.
 */
export interface SchedulerMetrics {
  /** Creates the metrics once; later calls do nothing. */
  attach(factory: MetricFactory): void;
  /** Counts a run that got its final status, skipped and cleared runs included. */
  finished(job: string, status: RunStatus): void;
  /**
   * Measures a run that was executed: how long it took and its errors, by their class names
   * (the errors its `errorCount` counts).
   */
  executed(job: string, seconds: number, errorNames: readonly string[]): void;
  /** Only for tests: forgets the metrics, so another factory can be attached. */
  $testReset(): void;
}

class SchedulerMetricsImpl implements SchedulerMetrics {
  private _runs: MetricCounter | undefined;
  private _duration: MetricHistogram | undefined;
  private _errors: MetricCounter | undefined;

  attach(factory: MetricFactory): void {
    if (this._runs !== undefined) {
      return;
    }
    this._runs = factory.createCounter({
      name: 'scheduler_runs_total',
      help: 'Runs of a job, by their final status',
      labelNames: ['job', 'status'],
    });
    this._duration = factory.createHistogram({
      name: 'scheduler_run_duration_seconds',
      help: 'How long an executed run of a job took',
      labelNames: ['job'],
    });
    this._errors = factory.createCounter({
      name: 'scheduler_run_errors_total',
      help: 'Errors of the runs of a job, by their class name',
      labelNames: ['job', 'name'],
    });
  }

  finished(job: string, status: RunStatus): void {
    this._runs?.inc({ job, status });
  }

  executed(job: string, seconds: number, errorNames: readonly string[]): void {
    this._duration?.observe({ job }, seconds);
    for (const name of errorNames) {
      this._errors?.inc({ job, name });
    }
  }

  $testReset(): void {
    this._runs = undefined;
    this._duration = undefined;
    this._errors = undefined;
  }
}

/** The metrics of the scheduler of the process. */
export const schedulerMetrics: SchedulerMetrics = new SchedulerMetricsImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.scheduler.metrics', () => {
  schedulerMetrics.$testReset();
});
