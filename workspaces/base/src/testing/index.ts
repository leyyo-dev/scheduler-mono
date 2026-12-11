import { DeveloperError, provider, type AnyClass, type ProviderFactory } from '@leyyo/core';
import {
  SchedulerProvider,
  SchedulerSetup,
  type SchedulerProviderJob,
  type SchedulerSetupOptions,
} from '../provider.ts';
import type { RunRecord } from '../run.ts';
import { scheduler, type TriggerOptions } from '../scheduler.ts';
import { schedulers } from '../schedulers.ts';

/** Runs jobs in tests, at once, without waiting for their pattern. */
class SchedulerTesting {
  /** Runs the job now and gives its record when it ends: status, result, progress, errors. */
  run(job: AnyClass, options: TriggerOptions = {}): Promise<RunRecord> {
    return scheduler.trigger(job, options).finished;
  }

  /** Forgets the jobs, the runs, the stores and the timing provider, so a test starts again. */
  reset(): void {
    scheduler.$testReset();
    schedulers.$testReset();
    provider.$testClear('scheduler');
  }
}

/** Runs jobs in tests: `await schedulerTesting.run(InvoiceScheduler, { payload })`. */
export const schedulerTesting = new SchedulerTesting();

/**
 * A timing provider the tests drive by hand: it times nothing, keeps the jobs it is given and makes
 * one due with `tick(id, at)`. `ManualSchedulerProvider.create().attach()`.
 */
export class ManualSchedulerProvider extends SchedulerProvider<undefined> {
  readonly native = undefined;
  /** The jobs given to the provider, by id. */
  readonly jobs = new Map<string, SchedulerProviderJob>();
  /** Whether it was started and not stopped since. */
  isStarted = false;
  /** The time `lastDue` finds, when it lies in the span asked for. */
  missed: Date | undefined;
  /** The time `nextDue` gives, when it lies after the time asked for. */
  next: Date | undefined;
  /**
   * What `matches` answers for a tick (`scheduler.runTick`); without it no pattern matches. Every
   * question is kept in `matched`.
   */
  matcher: ((pattern: string, timezone: string, at: Date) => boolean) | undefined;
  /** The questions `matches` was asked, in order. */
  readonly matched: { readonly pattern: string; readonly timezone: string; readonly at: Date }[] =
    [];

  /** The setup of a manual provider. */
  static create(name?: string): SchedulerSetup<ManualSchedulerProvider> {
    const factory: ProviderFactory<ManualSchedulerProvider, SchedulerSetupOptions> = (o, n) =>
      new ManualSchedulerProvider(n, o);
    return new SchedulerSetup(name, factory);
  }

  protected constructor(name: string | undefined, options: Readonly<SchedulerSetupOptions>) {
    super('manual', name, options.scheduler);
  }

  /** @throws {DeveloperError} `leyyo.scheduler.invalid-pattern` for the pattern `bad`. */
  check(pattern: string): void {
    if (pattern === 'bad') {
      throw new DeveloperError('leyyo.scheduler.invalid-pattern', { pattern });
    }
  }

  /** The time set in `missed` when it lies in the span asked for, as a missed run would be. */
  override lastDue(
    _pattern: string,
    _timezone: string,
    after: Date,
    before: Date,
  ): Date | undefined {
    return this.missed !== undefined && this.missed > after && this.missed <= before
      ? this.missed
      : undefined;
  }

  /** The time set in `next` when it lies after `after`, as the next time of a pattern would be. */
  override nextDue(_pattern: string, _timezone: string, after: Date): Date | undefined {
    return this.next !== undefined && this.next > after ? this.next : undefined;
  }

  /** What `matcher` answers, the question kept in `matched`; `false` without a matcher. */
  override matches(pattern: string, timezone: string, at: Date): boolean {
    this.matched.push({ pattern, timezone, at });
    return this.matcher?.(pattern, timezone, at) ?? false;
  }

  /** Keeps the job by its id; `tick(id, at)` makes it due. */
  addJob(job: SchedulerProviderJob): void {
    this.jobs.set(job.id, job);
  }

  /** Marks the provider started; it times nothing. */
  start(): void {
    this.isStarted = true;
  }

  /** Marks the provider stopped. */
  stop(): void {
    this.isStarted = false;
  }

  /** Makes a job due at a time, as the library would. */
  tick(id: string, at: Date): void {
    this.jobs.get(id)?.due(at);
  }
}
