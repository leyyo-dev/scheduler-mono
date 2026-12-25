import { DeveloperError, provider, Provider, ProviderSetup } from '@leyyo/core';
import { retryTool, type RetryOptions } from '@leyyo/util-retry';
import type { SchedulerExtension } from './extension.ts';

/**
 * Leyyo options of every timing provider (`.scheduler(...)`). The store of the runs is not one of
 * them: it is attached to `schedulers` (`SchedulerRecords.create().configure({ store: 'main' })
 * .attach()` of `@leyyo/scheduler-records`; in memory when none is). `maxConcurrency`, `shutdownWaitMs`,
 * `closeTimeoutMs`, `openTimeoutMs`, `heartbeatMs` and `storeTimeoutMs` given here win over `SchedulerConfig` (`SCHEDULER_*`); left
 * out, the scheduler takes them from there.
 */
export interface SchedulerOptions {
  /** What works with the scheduler from outside: commands from a broker, HTTP endpoints. */
  readonly extensions?: readonly SchedulerExtension[];
  /** The most runs of the process at once; a due run waits for a place. No limit by default. */
  readonly maxConcurrency?: number;
  /** How long a drain waits for the running runs; 30 000 by default, at most 2 147 483 647. */
  readonly shutdownWaitMs?: number;
  /**
   * How long a drain waits for each command channel and extension to stop (a broker consumer, the
   * remote control), while the runs end; 10 000 by default, at most 2 147 483 647. One that takes
   * longer is logged and left behind.
   */
  readonly closeTimeoutMs?: number;
  /**
   * How long the start waits for each command channel of a transport to be consumed and each
   * extension to open (a broker that does not answer); 30 000 by default, at most 2 147 483 647,
   * `0` for no limit. One that takes longer is logged and the start goes on: a channel consumed
   * late takes commands from then on, an extension opened late works from then on, and one that
   * ends after a drain is stopped at once.
   */
  readonly openTimeoutMs?: number;
  /**
   * How often a running run writes its heartbeat and progress; 10 000 by default, at most
   * 2 147 483 647 (a Node.js timer).
   */
  readonly heartbeatMs?: number;
  /**
   * How long the reads and the claim before a run, and the looks for dead runs, wait for the store;
   * 15 000 by default, at most 2 147 483 647 (a Node.js timer). Longer for a store that is slow by
   * nature; a claim without an answer skips the run (`store-down`).
   */
  readonly storeTimeoutMs?: number;
  /**
   * How opening the store is tried again when it fails (a database down for a moment at start),
   * through `retryTool` of `@leyyo/util-retry`: `DEFAULT_SCHEDULER_OPEN_RETRY` by default (5 tries
   * after the first, from 500 ms doubling up to 10 s, full jitter; at most about 15 s). A drain
   * ends the waits. `{ times: 0 }` tries once.
   */
  readonly openRetry?: RetryOptions;
}

/** How opening the store is tried again by default: 5 more tries, 500 ms doubling up to 10 s. */
export const DEFAULT_SCHEDULER_OPEN_RETRY: RetryOptions = {
  times: 5,
  delayMs: 500,
  maxDelayMs: 10_000,
};

/** Options a scheduler setup collects, by setup method. */
export interface SchedulerSetupOptions {
  readonly scheduler?: SchedulerOptions;
}

/** The setup of a timing provider: `.scheduler(...)`, the library's own method, `.attach()`. */
export class SchedulerSetup<
  P extends SchedulerProvider,
  O extends SchedulerSetupOptions = SchedulerSetupOptions,
> extends ProviderSetup<P, O> {
  /** The options every timing provider takes. */
  scheduler(options: SchedulerOptions): this {
    return this.set('scheduler', options);
  }
}

/** A job as a provider times it. */
export interface SchedulerProviderJob {
  /** The job's identity: its class's FQN. */
  readonly id: string;
  /** The cron pattern, checked with `check` before. */
  readonly pattern: string;
  /**
   * The IANA time zone of the pattern.
   * @see IANA Time Zone Database
   */
  readonly timezone: string;
  /**
   * Called when the job is due, with the time of the pattern (not the time of the call): every
   * pod must give the same time for the same tick.
   */
  due(scheduledAt: Date): void;
}

/** The longest delay of a Node.js timer; a longer one fires at once. */
const MAX_TIMER_MS = 2_147_483_647;

const isPositiveInteger = (value: number | undefined, max: number): boolean =>
  value === undefined || (Number.isInteger(value) && value > 0 && value <= max);

/**
 * Says when the jobs are due (croner, node-cron...), one per process. It only times: the claim,
 * the overlap check, the limits, the context and the record are the scheduler's.
 */
export abstract class SchedulerProvider<N = unknown> extends Provider<N> {
  readonly area = 'scheduler';
  readonly extensions: readonly SchedulerExtension[];
  readonly maxConcurrency: number | undefined;
  readonly shutdownWaitMs: number;
  readonly closeTimeoutMs: number;
  /** How long the start waits for each command channel and extension; `0`: no limit. */
  readonly openTimeoutMs: number;
  readonly heartbeatMs: number;
  readonly storeTimeoutMs: number;
  readonly openRetry: RetryOptions;
  /**
   * The options as the setup gave them, without defaults: what is left out here the scheduler
   * takes from `SchedulerConfig` (`SCHEDULER_*`). The fields above hold the defaults of the code
   * for what is left out.
   */
  readonly options: SchedulerOptions;

  /**
   * Takes the library, the name and the options every timing provider shares.
   * @throws {DeveloperError} `leyyo.scheduler.invalid-options`;
   * `leyyo.util.retry.invalid-options` for a malformed `openRetry`.
   */
  protected constructor(tech: string, name: string | undefined, options: SchedulerOptions = {}) {
    super(tech, name);
    for (const option of [
      'maxConcurrency',
      'shutdownWaitMs',
      'closeTimeoutMs',
      'heartbeatMs',
      'storeTimeoutMs',
    ] as const) {
      const max = option === 'maxConcurrency' ? Number.MAX_SAFE_INTEGER : MAX_TIMER_MS;
      if (!isPositiveInteger(options[option], max)) {
        throw new DeveloperError(
          'leyyo.scheduler.invalid-options',
          `${option} must be a positive integer, at most ${String(max)}`,
          {
            option,
            value: options[option],
            max,
            hint: `${option} is a count or a time in whole milliseconds; zero, negative and fractional values have no meaning, and a Node.js timer longer than ${String(MAX_TIMER_MS)} ms fires at once.`,
            fix: `Give a positive integer: .scheduler({ ${option}: ${option === 'maxConcurrency' ? '4' : '30_000'} }), or leave it out for the default.`,
          },
        );
      }
    }
    const { openTimeoutMs } = options;
    if (
      openTimeoutMs !== undefined &&
      !(Number.isInteger(openTimeoutMs) && openTimeoutMs >= 0 && openTimeoutMs <= MAX_TIMER_MS)
    ) {
      throw new DeveloperError(
        'leyyo.scheduler.invalid-options',
        `openTimeoutMs must be an integer from 0 to ${String(MAX_TIMER_MS)}`,
        {
          option: 'openTimeoutMs',
          value: openTimeoutMs,
          max: MAX_TIMER_MS,
          hint: `openTimeoutMs is a time in whole milliseconds, 0 for no limit; negative and fractional values have no meaning, and a Node.js timer longer than ${String(MAX_TIMER_MS)} ms fires at once.`,
          fix: '.scheduler({ openTimeoutMs: 30_000 }), 0 for no limit, or leave it out for the default.',
        },
      );
    }
    this.options = options;
    this.extensions = options.extensions ?? [];
    this.maxConcurrency = options.maxConcurrency;
    this.shutdownWaitMs = options.shutdownWaitMs ?? 30_000;
    this.closeTimeoutMs = options.closeTimeoutMs ?? 10_000;
    this.openTimeoutMs = openTimeoutMs ?? 30_000;
    this.heartbeatMs = options.heartbeatMs ?? 10_000;
    this.storeTimeoutMs = options.storeTimeoutMs ?? 15_000;
    this.openRetry = options.openRetry ?? DEFAULT_SCHEDULER_OPEN_RETRY;
    retryTool.check(this.openRetry);
  }

  /**
   * Checks a pattern in a time zone, at start.
   * @throws {DeveloperError} `leyyo.scheduler.invalid-pattern`.
   */
  abstract check(pattern: string, timezone: string): void;

  /**
   * The latest time of the pattern after `after` and at or before `before`, in the time zone, or
   * `undefined` when there is none: what `misfirePolicy: 'run-once'` runs at start. A provider
   * that cannot tell the times of a pattern (one that does no timing) leaves it out, and a job
   * with `'run-once'` then stops the start.
   */
  lastDue?(pattern: string, timezone: string, after: Date, before: Date): Date | undefined;

  /**
   * The first time of the pattern after `after`, in the time zone, or `undefined` when there is
   * none: what the preload of a lazy job (`preloadMs`) waits for. A provider that cannot tell the
   * times of a pattern leaves it out, and a lazy job is then imported only when a run is claimed.
   */
  nextDue?(pattern: string, timezone: string, after: Date): Date | undefined;

  /**
   * Whether `at`, cut to the second, is a time of the pattern in the time zone: a pure check that
   * starts no timer, what `scheduler.runTick` asks for each job at the tick of a platform cron. A
   * provider that cannot tell the times of a pattern leaves it out; a tick then runs only the jobs
   * whose pattern is the tick's own `cron`.
   */
  matches?(pattern: string, timezone: string, at: Date): boolean;

  /** Adds a job; called for every job with a pattern before `start`. */
  abstract addJob(job: SchedulerProviderJob): void;

  /** Starts timing the jobs; asynchronous providers resolve when their tasks have started. */
  abstract start(): void | Promise<void>;

  /** Stops timing and awaits any asynchronous task cleanup. */
  abstract stop(): void | Promise<void>;
}

provider.defineArea<SchedulerProvider>({ area: 'scheduler', base: SchedulerProvider });
