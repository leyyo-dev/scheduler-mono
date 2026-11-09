import {
  builtin,
  defineEndpoint,
  defineHost,
  DeveloperError,
  stereotypes,
  type BaseError,
} from '@leyyo/core';
import { ErrorModeItems, type ErrorMode } from './error-mode.ts';
import { MisfirePolicyItems, type MisfirePolicy } from './misfire-policy.ts';
import type { SchedulerProgress, SchedulerResult } from './run.ts';
import type { RunTrigger } from './run-trigger.ts';

/** Options of `@Scheduler`: the job's declaration in code; nothing remote changes them. */
export interface JobOptions {
  /**
   * The cron pattern; a function is read at start, after the config is loaded. Without one the
   * job runs only on start or when triggered.
   */
  readonly pattern?: string | (() => string);
  /** The IANA time zone of the pattern; env `TZ` by default, else `UTC`. */
  readonly timezone?: string;
  /** Runs once when the application is ready: once per deploy with a shared store. */
  readonly shouldRunOnStart?: boolean;
  /** The code's switch; a function allows one per environment. `true` by default. */
  readonly isEnabled?: boolean | (() => boolean);
  /** A run due while the previous one is still going is skipped unless `true`. */
  readonly canOverlap?: boolean;
  /** `ctx.signal` is aborted when it passes and the run ends `timeout`. */
  readonly timeoutMs?: number;
  /** What `ctx.addError` does; `stop` by default. */
  readonly onError?: ErrorMode;
  /** What happens to a time missed while every pod was down; `skip`. */
  readonly misfirePolicy?: MisfirePolicy;
  /** The job honours `ctx.isDryRun`; a dry run of a job without it is refused. */
  readonly canDryRun?: boolean;
  /** For people only (logs, reports); nothing depends on it. */
  readonly description?: string;
}

/** What a job's `run` gets. */
export interface SchedulerContext<P = undefined> {
  /** The job's identity: its class's FQN. */
  readonly job: string;
  readonly runId: string;
  readonly trigger: RunTrigger;
  /** The time of the pattern (UTC), or of a start or manual trigger. */
  readonly scheduledAt: Date;
  readonly startedAt: Date;
  /** Given by a manual trigger. */
  readonly payload: P | undefined;
  /** The job itself writes nothing when it is set; only a job with `canDryRun` gets it. */
  readonly isDryRun: boolean;
  /** Aborted at `timeoutMs`, at shutdown and by a cancel; long loops check it. */
  readonly signal: AbortSignal;
  /** The errors added so far. */
  readonly errors: readonly BaseError[];
  /** Where the run is; cheap enough to call on every step. */
  setProgress(progress: SchedulerProgress): void;
  /**
   * Adds an error of one item and logs it. With `onError: 'stop'` it throws the error, which
   * ends the run `failed`; with `'continue'` the run goes on and ends `partial`.
   */
  addError(e: unknown, extra?: { readonly ref?: string }): void;
}

declare module '@leyyo/core' {
  interface StereotypeMap {
    /** A class of `@Scheduler`: a job run on a schedule, in a `cron` context. */
    scheduler: true;
  }
}

// The registry is global: a module reloaded in a test finds the stereotype already there.
if (!stereotypes.has('scheduler')) {
  stereotypes.define('scheduler', {
    description: 'A job run on a schedule',
    suffix: 'scheduler',
    overrides: ['service', 'host'],
  });
}

const isPositiveInteger = (value: number): boolean => Number.isInteger(value) && value > 0;

/** The host decorator of jobs. */
export const schedulerDef = builtin('leyyo.scheduler.Scheduler', () =>
  defineHost<JobOptions | undefined>({
    fqn: 'leyyo.scheduler.Scheduler',
    context: 'cron',
    stereotype: 'scheduler',
    validate: (options) => {
      if (options?.timeoutMs !== undefined && !isPositiveInteger(options.timeoutMs)) {
        throw new DeveloperError(
          'leyyo.scheduler.invalid-job',
          'timeoutMs must be a positive integer',
          {
            option: 'timeoutMs',
            value: options.timeoutMs,
            hint: 'timeoutMs is how long a run may take before its signal is aborted, in whole milliseconds.',
            fix: "Give a positive integer, e.g. @Scheduler({ pattern: '0 3 * * *', timeoutMs: 60_000 }), or leave it out for no timeout.",
          },
        );
      }
      if (options?.onError !== undefined && !ErrorModeItems.includes(options.onError)) {
        throw new DeveloperError('leyyo.scheduler.invalid-job', 'onError is stop or continue', {
          option: 'onError',
          value: options.onError,
          hint: `onError says what a run does after ctx.addError(...): ${ErrorModeItems.join(' or ')}.`,
          fix: "@Scheduler({ pattern: '0 3 * * *', onError: 'continue' }), or leave it out for the default.",
        });
      }
      if (
        options?.misfirePolicy !== undefined &&
        !MisfirePolicyItems.includes(options.misfirePolicy)
      ) {
        throw new DeveloperError('leyyo.scheduler.invalid-job', 'misfirePolicy is skip', {
          option: 'misfirePolicy',
          value: options.misfirePolicy,
          hint: `misfirePolicy says what happens to a time missed while the process was down; the policies supported so far: ${MisfirePolicyItems.join(', ')}.`,
          fix: "@Scheduler({ pattern: '0 3 * * *', misfirePolicy: 'skip' }), or leave it out.",
        });
      }
    },
  }),
);

/** The endpoint of a job: `run` of `BaseScheduler`. */
const runDef = builtin('leyyo.scheduler.Run', () =>
  defineEndpoint({ fqn: 'leyyo.scheduler.Run', context: 'cron' }),
);

/**
 * A job: a class that extends `BaseScheduler` and is run on its pattern, on start or when
 * triggered, in a `cron` context. Jobs are injectable.
 * ```ts
 * @Scheduler({ pattern: '0 3 * * *', onError: 'continue' })
 * export class InvoiceScheduler extends BaseScheduler<InvoiceRunInfo> { ... }
 * ```
 */
export const Scheduler = schedulerDef.factory((options?: JobOptions) =>
  schedulerDef.decorate(options),
);

/**
 * Base of every job: `R` is what `run` returns, `P` the payload of a manual trigger. A job is
 * known by its class's FQN.
 */
export class BaseScheduler<R extends SchedulerResult = SchedulerResult, P = undefined> {
  /**
   * The job's work; every job writes it.
   * @throws {DeveloperError} `leyyo.scheduler.run-not-written` when the job does not.
   */
  @runDef.decorate()
  run(ctx: SchedulerContext<P>): Promise<R> {
    throw new DeveloperError(
      'leyyo.scheduler.run-not-written',
      `${this.constructor.name} does not write run(ctx)`,
      {
        target: this.constructor.name,
        job: ctx.job,
        hint: "BaseScheduler.run is the job's work; the base has none, so every job overrides it.",
        fix: `class ${this.constructor.name} extends BaseScheduler {\n  override async run(ctx: SchedulerContext) {\n    return {};\n  }\n}`,
      },
    );
  }
}
