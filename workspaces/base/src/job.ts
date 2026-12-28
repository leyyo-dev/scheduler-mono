import {
  builtin,
  defineEndpoint,
  defineHost,
  DeveloperError,
  Input,
  RawOutput,
  registry,
  stereotypes,
  type AnyClass,
  type BaseError,
} from '@leyyo/core';
import { isolatedJobRunner, type IsolatedRunAnswer, type IsolatedRunData } from './isolated-run.ts';
import { DeliveryItems, type Delivery } from './delivery.ts';
import { ErrorModeItems, type ErrorMode } from './error-mode.ts';
import { MisfirePolicyItems, type MisfirePolicy } from './misfire-policy.ts';
import type { RunRecord, SchedulerProgress, SchedulerResult } from './run.ts';
import type { RunTrigger } from './run-trigger.ts';
import { FQN } from './leyyo/namespace.ts';

/** Options of `@Scheduler`: the job's declaration in code; nothing remote changes them. */
export interface JobOptions {
  /**
   * The cron pattern; a function is read at start, after the config is loaded. Without one the
   * job runs only on start or when triggered.
   */
  readonly pattern?: string | (() => string);
  /**
   * The IANA time zone of the pattern; env `TZ` by default, else `UTC`.
   * @see IANA Time Zone Database
   */
  readonly timezone?: string;
  /** Runs once when the application is ready: once per deploy with a shared store. */
  readonly shouldRunOnStart?: boolean;
  /** The code's switch; a function allows one per environment. `true` by default. */
  readonly isEnabled?: boolean | (() => boolean);
  /** A run due while the previous one is still going is skipped unless `true`. */
  readonly canOverlap?: boolean;
  /**
   * `ctx.signal` is aborted when it passes and the run ends `timeout` when its job returns; until
   * then it keeps its place and its `running` record, so no other run of the job starts beside it.
   * At most 2 147 483 647 (a Node.js timer).
   */
  readonly timeoutMs?: number;
  /** What `ctx.addError` does; `stop` by default. */
  readonly onError?: ErrorMode;
  /**
   * What happens to a time of the pattern missed while no pod ran the job: `skip` (the default),
   * or `run-once`: the latest missed time runs once at start (trigger `misfire`); needs a shared
   * store and a timing provider that can tell the times of a pattern.
   */
  readonly misfirePolicy?: MisfirePolicy;
  /** The job honours `ctx.isDryRun`; a dry run of a job without it is refused. */
  readonly canDryRun?: boolean;
  /**
   * `at-least-once`: a run whose pod died (its heartbeat stopped for 3 beats), or that a shutdown
   * cut short (`interrupted`, 3 beats after its end), is run again by another pod. Only for a job that may run twice, and only with a shared store; `at-most-once`
   * by default (the user, 2026-11-13).
   */
  readonly delivery?: Delivery;
  /**
   * A run gets the previous run of the job that did not finish in `ctx.previous`, with its last
   * progress, and may go on from its `key`; `false` by default: every run starts from the
   * beginning (the user, 2026-11-13).
   */
  readonly canResume?: boolean;
  /** For people only (logs, reports); nothing depends on it. */
  readonly description?: string;
  /**
   * Only for a lazy job (`@Lazy()`, `scheduler.lazy`): imports the job's file this long before its
   * next time, so the first run does not wait for the import; every pod that times the job imports
   * it then, not only the one that claims the run. `0` (the default) imports it only on the pod
   * that claims a run. Needs a timing provider that can tell the next time of a pattern (`nextDue`:
   * croner, node-cron); without one, and for a job that is not lazy, it is ignored. At most
   * 2 147 483 647.
   */
  readonly preloadMs?: number;
}

/**
 * The declaration of a lazy job (`scheduler.lazy(fqn, options)`): the options of `@Scheduler`, kept
 * outside the class, so the job's file is imported only when a run of it is claimed. Its class has
 * `@Scheduler()` without options; this is the job's one declaration. A job marked `@Lazy()` keeps
 * its options on the class instead (`leyyo extract` records them).
 */
export type LazyJobOptions = JobOptions;

/** The previous run of a job that did not finish, as `ctx.previous` gives it (`canResume`). */
export type PreviousRun = Pick<RunRecord, 'runId' | 'status' | 'startedAt' | 'progress'>;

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
  /**
   * Aborted at `timeoutMs`, at shutdown and by a cancel; long loops check it. A job that took it
   * and returns after a shutdown aborted it ends `interrupted`, not `success`, unless it called
   * `markDone`.
   */
  readonly signal: AbortSignal;
  /** The errors added so far. */
  readonly errors: readonly BaseError[];
  /**
   * With `canResume` only: the previous run of the job that did not finish (`failed`, `timeout`,
   * `interrupted`, `abandoned`, `taken-over`), with its last progress; the job goes on from its
   * `key` as it decides. `undefined` when the newest run finished, or without `canResume`.
   */
  readonly previous: PreviousRun | undefined;
  /**
   * The fence token of the run's lock (`Lease.fence` of `@leyyo/lock`): a number above the fence of
   * every earlier run of the job. A job that writes elsewhere carries it in its writes, and the
   * resource refuses a lower fence than one it already took, so a run that was paused past its
   * lease and replaced cannot write over the newer run. `undefined` for a job whose runs may
   * overlap: it takes no lock.
   */
  readonly fence: number | undefined;
  /** Where the run is; cheap enough to call on every step. */
  setProgress(progress: SchedulerProgress): void;
  /**
   * Says that the work of the run is done, whatever is left in `run` (closing a file, a last log
   * line). A shutdown that cuts the run after it does not make it `interrupted`: it ends `success`
   * (`partial` with added errors, `failed` when it throws), and an at-least-once job is not run
   * again for it. Call it once every write of the run is confirmed. It is not kept in the store: a
   * run whose pod dies before the end of the run is recorded is still taken over.
   */
  markDone(): void;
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

/** The longest delay of a Node.js timer; a longer one fires at once. */
const MAX_TIMER_MS = 2_147_483_647;

const isPositiveInteger = (value: number): boolean => Number.isInteger(value) && value > 0;

/**
 * Checks the options of a job, of `@Scheduler` or of a lazy job (`scheduler.lazy`).
 * @throws {DeveloperError} `leyyo.scheduler.invalid-job`.
 */
export const checkJobOptions = (options: JobOptions | undefined): void => {
  const preloadMs = options?.preloadMs;
  if (
    preloadMs !== undefined &&
    (!Number.isInteger(preloadMs) || preloadMs < 0 || preloadMs > MAX_TIMER_MS)
  ) {
    throw new DeveloperError(
      'leyyo.scheduler.invalid-job',
      `preloadMs must be an integer from 0 to ${String(MAX_TIMER_MS)}`,
      {
        option: 'preloadMs',
        value: preloadMs,
        max: MAX_TIMER_MS,
        hint: 'preloadMs is how long before its next time a lazy job is imported, in whole milliseconds; 0 imports it only when a run of it is claimed.',
        fix: "scheduler.lazy('velo.reports.ReportScheduler', { pattern: '0 3 * * *', preloadMs: 60_000 }), or leave it out.",
      },
    );
  }
  if (
    options?.timeoutMs !== undefined &&
    (!isPositiveInteger(options.timeoutMs) || options.timeoutMs > MAX_TIMER_MS)
  ) {
    throw new DeveloperError(
      'leyyo.scheduler.invalid-job',
      `timeoutMs must be a positive integer, at most ${String(MAX_TIMER_MS)}`,
      {
        option: 'timeoutMs',
        value: options.timeoutMs,
        max: MAX_TIMER_MS,
        hint: `timeoutMs is how long a run may take before its signal is aborted, in whole milliseconds; a Node.js timer longer than ${String(MAX_TIMER_MS)} ms (about 24.8 days) fires at once.`,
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
  if (options?.delivery !== undefined && !DeliveryItems.includes(options.delivery)) {
    throw new DeveloperError(
      'leyyo.scheduler.invalid-job',
      'delivery is at-most-once or at-least-once',
      {
        option: 'delivery',
        value: options.delivery,
        hint: `delivery says what happens to a run whose pod died: ${DeliveryItems.join(' or ')}.`,
        fix: "@Scheduler({ pattern: '0 3 * * *', delivery: 'at-least-once' }) for an idempotent job, or leave it out.",
      },
    );
  }
  if (options?.misfirePolicy !== undefined && !MisfirePolicyItems.includes(options.misfirePolicy)) {
    throw new DeveloperError('leyyo.scheduler.invalid-job', 'misfirePolicy is skip or run-once', {
      option: 'misfirePolicy',
      value: options.misfirePolicy,
      hint: `misfirePolicy says what happens to a time missed while the process was down; the policies: ${MisfirePolicyItems.join(', ')}.`,
      fix: "@Scheduler({ pattern: '0 3 * * *', misfirePolicy: 'run-once' }), or leave it out to skip.",
    });
  }
};

/** The host decorator of jobs. */
export const schedulerDef = builtin(FQN.of('Scheduler'), () =>
  defineHost<JobOptions | undefined>({
    fqn: FQN.of('Scheduler'),
    context: 'cron',
    stereotype: 'scheduler',
    validate: checkJobOptions,
  }),
);

/** The endpoint of a job: `run` of `BaseScheduler`. */
const runDef = builtin(FQN.of('Run'), () =>
  defineEndpoint({ fqn: FQN.of('Run'), context: 'cron' }),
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
 * Base of every job: `R` is what `run` returns, any object type (an interface too, which
 * `SchedulerResult`'s index signature would refuse), `P` the payload of a manual trigger. A job is
 * known by its class's FQN.
 */
export class BaseScheduler<R extends object = SchedulerResult, P = undefined> {
  /**
   * The job's work; every job writes it.
   * @throws {DeveloperError} `leyyo.scheduler.run-not-written` when the job does not.
   */
  // The input is the run's `SchedulerContext`, built by the engine, never data from outside; the
  // result is free on purpose (`SchedulerResult`), kept in the run record as it is. Every job
  // that overrides `run` takes both from here.
  @runDef.decorate()
  @Input('unknown')
  @RawOutput()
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

  /**
   * Runs `run` in the isolated worker of a job of `@Lazy() @Isolated()`: the scheduler calls it
   * through `isolated.entry(fqn, url)` with the run's facts; never override or call it.
   * @internal
   */
  runIsolated(data: IsolatedRunData): Promise<IsolatedRunAnswer> {
    const cls = this.constructor as AnyClass;
    const [host] = registry.decoratorsOf(cls, { def: schedulerDef });
    return isolatedJobRunner.run(cls, data, host?.options ?? {});
  }
}
