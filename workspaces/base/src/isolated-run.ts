import {
  asl,
  BaseError,
  callHandler,
  compileHandler,
  developerWarnings,
  isolated,
  lazyRecords,
  logger,
  reviveError,
  type AnyClass,
  type PublicError,
} from '@leyyo/core';
import { cronCall } from './cron-call.ctx.ts';
import type { ErrorMode } from './error-mode.ts';
import type { PreviousRun, SchedulerContext } from './job.ts';
import type { SchedulerProgress } from './run.ts';
import type { RunTrigger } from './run-trigger.ts';
import { FQN } from './leyyo/namespace.ts';

/**
 * What a run of an isolated job (`@Lazy() @Isolated()`) hands its worker: the facts of the run as
 * plain data, from which the worker builds the job's `SchedulerContext`.
 * @internal
 */
export interface IsolatedRunData {
  readonly job: string;
  readonly runId: string;
  readonly trigger: RunTrigger;
  readonly scheduledAt: Date;
  readonly startedAt: Date;
  readonly payload: unknown;
  readonly isDryRun: boolean;
  readonly previous: PreviousRun | undefined;
  /** The fence token of the run's lock; none for a job whose runs may overlap. */
  readonly fence: number | undefined;
  readonly onError: ErrorMode;
  readonly correlationId: string;
  /**
   * The hash of the job's record: the worker compares it with the class it loaded, as the main
   * thread compares a lazy class that it loads itself.
   */
  readonly hash: string | undefined;
}

/**
 * What the worker of an isolated run tells the main thread while the run goes (`isolated.notify`):
 * that the job's `run` begins (a failure after it was logged in the worker), its progress, that its
 * work is done (`ctx.markDone`), and the errors it adds.
 * @internal
 */
export type IsolatedRunNotice =
  | { readonly type: 'started' }
  | { readonly type: 'progress'; readonly progress: SchedulerProgress }
  | { readonly type: 'done' }
  | { readonly type: 'error'; readonly error: PublicError; readonly ref: string | undefined };

/**
 * The answer of an isolated run: the job's result, or the index of the added error that ended it
 * (`onError: 'stop'`), which the main thread has from its notice. Any other failure is thrown.
 * @internal
 */
export type IsolatedRunAnswer =
  { readonly ok: true; readonly body: unknown } | { readonly ok: false; readonly added: number };

const log = logger.named(FQN.of('Scheduler'));

/** The `SchedulerContext` of a run in its worker: its progress and errors go to the main thread. */
class WorkerRunContext implements SchedulerContext<unknown> {
  readonly job: string;
  readonly runId: string;
  readonly trigger: RunTrigger;
  readonly scheduledAt: Date;
  readonly startedAt: Date;
  readonly payload: unknown;
  readonly isDryRun: boolean;
  readonly signal: AbortSignal;
  readonly errors: BaseError[] = [];
  readonly previous: PreviousRun | undefined;
  readonly fence: number | undefined;
  private readonly _onError: ErrorMode;

  constructor(data: IsolatedRunData, signal: AbortSignal) {
    this.job = data.job;
    this.runId = data.runId;
    this.trigger = data.trigger;
    this.scheduledAt = data.scheduledAt;
    this.startedAt = data.startedAt;
    this.payload = data.payload;
    this.isDryRun = data.isDryRun;
    this.previous = data.previous;
    this.fence = data.fence;
    this.signal = signal;
    this._onError = data.onError;
  }

  setProgress(progress: SchedulerProgress): void {
    isolated.notify({ type: 'progress', progress } satisfies IsolatedRunNotice);
  }

  markDone(): void {
    isolated.notify({ type: 'done' } satisfies IsolatedRunNotice);
  }

  addError(e: unknown, extra: { readonly ref?: string } = {}): void {
    const error = BaseError.cast(e);
    this.errors.push(error);
    log.warn('run error', error, { job: this.job, runId: this.runId, ref: extra.ref });
    isolated.notify({
      type: 'error',
      error: error.toPublicJSON(),
      ref: extra.ref,
    } satisfies IsolatedRunNotice);
    if (this._onError === 'stop') {
      throw error;
    }
  }
}

/**
 * Runs a job in its isolated worker, and takes its notices on the main thread.
 * @internal
 */
export interface IsolatedJobRunner {
  /**
   * In the worker: runs `run` of the job class in the `cron` context the worker opened from the
   * caller's, with the run's fields, as the main thread runs a job that is not isolated. `declared`
   * is what the class's `@Scheduler` declares: a record that differs is stale (`leyyo extract` was not
   * run), warned as `leyyo.scheduler.isolated.stale.record`; the run goes on.
   * @throws {BaseError} the error that ended the run, when it was not added with `ctx.addError`.
   */
  run(cls: AnyClass, data: IsolatedRunData, declared: unknown): Promise<IsolatedRunAnswer>;
  /** On the main thread: the error of a notice, revived as its class where it is known. */
  errorOf(notice: Extract<IsolatedRunNotice, { type: 'error' }>): BaseError;
}

class IsolatedJobRunnerImpl implements IsolatedJobRunner {
  async run(cls: AnyClass, data: IsolatedRunData, declared: unknown): Promise<IsolatedRunAnswer> {
    if (data.hash !== undefined && lazyRecords.hashOf('scheduler', declared) !== data.hash) {
      developerWarnings.warn(
        'leyyo.scheduler.isolated.stale.record',
        `The record of ${data.job} is stale: its class declares something else`,
        {
          job: data.job,
          declared,
          hint: 'The scheduler timed the isolated job by its record at start and never loads the class itself; its worker found that the class declares other options, so leyyo extract was not run after they changed.',
          fix: 'Run leyyo extract (npm run dev runs it on every change) and commit src/leyyo/gen/lazy.ts; leyyo extract --check in the commit hook and the CI catches it before.',
        },
      );
    }
    const ctx = new WorkerRunContext(data, isolated.signal ?? new AbortController().signal);
    // The worker opened the `cron` context of the caller; the call joins it, keeping its fields.
    const plan = compileHandler(cls, 'run', { joinScope: true });
    isolated.notify({ type: 'started' } satisfies IsolatedRunNotice);
    const result = await plan.invoke(ctx, () => {
      if (asl.isActive) {
        asl.setCorrelationId(data.correlationId);
        cronCall.setAll({
          job: data.job,
          runId: data.runId,
          attempt: 1,
          scheduledAt: data.scheduledAt.toISOString(),
        });
        callHandler.set('source', data.job);
      }
    });
    if (result.ok) {
      return { ok: true, body: result.body };
    }
    const added = ctx.errors.indexOf(result.error);
    if (added >= 0) {
      return { ok: false, added };
    }
    throw result.error;
  }

  errorOf(notice: Extract<IsolatedRunNotice, { type: 'error' }>): BaseError {
    return reviveError(notice.error);
  }
}

/**
 * The runner of isolated jobs.
 * @internal
 */
export const isolatedJobRunner: IsolatedJobRunner = new IsolatedJobRunnerImpl();
