import {
  asl,
  BaseError,
  compileHandler,
  DeveloperError,
  logger,
  nameOf,
  provider,
  registry,
  ServiceUnavailableError,
  setupError,
  systemInfo,
  type AnyClass,
  type HandlerPlan,
} from '@leyyo/core';
import {
  DryRunRefusedError,
  JobNotFoundError,
  RunNotFoundError,
  RunNotStuckError,
  RunTimeoutError,
} from './errors.ts';
import { cronCall } from './cron-call.ctx.ts';
import { BaseScheduler, schedulerDef, type JobOptions, type SchedulerContext } from './job.ts';
import type { SchedulerExtension } from './extension.ts';
import type { SchedulerNotifier } from './notifier.ts';
import { SchedulerProvider } from './provider.ts';
import type {
  JobControl,
  JobPause,
  RunError,
  RunRecord,
  SchedulerProgress,
  SchedulerResult,
} from './run.ts';
import { schedulerMetrics } from './metrics.ts';
import { runIds } from './run-ids.ts';
import type { RunStatus } from './run-status.ts';
import type { RunTrigger } from './run-trigger.ts';
import type { SkipReason } from './skip-reason.ts';
import { memorySchedulerStore, type SchedulerStore } from './store.ts';

/** Options of a manual run: `scheduler.trigger(InvoiceScheduler, { payload })`. */
export interface TriggerOptions {
  readonly payload?: unknown;
  /** Only for a job with `canDryRun`. */
  readonly isDryRun?: boolean;
  /** The correlation id of the call that triggered it (e.g. the panel's request). */
  readonly correlationId?: string;
}

/** A manual run that started: its id at once, its record when it ends. */
export interface TriggeredRun {
  readonly runId: string;
  readonly finished: Promise<RunRecord>;
}

/** Options of a pause. */
export interface PauseOptions {
  /** Paused until resumed when left out. */
  readonly until?: Date;
  readonly reason: string;
  /** Who paused it. */
  readonly by?: string;
}

/** What a job is now. */
export interface JobState {
  readonly job: string;
  readonly description?: string;
  readonly pattern?: string;
  readonly timezone: string;
  /** The code's switch (`isEnabled`). */
  readonly isEnabled: boolean;
  readonly pause?: JobPause;
  /** Paused now (a pause without `until`, or one whose `until` has not passed). */
  readonly isPaused: boolean;
  /** The newest run, from the store. */
  readonly last?: RunRecord;
}

/** A page of runs, as lists answer (`pag`). */
export interface RunList {
  readonly items: readonly RunRecord[];
  readonly pagination: { readonly limit: number; readonly offset: number; readonly total: number };
}

/** A job ready to run: worked out once. */
interface MountedJob {
  readonly cls: AnyClass;
  readonly id: string;
  readonly options: JobOptions;
  readonly pattern: string | undefined;
  readonly timezone: string;
  readonly isEnabled: boolean;
  readonly plan: HandlerPlan;
}

/** The settings of the process: the provider's, or the defaults without one. */
interface Settings {
  readonly store: SchedulerStore;
  readonly notifiers: readonly SchedulerNotifier[];
  readonly extensions: readonly SchedulerExtension[];
  readonly maxConcurrency: number | undefined;
  readonly shutdownWaitMs: number;
  readonly heartbeatMs: number;
}

/** A run going on in this process. */
interface ActiveRun {
  record: RunRecord;
  readonly controller: AbortController;
  /** Set once its record is final; a late end changes nothing. */
  isClosed: boolean;
  readonly done: Promise<RunRecord>;
}

const DAY_MS = 86_400_000;
const KEEP_DAYS = 30;
const MESSAGE_LENGTH = 200;

/** Waits for a free place when `maxConcurrency` is set. */
class Slots {
  private _free: number;
  private readonly _waiting: (() => void)[] = [];

  constructor(max: number | undefined) {
    this._free = max ?? Number.POSITIVE_INFINITY;
  }

  get isFull(): boolean {
    return this._free <= 0;
  }

  async take(): Promise<void> {
    if (this._free > 0) {
      this._free--;
      return;
    }
    await new Promise<void>((resolve) => {
      this._waiting.push(resolve);
    });
  }

  give(): void {
    const next = this._waiting.shift();
    if (next === undefined) {
      this._free++;
    } else {
      next();
    }
  }
}

/** What a job's `run` gets: the run's facts, its signal, its progress and its errors. */
class RunContext implements SchedulerContext<unknown> {
  readonly job: string;
  readonly runId: string;
  readonly trigger: RunTrigger;
  readonly scheduledAt: Date;
  readonly startedAt: Date;
  readonly payload: unknown;
  readonly isDryRun: boolean;
  readonly signal: AbortSignal;
  readonly errors: BaseError[] = [];
  readonly refs: (string | undefined)[] = [];
  progress: SchedulerProgress | undefined;
  private readonly _onError: 'stop' | 'continue';

  constructor(record: RunRecord, signal: AbortSignal, onError: 'stop' | 'continue') {
    this.job = record.job;
    this.runId = record.runId;
    this.trigger = record.trigger;
    this.scheduledAt = record.scheduledAt;
    this.startedAt = record.startedAt;
    this.payload = record.payload;
    this.isDryRun = record.isDryRun;
    this.signal = signal;
    this._onError = onError;
  }

  setProgress(progress: SchedulerProgress): void {
    this.progress = progress;
  }

  addError(e: unknown, extra: { readonly ref?: string } = {}): void {
    const error = BaseError.cast(e);
    this.errors.push(error);
    this.refs.push(extra.ref);
    log.warn('run error', error, { job: this.job, runId: this.runId, ref: extra.ref });
    if (this._onError === 'stop') {
      throw error;
    }
  }
}

const log = logger.named('leyyo.scheduler.Scheduler');

/** The short form of an error a record keeps. */
const runErrorOf = (error: BaseError, ref: string | undefined): RunError => ({
  name: error.name,
  message: error.message.slice(0, MESSAGE_LENGTH),
  ...(ref === undefined ? {} : { ref }),
});

/** The time cut to the second: every pod gives the same time for one tick. */
const toSecond = (date: Date): Date => new Date(Math.floor(date.getTime() / 1000) * 1000);

/**
 * The jobs of the process: at start it finds the `@Scheduler` classes, compiles them once and
 * hands the ones with a pattern to the timing provider; each due run is claimed in the store,
 * run in its own `cron` context, recorded and sent to the notifiers.
 */
export class SchedulerEngine {
  private readonly _jobs = new Map<string, MountedJob>();
  private readonly _active = new Set<ActiveRun>();
  private _settings: Settings | undefined;
  private _slots: Slots | undefined;
  private _opened: Promise<void> | undefined;
  private _provider: SchedulerProvider | undefined;
  private _isDraining = false;
  private _lastPurgeAt = 0;

  /**
   * Compiles every job (or the given ones) and checks them; the lifecycle does it when the
   * application gets ready.
   * @throws {DeveloperError} `leyyo.scheduler.duplicate-job`, `leyyo.scheduler.not-a-job`,
   * `leyyo.scheduler.invalid-timezone`, `leyyo.scheduler.no-provider`,
   * `leyyo.scheduler.invalid-pattern` and the errors of `compileHandler`.
   */
  mount(options: { readonly jobs?: readonly AnyClass[] } = {}): void {
    const classes = options.jobs ?? registry.classesBy(schedulerDef);
    for (const cls of classes) {
      const id = nameOf(cls);
      const known = this._jobs.get(id);
      if (known !== undefined && known.cls !== cls) {
        throw setupError(
          'leyyo.scheduler.duplicate-job',
          `Two jobs are known as ${id}; give one of them an @Fqn`,
          { job: id },
        );
      }
      if (known === undefined) {
        this._jobs.set(id, this._compile(cls, id));
      }
    }
    const timed = [...this._jobs.values()].filter((j) => j.isEnabled && j.pattern !== undefined);
    const found = provider.find(SchedulerProvider);
    if (timed.length > 0 && found === undefined) {
      throw setupError(
        'leyyo.scheduler.no-provider',
        'There are jobs with a pattern but no timing provider; attach one, e.g. CronerProvider.create().attach()',
        { jobs: timed.map((j) => j.id) },
      );
    }
    for (const job of timed) {
      found?.check(job.pattern ?? '', job.timezone);
    }
    this._provider = found;
    log.info('jobs', {
      jobs: [...this._jobs.values()].map((j) => ({
        job: j.id,
        pattern: j.pattern,
        timezone: j.timezone,
        isEnabled: j.isEnabled,
      })),
    });
  }

  /** Opens the store and the notifiers, starts timing and runs the start jobs (after `mount`). */
  async start(): Promise<void> {
    await this._open();
    const timing = this._provider;
    if (timing !== undefined) {
      for (const job of this._jobs.values()) {
        if (job.isEnabled && job.pattern !== undefined) {
          timing.addJob({
            id: job.id,
            pattern: job.pattern,
            timezone: job.timezone,
            due: (at) => {
              void this._run(job, 'schedule', toSecond(at), runIds.scheduled(job.id, toSecond(at)));
            },
          });
        }
      }
      timing.start();
    }
    for (const job of this._jobs.values()) {
      if (job.isEnabled && job.options.shouldRunOnStart === true) {
        void this._run(job, 'start', toSecond(new Date()), this._startId(job));
      }
    }
  }

  /**
   * Stops timing, aborts the running runs and waits for them up to `shutdownWaitMs`; a run still
   * going is recorded `interrupted`.
   */
  async drain(): Promise<void> {
    this._isDraining = true;
    this._provider?.stop();
    if (this._opened !== undefined) {
      for (const extension of this._getSettings().extensions) {
        try {
          await extension.close?.();
        } catch (e) {
          log.warn('extension not closed', e, { extension: extension.name });
        }
      }
    }
    const active = [...this._active];
    for (const run of active) {
      run.controller.abort();
    }
    const waitMs = this._getSettings().shutdownWaitMs;
    let timer: NodeJS.Timeout | undefined;
    await Promise.race([
      Promise.allSettled(active.map((r) => r.done)),
      new Promise<void>((resolve) => {
        timer = setTimeout(resolve, waitMs);
      }),
    ]);
    clearTimeout(timer);
    for (const run of this._active) {
      await this._close(run, { status: 'interrupted' });
    }
  }

  /**
   * Runs a job now, with a new run id; the record comes when it ends.
   * @throws {JobNotFoundError} for a class or an id that is no job.
   * @throws {DryRunRefusedError} for a dry run of a job without `canDryRun`.
   * @throws {ServiceUnavailableError} while the application drains.
   */
  trigger(target: AnyClass | string, options: TriggerOptions = {}): TriggeredRun {
    const job = this._find(target);
    if (options.isDryRun === true && job.options.canDryRun !== true) {
      throw new DryRunRefusedError({ job: job.id });
    }
    if (this._isDraining) {
      throw new ServiceUnavailableError('The application is shutting down', { job: job.id });
    }
    const runId = runIds.manual();
    const finished = this._run(job, 'manual', new Date(), runId, options).then(
      (record) => record ?? this._fail(job, runId),
    );
    return { runId, finished };
  }

  /**
   * Pauses a job (its scheduled and start runs are skipped), until a time or until resumed.
   * @throws {JobNotFoundError}
   */
  async pause(target: AnyClass | string, options: PauseOptions): Promise<void> {
    const job = this._find(target);
    await this._open();
    const pause: JobPause = {
      reason: options.reason,
      at: new Date(),
      ...(options.until === undefined ? {} : { until: options.until }),
      ...(options.by === undefined ? {} : { by: options.by }),
    };
    await this._getSettings().store.setControl(job.id, { pause });
    log.info('job paused', { job: job.id, ...pause });
  }

  /**
   * Ends a pause.
   * @throws {JobNotFoundError}
   */
  async resume(target: AnyClass | string): Promise<void> {
    const job = this._find(target);
    await this._open();
    await this._getSettings().store.setControl(job.id, {});
    log.info('job resumed', { job: job.id });
  }

  /**
   * Clears a stuck run (`running` without a fresh heartbeat): it becomes `abandoned`.
   * @throws {RunNotFoundError}
   * @throws {RunNotStuckError} for a finished run, or one whose heartbeat is fresh.
   */
  async clear(runId: string): Promise<RunRecord> {
    await this._open();
    const settings = this._getSettings();
    const record = await settings.store.findRun(runId);
    if (record === undefined) {
      throw new RunNotFoundError({ runId });
    }
    if (
      record.status !== 'running' ||
      (record.heartbeatAt ?? record.startedAt) >= this._staleBefore()
    ) {
      throw new RunNotStuckError({ runId, status: record.status });
    }
    const now = new Date();
    const cleared: RunRecord = {
      ...record,
      status: 'abandoned',
      finishedAt: now,
      durationMs: now.getTime() - record.startedAt.getTime(),
    };
    await settings.store.update(cleared);
    await this._notify('finished', cleared);
    log.info('run cleared', { job: record.job, runId });
    return cleared;
  }

  /**
   * What a job is now: its declaration, its pause and its newest run.
   * @throws {JobNotFoundError}
   */
  async state(target: AnyClass | string): Promise<JobState> {
    const job = this._find(target);
    await this._open();
    const store = this._getSettings().store;
    const control: JobControl = (await store.findControl(job.id)) ?? {};
    const { items } = await store.listRuns(job.id, { limit: 1, offset: 0 });
    const last = items[0];
    return {
      job: job.id,
      timezone: job.timezone,
      isEnabled: job.isEnabled,
      isPaused: this._isPaused(control),
      ...(job.options.description === undefined ? {} : { description: job.options.description }),
      ...(job.pattern === undefined ? {} : { pattern: job.pattern }),
      ...(control.pause === undefined ? {} : { pause: control.pause }),
      ...(last === undefined ? {} : { last }),
    };
  }

  /**
   * The runs of a job, newest first; `limit` 1 to 100 (20 by default), corrected when out of range.
   * @throws {JobNotFoundError}
   */
  async history(
    target: AnyClass | string,
    page: { readonly limit?: number; readonly offset?: number } = {},
  ): Promise<RunList> {
    const job = this._find(target);
    await this._open();
    const limit = Math.min(100, Math.max(1, Math.trunc(page.limit ?? 20)));
    const offset = Math.max(0, Math.trunc(page.offset ?? 0));
    const { items, total } = await this._getSettings().store.listRuns(job.id, { limit, offset });
    return { items, pagination: { limit, offset, total } };
  }

  /** The identities of the jobs mounted so far. */
  get jobs(): readonly string[] {
    return [...this._jobs.keys()];
  }

  /** Forgets the jobs, the runs and the settings, so a test starts again. Only for tests. */
  $testReset(): void {
    this._jobs.clear();
    this._active.clear();
    this._settings = undefined;
    this._slots = undefined;
    this._opened = undefined;
    this._provider = undefined;
    this._isDraining = false;
    this._lastPurgeAt = 0;
  }

  private _compile(cls: AnyClass, id: string): MountedJob {
    if (!(cls.prototype instanceof BaseScheduler)) {
      throw setupError('leyyo.scheduler.not-a-job', `@Scheduler ${id} must extend BaseScheduler`, {
        job: id,
      });
    }
    const [host] = registry.decoratorsOf(cls, { def: schedulerDef });
    const options = (host?.options as JobOptions | undefined) ?? {};
    const timezone = options.timezone ?? process.env['TZ'] ?? 'UTC';
    try {
      new Intl.DateTimeFormat('en', { timeZone: timezone });
    } catch (e) {
      throw DeveloperError.from(e, `Job ${id} has an unknown time zone: ${timezone}`, {
        $code: 'leyyo.scheduler.invalid-timezone',
        job: id,
        timezone,
      });
    }
    const pattern = typeof options.pattern === 'function' ? options.pattern() : options.pattern;
    const isEnabled =
      typeof options.isEnabled === 'function' ? options.isEnabled() : (options.isEnabled ?? true);
    return { cls, id, options, pattern, timezone, isEnabled, plan: compileHandler(cls, 'run') };
  }

  private _find(target: AnyClass | string): MountedJob {
    const id = typeof target === 'string' ? target : nameOf(target);
    const known = this._jobs.get(id);
    if (known !== undefined) {
      return known;
    }
    // A job not mounted yet (before start, or in a test) is compiled when first asked for.
    if (typeof target !== 'string' && registry.has(target, schedulerDef)) {
      const job = this._compile(target, id);
      this._jobs.set(id, job);
      return job;
    }
    throw new JobNotFoundError({ job: id });
  }

  private _getSettings(): Settings {
    if (this._settings === undefined) {
      const timing = provider.find(SchedulerProvider);
      this._settings = {
        store: timing?.store ?? memorySchedulerStore(),
        notifiers: timing?.notifiers ?? [],
        extensions: timing?.extensions ?? [],
        maxConcurrency: timing?.maxConcurrency,
        shutdownWaitMs: timing?.shutdownWaitMs ?? 30_000,
        heartbeatMs: timing?.heartbeatMs ?? 10_000,
      };
      this._slots = new Slots(this._settings.maxConcurrency);
    }
    return this._settings;
  }

  private _open(): Promise<void> {
    this._opened ??= (async () => {
      const settings = this._getSettings();
      await settings.store.open();
      for (const notifier of settings.notifiers) {
        await notifier.open?.();
      }
      for (const extension of settings.extensions) {
        await extension.open();
      }
      log.info('scheduler opened', {
        store: settings.store.name,
        notifiers: settings.notifiers.map((n) => n.name),
        extensions: settings.extensions.map((e) => e.name),
      });
    })();
    return this._opened;
  }

  /** The id of a start run: one per version with a shared store, one per process without a version. */
  private _startId(job: MountedJob): string {
    const version = systemInfo.version;
    if (version === undefined) {
      log.warn('no application version; the start run is claimed per process', { job: job.id });
      return runIds.manual();
    }
    return runIds.start(job.id, version);
  }

  private _staleBefore(): Date {
    return new Date(Date.now() - 3 * this._getSettings().heartbeatMs);
  }

  private _isPaused(control: JobControl): boolean {
    const pause = control.pause;
    return pause !== undefined && (pause.until === undefined || pause.until > new Date());
  }

  /** A record that is not `running`, for skips. */
  private _skipped(base: RunRecord, reason: SkipReason): RunRecord {
    return {
      ...base,
      status: 'skipped',
      skipReason: reason,
      finishedAt: base.startedAt,
      durationMs: 0,
    };
  }

  private async _run(
    job: MountedJob,
    trigger: RunTrigger,
    scheduledAt: Date,
    runId: string,
    options: TriggerOptions = {},
  ): Promise<RunRecord | undefined> {
    if (this._isDraining) {
      return undefined;
    }
    await this._open();
    const settings = this._getSettings();
    const startedAt = new Date();
    const base: RunRecord = {
      job: job.id,
      runId,
      trigger,
      scheduledAt,
      startedAt,
      pod: systemInfo.hostname,
      status: 'running',
      errorCount: 0,
      heartbeatAt: startedAt,
      correlationId: options.correlationId ?? runId,
      isDryRun: options.isDryRun === true,
      timezone: job.timezone,
      ...(options.payload === undefined ? {} : { payload: options.payload }),
      ...(job.pattern === undefined ? {} : { pattern: job.pattern }),
    };
    if (trigger !== 'manual') {
      let control: JobControl | undefined;
      try {
        control = await settings.store.findControl(job.id);
      } catch (e) {
        return this._storeDown(base, e);
      }
      if (control !== undefined && this._isPaused(control)) {
        const skipped = this._skipped(base, 'paused');
        await this._write(skipped);
        await this._notify('finished', skipped);
        return skipped;
      }
    }
    if (this._slots?.isFull === true) {
      log.info('run waits for a free place', { job: job.id, runId });
    }
    await this._slots?.take();
    let outcome;
    try {
      outcome = await settings.store.claim(base, {
        canOverlap: job.options.canOverlap === true,
        staleBefore: this._staleBefore(),
      });
    } catch (e) {
      this._slots?.give();
      return this._storeDown(base, e);
    }
    if (outcome === 'taken') {
      this._slots?.give();
      log.debug('run taken by another pod', { job: job.id, runId });
      return undefined;
    }
    if (outcome === 'overlap') {
      this._slots?.give();
      const skipped = this._skipped(base, 'overlap');
      log.info('run skipped, the previous one is still going', { job: job.id, runId });
      await this._notify('finished', skipped);
      return skipped;
    }
    await this._notify('started', base);
    return this._execute(job, base);
  }

  private async _storeDown(base: RunRecord, e: unknown): Promise<RunRecord> {
    const skipped = this._skipped(base, 'store-down');
    log.error('run skipped, the store cannot be reached', e, { job: base.job, runId: base.runId });
    await this._notify('finished', skipped);
    return skipped;
  }

  private _execute(job: MountedJob, base: RunRecord): Promise<RunRecord> {
    const settings = this._getSettings();
    const controller = new AbortController();
    const ctx = new RunContext(base, controller.signal, job.options.onError ?? 'stop');
    let resolveDone: (record: RunRecord) => void = () => undefined;
    const run: ActiveRun = {
      record: base,
      controller,
      isClosed: false,
      done: new Promise<RunRecord>((resolve) => {
        resolveDone = resolve;
      }),
    };
    this._active.add(run);
    const heartbeat = setInterval(() => {
      run.record = {
        ...run.record,
        heartbeatAt: new Date(),
        ...(ctx.progress === undefined ? {} : { progress: ctx.progress }),
      };
      settings.store.update(run.record).catch((e: unknown) => {
        log.warn('heartbeat not written', e, { job: job.id, runId: base.runId });
      });
    }, settings.heartbeatMs);
    heartbeat.unref();
    let timeout: NodeJS.Timeout | undefined;
    const timeoutMs = job.options.timeoutMs;
    if (timeoutMs !== undefined) {
      timeout = setTimeout(() => {
        const error = new RunTimeoutError({ job: job.id, runId: base.runId, timeoutMs });
        controller.abort(error);
        void this._close(run, { status: 'timeout', error: runErrorOf(error, undefined) }, ctx);
      }, timeoutMs);
      timeout.unref();
    }
    void job.plan
      .invoke(ctx, () => {
        if (asl.isActive) {
          asl.setCorrelationId(base.correlationId);
          // The call fields of the run (`ctx.9`), all or none.
          cronCall.setAll({
            job: base.job,
            runId: base.runId,
            attempt: 1,
            scheduledAt: base.scheduledAt.toISOString(),
          });
        }
      })
      .then(async (result) => {
        clearInterval(heartbeat);
        clearTimeout(timeout);
        if (run.isClosed) {
          log.info('run ended after its record was closed', {
            job: job.id,
            runId: base.runId,
            status: run.record.status,
            isOk: result.ok,
          });
          return;
        }
        const first = ctx.errors[0];
        if (result.ok) {
          const status: RunStatus = first === undefined ? 'success' : 'partial';
          const end = {
            status,
            result: this._resultOf(result.body),
            ...(first === undefined ? {} : { error: runErrorOf(first, ctx.refs[0]) }),
          };
          await this._close(run, end, ctx);
          return;
        }
        const error =
          first === undefined
            ? runErrorOf(result.error, undefined)
            : runErrorOf(first, ctx.refs[0]);
        await this._close(
          run,
          {
            status: controller.signal.aborted && this._isDraining ? 'interrupted' : 'failed',
            error,
          },
          ctx,
          // The error that ended the run counts too, unless it was added with `ctx.addError`.
          ctx.errors.includes(result.error) ? undefined : result.error,
        );
      })
      .finally(() => {
        resolveDone(run.record);
      });
    return run.done;
  }

  private _resultOf(body: unknown): SchedulerResult | undefined {
    if (body === undefined || body === null) {
      return undefined;
    }
    return typeof body === 'object' && !Array.isArray(body)
      ? (body as SchedulerResult)
      : { value: body };
  }

  /** Makes a run's record final, once: writes it, frees its place, notifies. */
  private async _close(
    run: ActiveRun,
    end: { status: RunStatus; result?: SchedulerResult | undefined; error?: RunError },
    ctx?: RunContext,
    endingError?: BaseError,
  ): Promise<void> {
    if (run.isClosed) {
      return;
    }
    run.isClosed = true;
    this._active.delete(run);
    this._slots?.give();
    const finishedAt = new Date();
    const progress = ctx?.progress ?? run.record.progress;
    run.record = {
      ...run.record,
      status: end.status,
      finishedAt,
      durationMs: finishedAt.getTime() - run.record.startedAt.getTime(),
      errorCount: (ctx?.errors.length ?? 0) + (endingError === undefined ? 0 : 1),
      ...(end.result === undefined ? {} : { result: end.result }),
      ...(end.error === undefined ? {} : { error: end.error }),
      ...(progress === undefined ? {} : { progress }),
    };
    await this._write(run.record);
    const errorNames = [
      ...(ctx?.errors ?? []),
      ...(endingError === undefined ? [] : [endingError]),
    ].map((e) => e.name);
    schedulerMetrics.executed(run.record.job, (run.record.durationMs ?? 0) / 1000, errorNames);
    log.info('run finished', {
      job: run.record.job,
      runId: run.record.runId,
      status: run.record.status,
      durationMs: run.record.durationMs,
      errorCount: run.record.errorCount,
      result: run.record.result,
    });
    await this._notify('finished', run.record);
    await this._purge();
  }

  private async _write(record: RunRecord): Promise<void> {
    try {
      await this._getSettings().store.update(record);
    } catch (e) {
      log.error('run record not written', e, { job: record.job, runId: record.runId });
    }
  }

  private async _notify(event: 'started' | 'finished', record: RunRecord): Promise<void> {
    if (event === 'finished') {
      schedulerMetrics.finished(record.job, record.status);
    }
    for (const notifier of this._getSettings().notifiers) {
      try {
        await notifier[event]?.(record);
      } catch (e) {
        log.warn('notification failed', e, { notifier: notifier.name, event, runId: record.runId });
      }
    }
  }

  /** Removes runs older than 30 days, at most once a day, unless a notifier keeps the history. */
  private async _purge(): Promise<void> {
    const settings = this._getSettings();
    const now = Date.now();
    if (
      settings.notifiers.some((n) => n.keepsHistory === true) ||
      now - this._lastPurgeAt < DAY_MS
    ) {
      return;
    }
    this._lastPurgeAt = now;
    try {
      const removed = await settings.store.purge(new Date(now - KEEP_DAYS * DAY_MS));
      if (removed > 0) {
        log.info('old runs removed', { removed });
      }
    } catch (e) {
      log.warn('old runs not removed', e);
    }
  }

  /** A manual run that was not claimed cannot happen (its id is new); reported as a mistake. */
  private _fail(job: MountedJob, runId: string): never {
    throw new DeveloperError(
      'leyyo.scheduler.run-lost',
      `The run ${runId} of ${job.id} was not claimed`,
      {
        job: job.id,
        runId,
      },
    );
  }
}

/** The jobs of the process: `scheduler.trigger(InvoiceScheduler)`, `scheduler.pause(...)`. */
export const scheduler = new SchedulerEngine();
