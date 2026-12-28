import { AsyncLocalStorage } from 'node:async_hooks';
import {
  asl,
  backgroundWork,
  callHandler,
  BaseError,
  CommonConfig,
  compileHandler,
  config,
  container as globalContainer,
  DeveloperError,
  developerWarnings,
  HookSet,
  hubSigning,
  isHookTransport,
  isolated,
  IsolatedAbortedError,
  IsolatedTimeoutError,
  IsolatedWorkerError,
  lazyHost,
  lazyRecords,
  logger,
  nameOf,
  propagation,
  provider,
  registry,
  resolveForward,
  resolveOriginal,
  ServiceUnavailableError,
  setupError,
  systemInfo,
  type AnyClass,
  type CompileOptions,
  type Container,
  type HandlerPlan,
  type HookTransport,
  type IsolatedTarget,
  type LazyHost,
  type LazyRecord,
  type StopWork,
  testResets,
  timeLimits,
} from '@leyyo/core';
import { LockHeldError, locks, type Lease } from '@leyyo/lock';
import { retryTool, type RetryOptions } from '@leyyo/util-retry';
import {
  SCHEDULER_COMMAND_CHANNELS,
  schedulerCommandRouter,
  SchedulerCommandsImpl,
  type SchedulerCommands,
} from './commands.ts';
import { DryRunRefusedError } from './dry-run-refused.error.ts';
import { JobNotFoundError } from './job-not-found.error.ts';
import { JobRunCancelledError } from './job-run-cancelled.error.ts';
import { RunLeaseLostError } from './run-lease-lost.error.ts';
import { RunNotActiveError } from './run-not-active.error.ts';
import { RunNotFoundError } from './run-not-found.error.ts';
import { RunNotStuckError } from './run-not-stuck.error.ts';
import { RunTimeoutError } from './run-timeout.error.ts';
import { cronCall } from './cron-call.ctx.ts';
import { isolatedJobRunner, type IsolatedRunData, type IsolatedRunNotice } from './isolated-run.ts';
import {
  BaseScheduler,
  checkJobOptions,
  schedulerDef,
  type JobOptions,
  type LazyJobOptions,
  type PreviousRun,
  type SchedulerContext,
} from './job.ts';
import type { SchedulerExtension } from './extension.ts';
import type { JobDeclaration, SchedulerHook, SchedulerHookOptions } from './hook.ts';
import type { JobControlAction } from './job-control-action.ts';
import { DEFAULT_SCHEDULER_OPEN_RETRY, SchedulerProvider } from './provider.ts';
import { SchedulerConfig } from './config/scheduler.config.ts';
import type {
  JobChange,
  JobControl,
  JobPause,
  JobSwitch,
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
import { schedulers } from './schedulers.ts';
import type { ClaimOutcome, SchedulerStore } from './store.ts';
import { FQN } from './leyyo/namespace.ts';

/** Options of a manual run: `scheduler.trigger(InvoiceScheduler, { payload })`. */
export interface TriggerOptions {
  readonly payload?: unknown;
  /** Only for a job with `canDryRun`. */
  readonly isDryRun?: boolean;
  /** The correlation id of the call that triggered it (e.g. the panel's request). */
  readonly correlationId?: string;
  /** Who triggered it; kept as the run's `triggeredBy`. */
  readonly by?: string;
}

/** What a run is started with inside the engine: a trigger's options, and the run it takes over. */
interface RunOptions extends TriggerOptions {
  /** The run of a dead pod, or a cut one, this run does again (`delivery: 'at-least-once'`). */
  readonly takeover?: RunRecord;
  /**
   * The context of the call that triggered the run, as the headers of an outgoing call
   * (`propagation.toHeaders`: the language, the caller, the trace): read into the run as a trusted
   * inbound call (scheduler-317). Kept in memory only, never in the run's record.
   */
  readonly carried?: Readonly<Record<string, string>>;
  /** Opens the store only, not the extensions (`runDue`). */
  readonly isStoreOnly?: boolean;
  /**
   * Cutoff for starting work during a platform tick, on the monotonic clock (`performance.now()`),
   * so a step of the wall clock cannot reopen a closed start window.
   */
  readonly deadlineAt?: number | undefined;
}

/** The statuses of a run that did not finish its work; `canResume` goes on from them. */
const UNFINISHED: ReadonlySet<RunStatus> = new Set([
  'failed',
  'timeout',
  'interrupted',
  'abandoned',
  'taken-over',
]);

/** A manual run that started: its id at once, its record when it ends. */
export interface TriggeredRun {
  readonly runId: string;
  readonly finished: Promise<RunRecord>;
}

/**
 * What a tick did (`scheduler.runTick`): the minute it stood for, the jobs due then and the runs of
 * this process.
 */
export interface TickRound {
  /** The tick's time cut to the minute: the scheduled time of its runs. */
  readonly at: Date;
  /** The jobs due at the tick, by identity; each is claimed, so it runs on one process. */
  readonly due: readonly string[];
  /**
   * The records of the runs this process ran or skipped at the tick (paused, disabled, stopped,
   * an overlap), the takeovers of its beat among them; a run another process claimed is left out.
   */
  readonly records: readonly RunRecord[];
}

/** Options of a pause. */
export interface PauseOptions {
  /** Paused at once when left out. */
  readonly from?: Date;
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
  /** Paused now (a pause whose `from` has come and whose `until` has not passed). */
  readonly isPaused: boolean;
  /** The remote `disable`; the code's `isEnabled: false` wins over it. */
  readonly disabled?: JobSwitch;
  readonly isDisabled: boolean;
  /** Set by `stopAll`. */
  readonly stopped?: JobSwitch;
  readonly isStopped: boolean;
  /** Timed changes not done yet, earliest first. */
  readonly changes: readonly JobChange[];
  /**
   * Lazy: marked `@Lazy()` (mounted from its record) or declared with `scheduler.lazy`; its file is
   * imported when a run of it is claimed.
   */
  readonly isLazy: boolean;
  /**
   * Whether its class is loaded in this process; always `true` for a job that is not lazy, and
   * `false` for an isolated one, whose class only its workers load.
   */
  readonly isLoaded: boolean;
  /**
   * Isolated: marked `@Lazy() @Isolated()`; each run imports its class in a worker thread of its
   * own, terminated after the run, so the process never keeps the class or its imports.
   */
  readonly isIsolated: boolean;
  /** The newest run, from the store. */
  readonly last?: RunRecord;
}

/** A page of runs, as lists answer (`pag`). */
export interface RunList {
  readonly items: readonly RunRecord[];
  readonly pagination: { readonly limit: number; readonly offset: number; readonly total: number };
}

/** How the `run` of a job ended, in this process or in its isolated worker. */
type RunOutcome =
  { readonly ok: true; readonly body: unknown } | { readonly ok: false; readonly error: BaseError };

/** The class of a job and its compiled `run`. */
interface LoadedJob {
  readonly cls: AnyClass;
  readonly plan: HandlerPlan;
}

/** What a job declares, worked out once: from `@Scheduler`, or from `scheduler.lazy`. */
interface JobDeclared {
  readonly options: LazyJobOptions;
  readonly pattern: string | undefined;
  readonly timezone: string;
  readonly isEnabled: boolean;
}

/** A job ready to run: worked out once. */
interface MountedJob extends JobDeclared {
  readonly id: string;
  /** Declared with `scheduler.lazy`: its class is loaded by its FQN when a run is claimed. */
  readonly isLazy: boolean;
  /** Set at mount for a job of `@Scheduler`; `undefined` for a lazy job. */
  readonly eager: LoadedJob | undefined;
  /**
   * The declaration of a lazy job (`lazyHost` of `@leyyo/core`): it loads the class once, concurrent
   * runs sharing the load, and forgets a failed load, so the next run tries again.
   */
  readonly lazy: LazyHost<LoadedJob> | undefined;
  /**
   * The class of a job of `@Lazy() @Isolated()` (its record says `isolated`): every run goes to a
   * worker (`isolated.entry`), and this process never imports the class.
   */
  readonly isolated: IsolatedTarget | undefined;
}

/** A lazy job declared with `scheduler.lazy`, mounted with the others. */
interface LazyJob {
  readonly options: LazyJobOptions;
  readonly host: LazyHost<LoadedJob>;
}

/** The settings of the process: the provider's, or the defaults without one. */
interface Settings {
  readonly store: SchedulerStore;
  readonly extensions: readonly SchedulerExtension[];
  readonly maxConcurrency: number | undefined;
  readonly shutdownWaitMs: number;
  readonly closeTimeoutMs: number;
  readonly openTimeoutMs: number;
  readonly heartbeatMs: number;
  readonly storeTimeoutMs: number;
  readonly openRetry: RetryOptions;
}

/** The opening of an extension, kept until it is closed. */
interface ExtensionOpening {
  readonly promise: Promise<void>;
  state: 'opening' | 'open' | 'failed';
  /** Whether a wait for it timed out: its end is logged. */
  isLate: boolean;
}

/** A run going on in this process. */
interface ActiveRun {
  record: RunRecord;
  readonly ctx: RunContext;
  readonly controller: AbortController;
  /** The progress last sent to the hooks, as JSON. */
  lastProgress?: string;
  /** Set once its record is final; a late end changes nothing. */
  isClosed: boolean;
  /**
   * How the run ends, set by a timeout or a cancel: the job keeps its place (and its `running`
   * record, with heartbeats) until it really ends, then the record gets this status.
   */
  ending?: { readonly status: RunStatus; readonly error?: RunError };
  /** Closes the record at a timeout or a cancel without waiting: the one job mode (`runDue`). */
  readonly shouldCloseAtEnding: boolean;
  readonly done: Promise<RunRecord>;
  /** Writes the heartbeat while the run goes on and while its final record is being written. */
  heartbeat?: NodeJS.Timeout;
  /** The heartbeat on its way to the store; the next beat is skipped until it is written. */
  beat?: Promise<void> | undefined;
  /** The writes of the run's record, one after the other: a heartbeat never crosses the end. */
  writes: Promise<void>;
  /** How many writes of `writes` are not done yet. */
  inFlight: number;
  /** The last `running` record: what the heartbeat writes while the final record is retried. */
  alive?: RunRecord;
  /** Closes the run when its job ignores the aborted signal (`_end`); cancels that close. */
  grace?: StopWork;
  /** When the store last took a write of the run (its claim, then every heartbeat), in epoch ms. */
  lastBeatAt: number;
  /**
   * The lock `scheduler:running:<job>` of a job that cannot overlap, on a store without an overlap
   * check of its own (`hasOverlapCheck: false`): renewed every beat, freed when the record is final.
   */
  lease?: Lease;
}

const DAY_MS = 86_400_000;
const MINUTE_MS = 60_000;
const STARTUP_POLL_MS = 100;
/** The longest delay of a Node.js timer; a longer one fires at once. */
const MAX_TIMER_MS = 2_147_483_647;
/** The reason of a pause a timed `deactivate` sets without one. */
const TIMED_REASON = 'timed change';
const KEEP_DAYS = 30;
const MESSAGE_LENGTH = 200;
/** The key prefix of the lock of a job that cannot overlap: `scheduler:running:<job>`. */
const OVERLAP_LOCK_PREFIX = 'scheduler:running:';
/**
 * The tries of a run's final write (`retryTool` of `@leyyo/util-retry`): 5 tries over about 30
 * seconds, waiting 2, 4, 8 and 16 seconds. A record left `running` would be taken over by another
 * pod (`at-least-once`) and its job run again. Without jitter: the heartbeat keeps the record
 * fresh between the tries, and `drainBudgetMs` counts the waits as they are.
 */
const FINAL_WRITE_RETRY: RetryOptions = {
  times: 4,
  delayMs: 2_000,
  maxDelayMs: 16_000,
  jitter: 'none',
};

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
  readonly errors: BaseError[] = [];
  readonly refs: (string | undefined)[] = [];
  progress: SchedulerProgress | undefined;
  readonly previous: PreviousRun | undefined;
  readonly fence: number | undefined;
  /** Whether the job took its signal: only then can it have stopped early because of it. */
  hasReadSignal = false;
  /** Whether the job said its work is done: a shutdown after it cuts nothing. */
  isDone = false;
  private readonly _signal: AbortSignal;
  private readonly _onError: 'stop' | 'continue';

  constructor(
    record: RunRecord,
    signal: AbortSignal,
    onError: 'stop' | 'continue',
    previous: PreviousRun | undefined,
    fence: number | undefined,
  ) {
    this.fence = fence;
    this.job = record.job;
    this.runId = record.runId;
    this.trigger = record.trigger;
    this.scheduledAt = record.scheduledAt;
    this.startedAt = record.startedAt;
    this.payload = record.payload;
    this.isDryRun = record.isDryRun;
    this._signal = signal;
    this._onError = onError;
    this.previous = previous;
  }

  get signal(): AbortSignal {
    this.hasReadSignal = true;
    return this._signal;
  }

  setProgress(progress: SchedulerProgress): void {
    this.progress = progress;
  }

  markDone(): void {
    this.isDone = true;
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

/**
 * The commands one pod of the service runs (a trigger, a clear); every other command reaches
 * every pod (`broadcast`): the controls hold also with a store in memory, and only the pod of a
 * run can cancel it. The broker plug splits them the same way.
 */
const SHARED_COMMANDS: ReadonlySet<string> = new Set([
  SCHEDULER_COMMAND_CHANNELS.triggerJob,
  SCHEDULER_COMMAND_CHANNELS.clearRun,
]);

const log = logger.named(FQN.of('Scheduler'));

/** The short form of an error a record keeps. */
const runErrorOf = (error: BaseError, ref: string | undefined): RunError => ({
  name: error.name,
  message: error.message.slice(0, MESSAGE_LENGTH),
  ...(ref === undefined ? {} : { ref }),
});

/** The time cut to the second: every pod gives the same time for one tick. */
const toSecond = (date: Date): Date => new Date(Math.floor(date.getTime() / 1000) * 1000);

/** A cron pattern with its fields joined by one space, to compare two patterns. */
const fieldsOf = (pattern: string): string => pattern.trim().split(/\s+/).join(' ');

/** `{ by }` when given, else nothing. */
const byOf = (by: string | undefined): { readonly by?: string } => (by === undefined ? {} : { by });

/** `{ reason }` when given, else nothing. */
const reasonOf = (reason: string | undefined): { readonly reason?: string } =>
  reason === undefined ? {} : { reason };

/** A control being changed: a part set to `undefined` is removed. */
type ControlDraft = { readonly [K in keyof JobControl]?: JobControl[K] | undefined };

/** A control without empty parts, so a cleared one reads back as `{}`. */
const tidy = (control: ControlDraft): JobControl => ({
  ...(control.pause === undefined ? {} : { pause: control.pause }),
  ...(control.disabled === undefined ? {} : { disabled: control.disabled }),
  ...(control.stopped === undefined ? {} : { stopped: control.stopped }),
  ...(control.changes === undefined || control.changes.length === 0
    ? {}
    : { changes: [...control.changes].sort((a, b) => a.at.getTime() - b.at.getTime()) }),
});
/**
 * The jobs of the process: at start it finds the `@Scheduler` classes, compiles them once and
 * hands the ones with a pattern to the timing provider; each due run is claimed in the store,
 * run in its own `cron` context, recorded and sent to the hooks. It takes its commands through
 * `commands` (`SchedulerCommands`) and from the transports attached with `hook(...)`.
 */
export interface SchedulerEngine {
  /**
   * Attaches a hook (leyyo/common-mono's `docs/hooks.md`): a `SchedulerHook`, or a transport whose
   * `send` takes every event on `scheduler.{event}` and whose command channels
   * (`scheduler.trigger-job`, ...) the scheduler consumes from its start until it drains. Only the
   * application attaches.
   * @throws {DeveloperError} `leyyo.core.pool.attach-in-construction`,
   * `leyyo.core.pool.attach-from-package`.
   */
  hook(value: SchedulerHook | HookTransport, options?: SchedulerHookOptions): void;
  /**
   * Declares a lazy job: a job known by the FQN of its class, whose file is imported only when a
   * run of it is claimed (or `preloadMs` before its next time), never at start. The FQN is an
   * entry of a unit (`defineUnit` of `@leyyo/core`), loaded through `catalog.resolve`; the class
   * has `@Fqn(fqn)` and `@Scheduler()` without options, since this is the job's one declaration.
   * Called before the application gets ready (where the units are defined). Every member of
   * `scheduler` takes the FQN of a lazy job never loaded: `state`, `history`, `pause`, `trigger`.
   * Loaded code stays until the process ends.
   * ```ts
   * scheduler.lazy('velo.reports.ReportScheduler', { pattern: '0 3 * * *', timeoutMs: 600_000 });
   * ```
   * @throws {DeveloperError} `leyyo.scheduler.invalid-job` for a malformed FQN or option;
   * `leyyo.scheduler.duplicate-job` for an FQN declared or mounted already;
   * `leyyo.scheduler.lazy-after-start` once the scheduler started.
   */
  lazy(fqn: string, options?: LazyJobOptions): void;
  /** The commands of the scheduler, with jobs by identity and ISO times: one path for every caller. */
  readonly commands: SchedulerCommands;
  /**
   * Runs the data of a command channel (`scheduler.pause-job`, ...) through `commands`: what the
   * transports and the broker plug hand over. With `HUB_VERIFY_KEY` (or `HUB_SIGNING_KEY`) set, a
   * command not signed by the central application is dropped (`hubSigning`, as the hub areas);
   * without a key every command is dropped in production (`hubSigning.isKeyRequired`), which the
   * start says once;
   * `stop-all`, `start-all` and `trigger-job` without a `service` are dropped; malformed data is
   * dropped; a job or a run this process does not have is skipped.
   * @throws {DeveloperError} for a malformed hub key.
   */
  runCommand(channel: string, data: unknown): Promise<void>;
  /**
   * Compiles the jobs (`jobs`, or else every `@Scheduler` class of `container`, the global one by
   * default) and checks them; the lifecycle does it when the application gets ready, with the
   * container of the application, so an application with its own `classes` times only its own
   * jobs, and their instances (also of the lazy jobs, once loaded) come from that container.
   * A lazy job (`lazy`) is mounted from its declaration: its pattern is checked and nothing is
   * imported.
   * @throws {DeveloperError} `leyyo.scheduler.duplicate-job`, `leyyo.scheduler.not-a-job`,
   * `leyyo.scheduler.invalid-timezone`, `leyyo.scheduler.no-provider`,
   * `leyyo.scheduler.invalid-pattern`, `leyyo.scheduler.lazy-without-unit`,
   * `leyyo.scheduler.lazy-declared-twice` and the errors of `compileHandler`.
   */
  mount(options?: { readonly jobs?: readonly AnyClass[]; readonly container?: Container }): void;
  /**
   * Whether the process has a scheduler to start: a job (`@Scheduler`, mounted) or a timing
   * provider (attached with its setup). A process that only imports the package (to read
   * `SCHEDULER_COMMAND_CHANNELS` or the command types) has neither, and `start` starts nothing.
   */
  readonly isConfigured: boolean;
  /**
   * Opens the store and the extensions, starts timing, announces the jobs to the hooks, consumes
   * the command channels of the transports and runs the start jobs (after `mount`). Without a job
   * and without a timing provider (`isConfigured`) it starts nothing: no store, no timer, no
   * heartbeat, no event, no command channel. With the lifecycle's predicate, timing and transport
   * setup can complete before startup, while claims and command handling wait for startup to succeed.
   */
  start(isStartupComplete?: () => boolean): Promise<void>;
  /**
   * Runs a job as the run of its pattern at a time and waits for it to end: for a trigger from
   * outside the process, which times nothing itself (a Kubernetes CronJob,
   * `@leyyo/scheduler-k8s`). It is claimed like every scheduled run, so a time sent twice runs
   * once; the control is read first (paused, disabled, stopped skip it), and a job the code
   * disables is skipped (`disabled`). It opens the store, not the extensions: a process started
   * for one job takes no commands.
   * @returns Its record; `undefined` when another process has the time.
   * @throws {JobNotFoundError} for a class or an id that is no job.
   */
  runDue(target: AnyClass | string, scheduledAt: Date): Promise<RunRecord | undefined>;
  /**
   * Runs every job due at the tick of a platform cron, and waits for the runs: for a process that
   * times nothing itself (an edge isolate, a function), called by the scheduled entry point with
   * the time of the tick and the pattern that fired. The tick stands for its minute (`at` cut to
   * the minute; platform crons tick at most once a minute): a job is due when the timing
   * provider's `matches` says its pattern, in its own time zone, has that minute's first second.
   * A provider without `matches` runs only the jobs whose pattern is `cron` (fields compared, the
   * platform's time zone taken as the job's). Each run is the scheduled run of that minute, with
   * its run id and claim, so a tick sent twice, a second pod, or a timer of the same minute runs
   * it once; the control is read first (paused, disabled, stopped are skipped) and a lazy job is
   * imported after its claim. A job the code disables is not due. The tick is also one beat of
   * the process: the `beat` event, and the takeover of dead runs (`delivery: 'at-least-once'`),
   * awaited too. Like `runDue` it opens the store only, never the extensions; jobs not mounted yet
   * are mounted first. Drain and the optional deadline stop new runs from starting.
   * @throws {DeveloperError} `leyyo.scheduler.invalid-tick` for a time that is no date;
   * `leyyo.scheduler.tick-not-supported` when the provider has no `matches` and no `cron` is
   * given; the errors of `mount`.
   */
  runTick(at: Date, cron?: string, deadline?: Date): Promise<TickRound>;
  /**
   * Stops timing, aborts the running runs and waits for them up to `shutdownWaitMs`; a run still
   * going is recorded `interrupted`. Meanwhile the command channels and the extensions stop, each
   * within `closeTimeoutMs`; one that takes longer is logged and left behind, so a broker that
   * does not answer never keeps the runs going or holds the drain. An extension still opening is
   * closed when its opening ends; a command channel consumed after the drain is stopped at once.
   */
  drain(): Promise<void>;
  /**
   * The longest time a drain may take with the settings of the process: the wait for the runs (or
   * for the channels and extensions, when longer) and the tries of the runs' final writes. What a
   * shutdown deadline (`INFRA_FORCE_EXIT_AFTER_MS` of the shutdown package) must cover; the host
   * tells it to `drainNeeds` of `@leyyo/core`.
   */
  readonly drainBudgetMs: number;
  /**
   * Runs a job now, with a new run id; the record comes when it ends. Its correlation id is the one
   * given, else that of the call it is triggered in (`asl.correlationId`), else its run id.
   * @throws {JobNotFoundError} for a class or an id that is no job.
   * @throws {DryRunRefusedError} for a dry run of a job without `canDryRun`.
   * @throws {ServiceUnavailableError} while the application drains.
   */
  trigger(target: AnyClass | string, options?: TriggerOptions): TriggeredRun;
  /**
   * Pauses a job (its scheduled and start runs are skipped), until a time or until resumed.
   * @throws {JobNotFoundError}
   */
  pause(target: AnyClass | string, options: PauseOptions): Promise<void>;
  /**
   * Ends a pause.
   * @throws {JobNotFoundError}
   */
  resume(target: AnyClass | string, options?: { readonly by?: string }): Promise<void>;
  /**
   * Ends the remote `disable` of a job; a job the code disables (`isEnabled: false`) stays
   * disabled.
   * @throws {JobNotFoundError}
   */
  enable(
    target: AnyClass | string,
    options?: { readonly reason?: string; readonly by?: string },
  ): Promise<void>;
  /**
   * Disables a job from outside, a switch over the code's `isEnabled`: its scheduled and start
   * runs are skipped (`disabled`) until `enable`.
   * @throws {JobNotFoundError}
   */
  disable(
    target: AnyClass | string,
    options?: { readonly reason?: string; readonly by?: string },
  ): Promise<void>;
  /**
   * Plans an activation (end of the pause) or a deactivation (a pause) of a job for a time. It is
   * kept in the store and done before the first run at or after its time, on any pod; a change
   * with the same id is replaced.
   * @throws {JobNotFoundError}
   */
  schedule(target: AnyClass | string, change: JobChange): Promise<void>;
  /**
   * Removes a timed change that is not done yet; an unknown id changes nothing.
   * @throws {JobNotFoundError}
   */
  unschedule(target: AnyClass | string, changeId: string): Promise<void>;
  /**
   * Stops every job of the process: their scheduled and start runs are skipped (`stopped`) until
   * `startAll`. Runs going on are not aborted.
   */
  stopAll(options?: { readonly reason?: string; readonly by?: string }): Promise<void>;
  /** Ends `stopAll`; pauses and remote disables stay. The reason is logged. */
  startAll(options?: { readonly reason?: string; readonly by?: string }): Promise<void>;
  /**
   * Cancels a run of this process: its `ctx.signal` is aborted with a `JobRunCancelledError`, and the
   * run ends `cancelled` when its job returns. Until then it keeps its place (`maxConcurrency`)
   * and its `running` record, so no other run of the job starts beside it; a job that ignores the
   * signal holds them for one heartbeat more, then its run is closed without it (`_end`).
   * @throws {RunNotFoundError}
   * @throws {RunNotActiveError} for a run that is not running in this process.
   */
  cancel(
    runId: string,
    options?: { readonly reason?: string; readonly by?: string },
  ): Promise<void>;
  /**
   * Clears a stuck run (`running` without a fresh heartbeat): it becomes `abandoned`.
   * @throws {RunNotFoundError}
   * @throws {RunNotStuckError} for a finished run, or one whose heartbeat is fresh.
   */
  clear(runId: string): Promise<RunRecord>;
  /**
   * What a job is now: its declaration, its pause and its newest run.
   * @throws {JobNotFoundError}
   */
  state(target: AnyClass | string): Promise<JobState>;
  /**
   * The runs of a job, newest first; `limit` 1 to 100 (20 by default), corrected when out of range.
   * @throws {JobNotFoundError}
   */
  history(
    target: AnyClass | string,
    page?: { readonly limit?: number; readonly offset?: number },
  ): Promise<RunList>;
  /** The identities of the jobs mounted so far. */
  readonly jobs: readonly string[];
  /** Forgets the jobs, the runs and the settings, so a test starts again. Only for tests. */
  $testReset(): void;
}

class SchedulerEngineImpl implements SchedulerEngine {
  private readonly _jobs = new Map<string, MountedJob>();
  /** The lazy jobs declared (`lazy`), by FQN; mounted with the others. */
  private readonly _lazy = new Map<string, LazyJob>();
  /** The preload timers of the lazy jobs, by FQN. */
  private readonly _preloads = new Map<string, StopWork>();
  private readonly _active = new Set<ActiveRun>();
  private readonly _closing = new Set<Promise<void>>();
  /**
   * The lock releases still going (`_release`): the drain waits for them, so the shutdown hooks
   * that close the lock's store (a records store) come after them (scheduler-327).
   */
  private readonly _releasing = new Set<Promise<void>>();
  /** The run whose job is running in the current async context. */
  private readonly _ownRun = new AsyncLocalStorage<ActiveRun>();
  private readonly _hooks = new HookSet<SchedulerHook>('scheduler', '@leyyo/scheduler');
  private readonly _commands: SchedulerCommands = new SchedulerCommandsImpl(this);
  private readonly _consumed = new Set<HookTransport>();
  /** What stops each consumed command channel, by channel, for the drain's logs. */
  private _stoppers: { readonly channel: string; readonly stop: () => Promise<void> }[] = [];
  /**
   * The openings of the extensions, done or still going (one that took longer than
   * `openTimeoutMs`): what a drain or a failed opening closes, each once its opening ends.
   */
  private readonly _extensionOpenings = new Map<SchedulerExtension, ExtensionOpening>();
  /** The closes of extensions still going: a new opening waits for them. */
  private readonly _extensionClosings = new Map<SchedulerExtension, Promise<void>>();
  private _stopBeat: StopWork | undefined;
  private _isStartupComplete: (() => boolean) | undefined;
  private _cancelStartup: StopWork | undefined;
  /** Timing callbacks received before readiness, keyed by their scheduled run id. */
  private readonly _startupDue = new Map<string, { readonly job: MountedJob; readonly at: Date }>();
  private _isKeepingHistory = false;
  private _isStarted = false;
  /** Whether the start said that the commands are refused for want of a key (once). */
  private _hasSaidUnsigned = false;
  /** Whether `mount` ran; a tick mounts the jobs once before. */
  private _isMounted = false;
  /** The container `mount` was given: the jobs' instances come from it; the global one without. */
  private _container: Container | undefined;
  private _settings: Settings | undefined;
  private _slots: Slots | undefined;
  private _opened: Promise<void> | undefined;
  private _storeOpened: Promise<void> | undefined;
  /** Ends the waits between the tries of opening the store when a drain begins. */
  private _openAbort = new AbortController();
  private _provider: SchedulerProvider | undefined;
  private _isDraining = false;
  private _lastPurgeAt = 0;
  private _purging: Promise<number> | undefined;
  /** When the runs of dead pods were last looked for in the jobs of `at-most-once` (`_takeOver`). */
  private _lastAbandonScanAt = 0;
  /** The runs of dead pods being taken over or closed now, so a beat does not take one twice. */
  private readonly _takingOver = new Set<string>();
  /** The jobs already warned of a resumable run without a `key`. */
  private readonly _warnedNoKey = new Set<string>();

  hook(value: SchedulerHook | HookTransport, options: SchedulerHookOptions = {}): void {
    this._hooks.add(value, options.digestKey === undefined ? {} : { digestKey: options.digestKey });
    if (options.keepsHistory === true) {
      this._isKeepingHistory = true;
    }
    if (this._isStarted && isHookTransport(value)) {
      this._checkCommandKeys();
      void this._consume(value);
    }
  }

  lazy(fqn: string, options: LazyJobOptions = {}): void {
    const host = this._lazyHost(fqn, false);
    checkJobOptions(options);
    if (this._isStarted) {
      throw new DeveloperError(
        'leyyo.scheduler.lazy-after-start',
        `The lazy job ${fqn} is declared after the scheduler started`,
        {
          job: fqn,
          hint: 'Jobs are mounted and timed once, when the application gets ready; a job declared later would never be timed.',
          fix: `Call scheduler.lazy('${fqn}', { ... }) where the units are defined, before the application starts.`,
        },
      );
    }
    if (this._lazy.has(fqn) || this._jobs.has(fqn)) {
      throw new DeveloperError('leyyo.scheduler.duplicate-job', `Two jobs are known as ${fqn}`, {
        job: fqn,
        hint: 'A job is known by its FQN: runs, pauses and triggers are stored under it, so it is declared once.',
        fix: `Declare ${fqn} once: either with scheduler.lazy('${fqn}', { ... }) or with @Scheduler({ ... }) on its class, never both.`,
      });
    }
    this._lazy.set(fqn, { options, host });
  }

  get commands(): SchedulerCommands {
    return this._commands;
  }

  async runCommand(channel: string, data: unknown): Promise<void> {
    this._assertStartupComplete();
    return schedulerCommandRouter.run(this._commands, channel, data);
  }

  mount(
    options: { readonly jobs?: readonly AnyClass[]; readonly container?: Container } = {},
  ): void {
    this._container = options.container;
    // A list given by hand may name a class and its overrider; the container's list has each once.
    const classes = this._onePerTarget(
      options.jobs ?? (options.container ?? globalContainer).classesBy(schedulerDef),
    );
    for (const cls of classes) {
      const id = this._idOf(cls);
      if (this._lazy.has(id)) {
        // A lazy job's class imported before the start (by other code): its declaration is still
        // the lazy one, and the class may declare nothing.
        this._checkLazyClass(cls, id);
        continue;
      }
      // A job of `@Lazy()` loaded at start (core warns of it, unless `LEYYO_LAZY=off`) runs as an
      // eager one, from its class; its record is only compared with the class.
      lazyRecords.verify(id, this._classOptions(cls) ?? {});
      const known = this._jobs.get(id);
      // A job asked for before the mount (`_find`) may have been compiled from the class it
      // overrides: the same job, not a duplicate.
      if (
        known !== undefined &&
        (known.eager === undefined || resolveOriginal(known.eager.cls) !== resolveOriginal(cls))
      ) {
        throw setupError(
          'leyyo.scheduler.duplicate-job',
          `Two jobs are known as ${id}; give one of them an @Fqn`,
          {
            job: id,
            hint: 'A job is known by its FQN: runs, pauses and triggers are stored under it, so two job classes cannot share one.',
            fix: "Give one of the classes its own FQN with @Fqn('<another fqn>') above @Scheduler(...), or rename the class.",
          },
        );
      }
      if (known === undefined) {
        this._jobs.set(id, this._compile(cls, id));
      }
    }
    for (const fqn of this._lazy.keys()) {
      if (!this._jobs.has(fqn)) {
        this._jobs.set(fqn, this._mountLazy(fqn));
      }
    }
    // The jobs of `@Lazy()` whose class is not loaded: timed from their records, importing nothing.
    for (const record of lazyRecords.of('scheduler')) {
      // One declared with `scheduler.lazy` too is refused there.
      if (!this._jobs.has(record.fqn) || this._lazy.has(record.fqn)) {
        this._jobs.set(record.fqn, this._mountRecord(record));
      }
    }
    const timed = [...this._jobs.values()].filter((j) => j.isEnabled && j.pattern !== undefined);
    const found = provider.find(SchedulerProvider);
    if (timed.length > 0 && found === undefined) {
      throw setupError(
        'leyyo.scheduler.no-provider',
        'There are jobs with a pattern but no timing provider; attach one, e.g. CronerProvider.create().attach()',
        {
          jobs: timed.map((j) => j.id),
          hint: 'The scheduler runs jobs; a timing provider says when a pattern is due. Without one no job with a pattern would ever run.',
          fix: "import { CronerProvider } from '@leyyo/scheduler-croner';\nCronerProvider.create().attach();\nor NodeCronProvider of @leyyo/scheduler-node-cron; or remove the pattern of jobs that are only triggered.",
        },
      );
    }
    for (const job of timed) {
      found?.check(job.pattern ?? '', job.timezone);
    }
    this._provider = found;
    this._isMounted = true;
    if (!this.isConfigured) {
      return;
    }
    log.info('jobs', {
      jobs: [...this._jobs.values()].map((j) => ({
        job: j.id,
        pattern: j.pattern,
        timezone: j.timezone,
        isEnabled: j.isEnabled,
        isLazy: j.isLazy,
      })),
    });
  }

  get isConfigured(): boolean {
    return (
      this._jobs.size > 0 ||
      this._lazy.size > 0 ||
      lazyRecords.of('scheduler').length > 0 ||
      (this._provider ?? provider.find(SchedulerProvider)) !== undefined
    );
  }

  async start(isStartupComplete?: () => boolean): Promise<void> {
    this._isStartupComplete ??= isStartupComplete;
    if (!this.isConfigured) {
      log.debug('no jobs and no timing provider; the scheduler starts nothing');
      return;
    }
    // Before the extensions open: the broker plug subscribes in its `open`.
    this._checkCommandKeys();
    await this._open();
    if (this._hasDrainBegun()) {
      return;
    }
    this._checkDelivery();
    this._checkMisfire();
    this._checkOverlap();
    this._isStarted = true;
    for (const transport of this._hooks.$leyyo.transports) {
      await this._consume(transport);
      if (this._hasDrainBegun()) {
        return;
      }
    }
    const timing = this._provider;
    if (timing !== undefined) {
      for (const job of this._jobs.values()) {
        if (job.isEnabled && job.pattern !== undefined) {
          timing.addJob({
            id: job.id,
            pattern: job.pattern,
            timezone: job.timezone,
            due: (at) => {
              this._timedDue(job, toSecond(at));
            },
          });
        }
      }
      await timing.start();
    }
    this._startWork();
  }

  /** Starts claims, startup jobs and the heartbeat only once the lifecycle succeeded. */
  private _startWork(): void {
    if (this._hasDrainBegun()) {
      return;
    }
    if (this._isStartupComplete?.() === false) {
      this._cancelStartup = backgroundWork.retryLater(
        'leyyo.scheduler.Scheduler.startup',
        STARTUP_POLL_MS,
        () => {
          this._cancelStartup = undefined;
          this._startWork();
          return Promise.resolve();
        },
      );
      return;
    }
    this._announce();
    this._stopBeat = backgroundWork.every(
      'leyyo.scheduler.Scheduler.beat',
      this._getSettings().heartbeatMs,
      () => {
        const takeover = this._takeOver();
        this._emitBeat();
        return takeover;
      },
      // The stop waits for a takeover still reading or claiming before the shutdown hooks close
      // the store; the loop logs a failure.
      { isPending: true },
    );
    const now = new Date();
    for (const { job, at } of this._startupDue.values()) {
      this._timedDue(job, at);
    }
    this._startupDue.clear();
    for (const job of this._jobs.values()) {
      if (this._provider !== undefined) {
        this._planPreload(job, now);
      }
      if (job.isEnabled && job.options.shouldRunOnStart === true) {
        this._detach(this._run(job, 'start', toSecond(now), this._startId(job)), job);
      }
      if (job.isEnabled && job.options.misfirePolicy === 'run-once') {
        this._detach(this._runMissed(job), job);
      }
    }
  }

  /** Preserves due dates from the timing provider without claiming before readiness. */
  private _timedDue(job: MountedJob, at: Date): void {
    if (this._hasDrainBegun()) {
      return;
    }
    const runId = runIds.scheduled(job.id, at);
    if (this._isStartupComplete?.() === false) {
      this._startupDue.set(runId, { job, at });
      return;
    }
    this._detach(this._run(job, 'schedule', at, runId), job);
  }

  private _assertStartupComplete(): void {
    if (this._isStartupComplete?.() === false) {
      throw new ServiceUnavailableError('The scheduler is starting');
    }
  }

  async runDue(target: AnyClass | string, scheduledAt: Date): Promise<RunRecord | undefined> {
    this._assertStartupComplete();
    const job = this._find(target);
    const at = toSecond(scheduledAt);
    return this._run(job, 'schedule', at, runIds.scheduled(job.id, at), { isStoreOnly: true });
  }

  async runTick(at: Date, cron?: string, deadline?: Date): Promise<TickRound> {
    this._assertStartupComplete();
    if (!(at instanceof Date) || Number.isNaN(at.getTime())) {
      throw new DeveloperError('leyyo.scheduler.invalid-tick', 'The time of a tick is no date', {
        at: String(at),
        hint: 'A tick runs the jobs due at its time, which is also the scheduled time of their runs; the scheduled entry point passes the time of the platform cron.',
        fix: 'await scheduler.runTick(new Date(event.scheduledTime), event.cron)',
      });
    }
    const minute = new Date(Math.floor(at.getTime() / MINUTE_MS) * MINUTE_MS);
    // The wall-clock deadline becomes a point on the monotonic clock once.
    const deadlineAt =
      deadline === undefined ? undefined : performance.now() + (deadline.getTime() - Date.now());
    if (this._startWindowClosed(deadlineAt)) {
      return { at: minute, due: [], records: [] };
    }
    if (!this._isMounted) {
      this.mount();
    }
    const due = this._dueAt(minute, cron);
    if (this._startWindowClosed(deadlineAt) || !this.isConfigured) {
      return { at: minute, due: [], records: [] };
    }
    await this._openStore();
    const takeovers = await this._takeOver(deadlineAt);
    if (!this._startWindowClosed(deadlineAt)) {
      this._emitBeat();
    }
    const runs = due.map((job) =>
      this._run(job, 'schedule', minute, runIds.scheduled(job.id, minute), {
        isStoreOnly: true,
        deadlineAt,
      }),
    );
    const records = await Promise.all([
      ...runs,
      // A takeover is detached (logged when it cannot start); the tick only waits for it.
      ...takeovers.map((t) => t.catch(() => undefined)),
    ]);
    return {
      at: minute,
      due: due.map((j) => j.id),
      records: records.filter((r): r is RunRecord => r !== undefined),
    };
  }

  drain(): Promise<void> {
    const own = this._ownRun.getStore();
    // Only a run still going counts: an async context kept from a run that ended (a listener or
    // a timer a job created, e.g. a signal handler a driver registers on its first use) must not
    // turn a SIGTERM's drain into one that nobody waits for (scheduler-327).
    if (own !== undefined && !own.isClosed && this._active.has(own)) {
      // Begun by a running job: it would wait for itself until shutdownWaitMs. The drain goes on
      // without the caller; it ends once the job returns, and a failure is logged.
      this._drain().catch((e: unknown) => {
        log.error('a drain begun by a job failed', e);
      });
      return Promise.resolve();
    }
    return this._drain();
  }

  private async _drain(): Promise<void> {
    this._isDraining = true;
    this._cancelStartup?.();
    this._cancelStartup = undefined;
    this._startupDue.clear();
    this._openAbort.abort();
    if (
      !this._isStarted &&
      this._opened === undefined &&
      this._active.size === 0 &&
      this._closing.size === 0
    ) {
      // Nothing was started (`isConfigured`), opened or run: nothing to stop or to announce.
      return;
    }
    const provider = this._provider;
    this._stopBeat?.();
    this._stopBeat = undefined;
    this._clearPreloads();
    // The runs are aborted first: they end while the channels and the extensions stop.
    const active = [...this._active];
    for (const run of active) {
      run.controller.abort();
    }
    const settings = this._getSettings();
    const stoppers = this._stoppers.splice(0);
    this._consumed.clear();
    const closing = [
      ...stoppers.map(({ channel, stop }) =>
        this._closeWithin(stop, settings.closeTimeoutMs, 'a command channel not stopped', {
          channel,
        }),
      ),
      this._closeExtensions(settings.closeTimeoutMs),
    ];
    if (provider !== undefined) {
      closing.push(
        this._closeWithin(
          async () => {
            await provider.stop();
          },
          settings.closeTimeoutMs,
          'the timing provider did not stop',
          {},
        ),
      );
    }
    let timer: NodeJS.Timeout | undefined;
    await Promise.all([
      Promise.all(closing),
      Promise.race([
        Promise.allSettled(active.map((r) => r.done)),
        new Promise<void>((resolve) => {
          timer = setTimeout(resolve, settings.shutdownWaitMs);
        }),
      ]),
    ]);
    clearTimeout(timer);
    const interrupted = [...this._active].map((r) => r.record.runId);
    await Promise.all([
      ...this._closing,
      ...[...this._active].map((run) =>
        this._close(run, run.ending ?? { status: this._cutStatusOf(run.ctx) }, run.ctx),
      ),
      this._purging === undefined
        ? undefined
        : this._waitPurge(this._purging, settings.closeTimeoutMs),
    ]);
    // The locks of the runs freed in the background (runs that did not start) and those still on
    // their way: each `_release` is bounded by `closeTimeoutMs` once the drain began, so the drain
    // ends before the shutdown hooks close the lock's store, never after (scheduler-327).
    await Promise.all([...this._releasing]);
    this._emit('drained', () => ({
      service: systemInfo.serviceName ?? '',
      pod: systemInfo.instance,
      interruptedRunIds: interrupted,
      at: new Date().toISOString(),
    }));
  }

  get drainBudgetMs(): number {
    const settings = this._getSettings();
    return (
      Math.max(settings.shutdownWaitMs, settings.closeTimeoutMs) +
      this._finalWriteBudgetMs(settings.closeTimeoutMs) +
      settings.closeTimeoutMs
    );
  }

  private _finalWriteBudgetMs(closeTimeoutMs: number): number {
    let budget = closeTimeoutMs;
    for (let attempt = 1; attempt <= FINAL_WRITE_RETRY.times; attempt++) {
      budget += retryTool.delayOf(FINAL_WRITE_RETRY, attempt);
    }
    return budget;
  }

  trigger(target: AnyClass | string, options: TriggerOptions = {}): TriggeredRun {
    this._assertStartupComplete();
    const job = this._find(target);
    if (options.isDryRun === true && job.options.canDryRun !== true) {
      throw new DryRunRefusedError({ job: job.id });
    }
    if (this._isDraining) {
      throw new ServiceUnavailableError('The application is shutting down', { job: job.id });
    }
    const runId = runIds.manual();
    // The call that triggers it goes on in the run: they share the correlation id (scheduler-317).
    const correlationId = options.correlationId ?? asl.correlationId;
    // So do its language and its caller: the fields marked `propagate`, as a call to another
    // service would carry them.
    const carried: Record<string, string> = {};
    if (asl.isActive) {
      propagation.toHeaders(carried);
    }
    const given: RunOptions = {
      ...options,
      ...(correlationId === undefined ? {} : { correlationId }),
      ...(Object.keys(carried).length === 0 ? {} : { carried }),
    };
    const finished = this._run(job, 'manual', new Date(), runId, given).then((record) => {
      if (record !== undefined) {
        return record;
      }
      if (this._isDraining) {
        // A drain began before the run was claimed: it never started.
        throw new ServiceUnavailableError('The application is shutting down', { job: job.id });
      }
      return this._fail(job, runId);
    });
    return { runId, finished };
  }

  async pause(target: AnyClass | string, options: PauseOptions): Promise<void> {
    const job = this._find(target);
    const pause: JobPause = {
      reason: options.reason,
      at: new Date(),
      ...(options.from === undefined ? {} : { from: options.from }),
      ...(options.until === undefined ? {} : { until: options.until }),
      ...byOf(options.by),
    };
    await this._change(job.id, 'paused', (c) => ({ ...c, pause }), byOf(options.by));
    log.info('job paused', { job: job.id, ...pause });
  }

  async resume(target: AnyClass | string, options: { readonly by?: string } = {}): Promise<void> {
    const job = this._find(target);
    await this._change(job.id, 'resumed', (c) => ({ ...c, pause: undefined }), byOf(options.by));
    log.info('job resumed', { job: job.id, by: options.by });
  }

  async enable(
    target: AnyClass | string,
    options: { readonly reason?: string; readonly by?: string } = {},
  ): Promise<void> {
    const job = this._find(target);
    await this._change(job.id, 'enabled', (c) => ({ ...c, disabled: undefined }), {
      ...reasonOf(options.reason),
      ...byOf(options.by),
    });
    log.info('job enabled', { job: job.id, reason: options.reason, by: options.by });
  }

  async disable(
    target: AnyClass | string,
    options: { readonly reason?: string; readonly by?: string } = {},
  ): Promise<void> {
    const job = this._find(target);
    const disabled = this._switchOf(options);
    await this._change(job.id, 'disabled', (c) => ({ ...c, disabled }), byOf(options.by));
    log.info('job disabled', { job: job.id, ...disabled });
  }

  async schedule(target: AnyClass | string, change: JobChange): Promise<void> {
    const job = this._find(target);
    await this._change(
      job.id,
      'scheduled',
      (c) => ({ ...c, changes: [...(c.changes ?? []).filter((x) => x.id !== change.id), change] }),
      { changeId: change.id, ...byOf(change.by) },
    );
    log.info('job change scheduled', { job: job.id, ...change });
  }

  async unschedule(target: AnyClass | string, changeId: string): Promise<void> {
    const job = this._find(target);
    await this._open();
    const control = await this._controlOf(job.id);
    if (!(control.changes ?? []).some((c) => c.id === changeId)) {
      return;
    }
    await this._change(
      job.id,
      'unscheduled',
      (c) => ({ ...c, changes: (c.changes ?? []).filter((x) => x.id !== changeId) }),
      { changeId },
    );
    log.info('job change unscheduled', { job: job.id, changeId });
  }

  async stopAll(options: { readonly reason?: string; readonly by?: string } = {}): Promise<void> {
    const stopped = this._switchOf(options);
    for (const job of this._jobs.values()) {
      await this._change(job.id, 'stopped', (c) => ({ ...c, stopped }), byOf(options.by));
    }
    log.info('jobs stopped', { ...stopped, jobs: this.jobs });
  }

  async startAll(options: { readonly reason?: string; readonly by?: string } = {}): Promise<void> {
    for (const job of this._jobs.values()) {
      await this._change(job.id, 'started', (c) => ({ ...c, stopped: undefined }), {
        ...reasonOf(options.reason),
        ...byOf(options.by),
      });
    }
    log.info('jobs started', { reason: options.reason, by: options.by, jobs: this.jobs });
  }

  async cancel(
    runId: string,
    options: { readonly reason?: string; readonly by?: string } = {},
  ): Promise<void> {
    const run = [...this._active].find((r) => r.record.runId === runId);
    if (run === undefined) {
      await this._open();
      const record = await this._getSettings().store.findRun(runId);
      if (record === undefined) {
        throw new RunNotFoundError({ runId });
      }
      throw new RunNotActiveError({ runId, status: record.status });
    }
    if (run.ending !== undefined) {
      return;
    }
    const { job } = run.record;
    run.record = {
      ...run.record,
      ...(options.by === undefined ? {} : { cancelledBy: options.by }),
    };
    log.info('run cancelled', { job, runId, reason: options.reason, by: options.by });
    await this._end(
      run,
      { status: 'cancelled' },
      new JobRunCancelledError({ job, runId, ...byOf(options.by) }),
    );
  }

  /**
   * Ends a run from outside its job (a timeout, a cancel): aborts its signal and sets how it ends.
   * The record is closed when the job returns, so its place and its `running` record stay while
   * the job still works; the one job mode closes it at once, since its process exits. A job that
   * has not returned one heartbeat after the abort ignores its signal: its run is closed anyway
   * (its heartbeat stops, its place and the lock of its job are freed), logged as an error.
   */
  private async _end(
    run: ActiveRun,
    ending: { status: RunStatus; error?: RunError },
    reason: BaseError,
  ): Promise<void> {
    if (run.isClosed || run.ending !== undefined) {
      return;
    }
    run.ending = ending;
    run.controller.abort(reason);
    if (run.shouldCloseAtEnding) {
      await this._close(run, ending, run.ctx);
      return;
    }
    // A job that ignores its signal would keep its place, its heartbeat and the lock of its job
    // for the life of the pod: after one beat of grace the run is closed without it.
    const graceMs = this._getSettings().heartbeatMs;
    run.grace = backgroundWork.retryLater('leyyo.scheduler.Scheduler.grace', graceMs, () => {
      if (run.isClosed) {
        return;
      }
      log.error('job ignored its signal; its run is closed while the job may still be working', {
        job: run.record.job,
        runId: run.record.runId,
        status: ending.status,
        graceMs,
        fix: 'Pass ctx.signal to the calls of the job, or check ctx.signal.aborted between its steps, and return when it is aborted.',
      });
      const closing = this._close(run, ending, run.ctx);
      // Counted as pending work: the stop waits for the record's final write before the
      // shutdown hooks close the store; the retry logs a failure.
      backgroundWork.defer(closing.catch(() => undefined));
      return closing;
    });
  }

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
    // Closed only while it is still the run read: a heartbeat or an end that lands meanwhile wins
    // (scheduler-326), as for the takeover of a dead pod's run.
    const store = settings.store;
    const lastBeat = record.heartbeatAt ?? record.startedAt;
    const isClosed =
      store.abandon === undefined
        ? await this._abandonByUpdate(store, cleared, lastBeat)
        : await store.abandon(cleared);
    if (!isClosed) {
      const current = await store.findRun(runId);
      throw new RunNotStuckError({ runId, status: current?.status ?? record.status });
    }
    this._finished(cleared);
    log.info('run cleared', { job: record.job, runId });
    return cleared;
  }

  async state(target: AnyClass | string): Promise<JobState> {
    const job = this._find(target);
    await this._open();
    const store = this._getSettings().store;
    const control = await this._controlOf(job.id);
    const { items } = await store.listRuns(job.id, { limit: 1, offset: 0 });
    const last = items[0];
    return {
      job: job.id,
      timezone: job.timezone,
      isEnabled: job.isEnabled,
      isPaused: this._isPaused(control),
      isDisabled: control.disabled !== undefined,
      isStopped: control.stopped !== undefined,
      changes: control.changes ?? [],
      isLazy: job.isLazy,
      isLoaded: this._loadedOf(job) !== undefined,
      isIsolated: job.isolated !== undefined,
      ...(job.options.description === undefined ? {} : { description: job.options.description }),
      ...(job.pattern === undefined ? {} : { pattern: job.pattern }),
      ...(control.pause === undefined ? {} : { pause: control.pause }),
      ...(control.disabled === undefined ? {} : { disabled: control.disabled }),
      ...(control.stopped === undefined ? {} : { stopped: control.stopped }),
      ...(last === undefined ? {} : { last }),
    };
  }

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

  get jobs(): readonly string[] {
    return [...this._jobs.keys()];
  }

  $testReset(): void {
    this._cancelStartup?.();
    this._cancelStartup = undefined;
    this._isStartupComplete = undefined;
    this._startupDue.clear();
    this._hasSaidUnsigned = false;
    this._jobs.clear();
    this._lazy.clear();
    this._clearPreloads();
    this._active.clear();
    this._closing.clear();
    this._releasing.clear();
    this._settings = undefined;
    this._slots = undefined;
    this._opened = undefined;
    this._storeOpened = undefined;
    this._openAbort = new AbortController();
    this._provider = undefined;
    this._isDraining = false;
    this._lastPurgeAt = 0;
    this._purging = undefined;
    this._lastAbandonScanAt = 0;
    this._hooks.$testReset();
    schedulerCommandRouter.$testReset();
    this._consumed.clear();
    this._stoppers = [];
    this._extensionOpenings.clear();
    this._extensionClosings.clear();
    this._stopBeat?.();
    this._stopBeat = undefined;
    this._isKeepingHistory = false;
    this._isStarted = false;
    this._isMounted = false;
    this._container = undefined;
  }

  /**
   * The jobs due at the minute of a tick: enabled by the code, with a pattern that the timing
   * provider matches in the job's time zone, or, without `matches`, that is the tick's `cron`.
   * @throws {DeveloperError} `leyyo.scheduler.tick-not-supported`.
   */
  private _dueAt(minute: Date, cron: string | undefined): MountedJob[] {
    const timed = [...this._jobs.values()].filter((j) => j.isEnabled && j.pattern !== undefined);
    const timing = this._provider;
    if (timing?.matches !== undefined) {
      return timed.filter((j) => timing.matches?.(j.pattern ?? '', j.timezone, minute) === true);
    }
    if (cron === undefined) {
      if (timed.length === 0) {
        return [];
      }
      throw new DeveloperError(
        'leyyo.scheduler.tick-not-supported',
        `The timing provider ${timing?.tech ?? 'none'} cannot tell whether a pattern is due, and the tick names no pattern`,
        {
          provider: timing?.tech,
          jobs: timed.map((j) => j.id),
          hint: 'A tick runs the jobs whose pattern has its minute; the timing provider tells it (matches). A provider that does no timing, such as a Kubernetes CronJob, cannot, so only the pattern that fired (cron) can say which jobs are due.',
          fix: 'Attach CronerProvider of @leyyo/scheduler-croner (it times nothing until start), or pass the pattern of the platform cron: scheduler.runTick(at, event.cron).',
        },
      );
    }
    const fired = fieldsOf(cron);
    return timed.filter((j) => fieldsOf(j.pattern ?? '') === fired);
  }

  /** Tells the hooks that the process is alive, with its running runs. */
  private _emitBeat(): void {
    this._emit('beat', () => ({
      service: systemInfo.serviceName ?? '',
      pod: systemInfo.instance,
      runIds: [...this._active].map((r) => r.record.runId),
      at: new Date().toISOString(),
    }));
  }

  private _compile(cls: AnyClass, id: string): MountedJob {
    if (!(cls.prototype instanceof BaseScheduler)) {
      throw setupError('leyyo.scheduler.not-a-job', `@Scheduler ${id} must extend BaseScheduler`, {
        job: id,
        hint: 'The scheduler runs a job through run(ctx) of BaseScheduler, which sets up its cron context, progress and errors.',
        fix: `class ${cls.name} extends BaseScheduler { override async run(ctx: SchedulerContext) { ... } }`,
      });
    }
    const options = this._classOptions(cls) ?? {};
    return {
      id,
      ...this._declare(id, options),
      isLazy: false,
      eager: { cls, plan: compileHandler(cls, 'run', this._compileOptions()) },
      lazy: undefined,
      isolated: undefined,
    };
  }

  /** The options `@Scheduler` gives a class; `undefined` without any. */
  private _classOptions(cls: AnyClass): JobOptions | undefined {
    const [host] = registry.decoratorsOf(cls, { def: schedulerDef });
    return host?.options as JobOptions | undefined;
  }

  /**
   * Mounts a lazy job from its declaration, importing nothing; its FQN must be an entry of a unit.
   * @throws {DeveloperError} `leyyo.scheduler.lazy-without-unit`, `leyyo.scheduler.invalid-timezone`.
   */
  private _mountLazy(fqn: string): MountedJob {
    const declared = this._lazy.get(fqn);
    if (declared === undefined) {
      throw new JobNotFoundError({ job: fqn });
    }
    declared.host.check();
    return {
      id: fqn,
      ...this._declare(fqn, declared.options),
      isLazy: true,
      eager: undefined,
      lazy: declared.host,
      isolated: undefined,
    };
  }

  /**
   * Mounts a job of `@Lazy()` from its record (`src/leyyo/gen/lazy.ts` of `leyyo extract`), importing
   * nothing: the options of its `@Scheduler` as the record keeps them, checked as the class's would
   * be. Its class is checked against the record once it is loaded; the class of an isolated record
   * (`@Isolated()`) is never loaded here, each run imports it in a worker.
   * @throws {DeveloperError} `leyyo.scheduler.duplicate-job` when `scheduler.lazy` declares it too;
   * `leyyo.scheduler.invalid-job`, `leyyo.scheduler.invalid-timezone`.
   */
  private _mountRecord(record: LazyRecord): MountedJob {
    if (this._lazy.has(record.fqn)) {
      throw setupError('leyyo.scheduler.duplicate-job', `Two jobs are known as ${record.fqn}`, {
        job: record.fqn,
        file: record.file,
        hint: 'A job is known by its FQN: runs, pauses and triggers are stored under it, so it is declared once; this one is marked @Lazy() and declared with scheduler.lazy as well.',
        fix: `Keep @Lazy() on the class and remove scheduler.lazy('${record.fqn}', { ... }), or the other way round.`,
      });
    }
    // The record holds what the decorator was given; the area knows its shape.
    const options = record.data as JobOptions;
    checkJobOptions(options);
    const host = this._lazyHost(record.fqn, true);
    host.check();
    return {
      id: record.fqn,
      ...this._declare(record.fqn, options),
      isLazy: true,
      eager: undefined,
      lazy: host,
      // The core registers an isolated record only with its URL.
      isolated:
        record.isolated === true && record.url !== undefined
          ? { fqn: record.fqn, url: record.url }
          : undefined,
    };
  }

  /**
   * The declaration of a lazy job through `lazyHost` of `@leyyo/core`, with the scheduler's errors;
   * `isRecorded` for a job of `@Lazy()`, whose class keeps its options.
   * @throws {DeveloperError} `leyyo.scheduler.invalid-job` for a malformed FQN.
   */
  private _lazyHost(fqn: string, isRecorded: boolean): LazyHost<LoadedJob> {
    return lazyHost<LoadedJob>(fqn, {
      errors: {
        invalid: (job) =>
          new DeveloperError('leyyo.scheduler.invalid-job', `Invalid FQN of a lazy job: ${job}`, {
            job,
            hint: 'A lazy job is known by the FQN of its class, the entry of a unit that imports its file; the FQN is a dotted name.',
            fix: "scheduler.lazy('velo.reports.ReportScheduler', { pattern: '0 3 * * *' }), with @Fqn('velo.reports.ReportScheduler') on the class.",
          }),
        unlisted: (job) =>
          setupError(
            'leyyo.scheduler.lazy-without-unit',
            `The lazy job ${job} is the entry of no unit`,
            {
              job,
              hint: 'A lazy job is imported through the catalog of @leyyo/core, which finds its file by the entry of a unit; no defined unit lists the FQN.',
              fix: `defineUnit('velo.reports.ReportsUnit', { entries: { '${job}': () => import('./report.scheduler.ts') } });\nand check both FQNs for a typo.`,
            },
          ),
        loadFailed: (e, job) =>
          DeveloperError.from(e, `The lazy job ${job} could not be loaded`, {
            $code: 'leyyo.scheduler.lazy-load-failed',
            job,
            hint: 'A lazy job is imported through the entry of its unit when a run of it is claimed; the import failed (a missing module, an error at its top level, a dependency of the unit).',
            fix: `Check the entry of ${job} in its unit: entries: { '${job}': () => import('./report.scheduler.ts') }, and that the module loads on its own.`,
          }),
      },
      prepare: (target, job) => this._prepareLazy(target, job, isRecorded),
      onLoaded: (_loaded, loadMs) => {
        log.info('lazy job loaded', { job: fqn, loadMs });
      },
    });
  }

  /**
   * A lazy job's class declares nothing: the declaration is `scheduler.lazy` (one source).
   * @throws {DeveloperError} `leyyo.scheduler.lazy-declared-twice`.
   */
  private _checkLazyClass(cls: AnyClass, id: string): void {
    const declared = this._classOptions(cls);
    if (declared === undefined || Object.keys(declared).length === 0) {
      return;
    }
    throw new DeveloperError(
      'leyyo.scheduler.lazy-declared-twice',
      `The lazy job ${id} declares ${Object.keys(declared).join(', ')} on its class too`,
      {
        job: id,
        options: Object.keys(declared),
        hint: 'A lazy job has one declaration, scheduler.lazy(fqn, options), read at start without importing the class; options on the class would be a second source, unknown until it is loaded.',
        fix: `Move the options into scheduler.lazy('${id}', { ... }) and leave @Scheduler() on the class without them.`,
      },
    );
  }

  /**
   * What a job declares: its time zone checked, its pattern and switch read.
   * @throws {DeveloperError} `leyyo.scheduler.invalid-timezone`.
   */
  private _declare(id: string, options: LazyJobOptions): JobDeclared {
    // `TZ` of `CommonConfig` (UTC by default); a job mounted before the config is loaded (a test,
    // a script without the lifecycle) takes UTC.
    const timezone =
      options.timezone ?? (config.isLoaded ? config.get(CommonConfig).tz : undefined) ?? 'UTC';
    try {
      new Intl.DateTimeFormat('en', { timeZone: timezone });
    } catch (e) {
      throw DeveloperError.from(e, `Job ${id} has an unknown time zone: ${timezone}`, {
        $code: 'leyyo.scheduler.invalid-timezone',
        job: id,
        timezone,
        hint: 'A pattern is due in its time zone, which must be an IANA name that Intl knows; it comes from the job, else env TZ, else UTC.',
        fix: "Give an IANA time zone: @Scheduler({ pattern: '0 3 * * *', timezone: 'Europe/Istanbul' }), or fix the TZ variable of the process.",
      });
    }
    const pattern = typeof options.pattern === 'function' ? options.pattern() : options.pattern;
    const isEnabled =
      typeof options.isEnabled === 'function' ? options.isEnabled() : (options.isEnabled ?? true);
    return { options, pattern, timezone, isEnabled };
  }

  /** The class and plan of a job once loaded; `undefined` for a lazy job not loaded yet. */
  private _loadedOf(job: MountedJob): LoadedJob | undefined {
    return job.eager ?? job.lazy?.loaded;
  }

  /**
   * The class and plan of a job, loading a lazy one once (`lazyHost` of `@leyyo/core`): concurrent
   * runs share the load, and a failed load is forgotten, so the next run tries again.
   * @throws {DeveloperError} `leyyo.scheduler.lazy-load-failed` (a module that does not load),
   * `leyyo.scheduler.lazy-not-a-job`, `leyyo.scheduler.lazy-declared-twice`, and the developer
   * errors of the unit as they are (`leyyo.core.unit.entry-missing` when the module defines no
   * class with the FQN).
   */
  private _load(job: MountedJob): Promise<LoadedJob> {
    if (job.eager !== undefined) {
      return Promise.resolve(job.eager);
    }
    if (job.lazy === undefined) {
      return Promise.reject(new JobNotFoundError({ job: job.id }));
    }
    // The unit of a lazy job loads into the container of the application, as its instance comes.
    return job.lazy.load(this._container === undefined ? {} : { container: this._container });
  }

  /**
   * Checks that the class the catalog gave for a lazy job is a job, and compiles it. The class of a
   * `@Lazy()` job is compared with its record (a stale one is a developer warning of the core); one
   * of `scheduler.lazy` declares nothing.
   * @throws {DeveloperError} `leyyo.scheduler.lazy-not-a-job`, `leyyo.scheduler.lazy-declared-twice`.
   */
  private _prepareLazy(target: object, id: string, isRecorded: boolean): LoadedJob {
    const cls = target as AnyClass;
    if (
      typeof target !== 'function' ||
      !(cls.prototype instanceof BaseScheduler) ||
      !registry.has(cls, schedulerDef)
    ) {
      throw new DeveloperError(
        'leyyo.scheduler.lazy-not-a-job',
        `The lazy job ${id} is not a class of @Scheduler that extends BaseScheduler`,
        {
          job: id,
          hint: 'The FQN of a lazy job names the class of its job; the catalog gave a target with that FQN which is no job.',
          fix: `@Fqn('${id}')\n@Scheduler()\nexport class ReportScheduler extends BaseScheduler { override async run(ctx: SchedulerContext) { ... } }`,
        },
      );
    }
    if (isRecorded) {
      lazyRecords.verify(id, this._classOptions(cls) ?? {});
    } else {
      this._checkLazyClass(cls, id);
    }
    return { cls, plan: compileHandler(cls, 'run', this._compileOptions()) };
  }

  /** Where the instance of a job comes from: the container of `mount`, else the global one. */
  private _compileOptions(): CompileOptions {
    return this._container === undefined ? {} : { container: this._container };
  }

  /**
   * Plans the preload of a lazy job, `preloadMs` before its next time after `after`, when the
   * timing provider can tell it (`nextDue`). A next time within `preloadMs` loads it at once; a
   * failed preload is logged and planned again for the time after, as the run loads it anyway.
   */
  private _planPreload(job: MountedJob, after: Date): void {
    const preloadMs = job.options.preloadMs ?? 0;
    if (
      !job.isLazy ||
      job.isolated !== undefined ||
      !job.isEnabled ||
      job.pattern === undefined ||
      preloadMs === 0 ||
      this._loadedOf(job) !== undefined ||
      this._isDraining
    ) {
      return;
    }
    const next = this._provider?.nextDue?.(job.pattern, job.timezone, after);
    if (next === undefined) {
      return;
    }
    const loadAt = next.getTime() - preloadMs;
    // Not counted as pending work: a stop has nothing to wait for in a module still loading.
    const stop = backgroundWork.retryLater(
      'leyyo.scheduler.Scheduler.preload',
      Math.min(MAX_TIMER_MS, Math.max(0, loadAt - Date.now())),
      () => {
        this._preloads.delete(job.id);
        if (Date.now() < loadAt) {
          // A wait longer than a Node.js timer: planned again from here.
          this._planPreload(job, after);
          return undefined;
        }
        return this._load(job).catch((e: unknown) => {
          log.warn('lazy job not preloaded; its run loads it', e, { job: job.id });
          this._planPreload(job, next);
        });
      },
    );
    this._preloads.set(job.id, stop);
  }

  private _clearPreloads(): void {
    for (const stop of this._preloads.values()) {
      stop();
    }
    this._preloads.clear();
  }

  /** A claimed run whose lazy job did not load: recorded `failed` with the error, logged once. */
  private async _loadFailed(base: RunRecord, e: unknown): Promise<RunRecord> {
    const error = BaseError.cast(e);
    const now = new Date();
    const record: RunRecord = {
      ...base,
      status: 'failed',
      finishedAt: now,
      durationMs: now.getTime() - base.startedAt.getTime(),
      errorCount: 1,
      error: runErrorOf(error, undefined),
    };
    log.error('lazy job not loaded; its run failed', error, { job: base.job, runId: base.runId });
    await this._write(record);
    this._finished(record);
    return record;
  }

  /**
   * The name a job class is known by: that of the class it overrides, when it is an `@Overrider`,
   * so a job and its overrider are one job, and its runs, pauses and triggers stay found (11a-01).
   */
  private _idOf(cls: AnyClass): string {
    return nameOf(resolveOriginal(cls));
  }

  /**
   * The classes with one class per overridden job, in the order of their first mention: the
   * overrider the container builds for the job when it is listed, else an overrider that is,
   * else the job's own class; a job class and its overrider would otherwise both be mounted, and
   * the job run twice (11a-01).
   */
  private _onePerTarget(classes: readonly AnyClass[]): AnyClass[] {
    const byTarget = new Map<AnyClass, AnyClass[]>();
    for (const cls of classes) {
      const target = resolveOriginal(cls);
      const listed = byTarget.get(target);
      if (listed === undefined) {
        byTarget.set(target, [cls]);
      } else if (!listed.includes(cls)) {
        listed.push(cls);
      }
    }
    return [...byTarget].map(([target, listed]) => {
      const latest = resolveForward(target);
      return listed.includes(latest) ? latest : (listed.find((c) => c !== target) ?? target);
    });
  }

  private _find(target: AnyClass | string): MountedJob {
    const id = typeof target === 'string' ? target : this._idOf(target);
    const known = this._jobs.get(id);
    if (known !== undefined) {
      return known;
    }
    // A lazy job not mounted yet is mounted from its declaration, importing nothing.
    if (this._lazy.has(id)) {
      const job = this._mountLazy(id);
      this._jobs.set(id, job);
      return job;
    }
    // A job not mounted yet (before start, or in a test) is compiled when first asked for.
    if (typeof target !== 'string' && registry.has(target, schedulerDef)) {
      if (!this._isMounted) {
        this._warnUnmounted(target, id);
      }
      const job = this._compile(target, id);
      this._jobs.set(id, job);
      return job;
    }
    throw new JobNotFoundError({ job: id });
  }

  /**
   * Warns, once per job, that a job runs before any `SchedulerHost` mounted the scheduler
   * (scheduler-311): its instance, and what it injects, comes from the global container, not from
   * the container of an application. A test application that lists its own `classes` without
   * `SchedulerHost` gets this: the job ran on other instances than the test's and reported success.
   */
  private _warnUnmounted(cls: AnyClass, id: string): void {
    developerWarnings.warn(
      'leyyo.scheduler.unmounted',
      `${id} runs before the scheduler was mounted, on an instance of the global container`,
      {
        job: id,
        hint: 'SchedulerHost mounts the jobs of the application it runs in when it gets ready, and their instances come from its container; a job asked for before (a test without the host) is built by the global container, so it injects other instances than an application with its own classes.',
        fix: 'In a test application that lists its classes, list SchedulerHost of @leyyo/scheduler too: useTestApp({ classes: [SchedulerHost, MyJob, MyStore] }); a test without an application may ignore this.',
      },
      { cls },
    );
  }

  private _getSettings(): Settings {
    if (this._settings === undefined) {
      const timing = provider.find(SchedulerProvider);
      // The options in code win over `SCHEDULER_*`; without a loaded config (a test, a script
      // without the lifecycle) the defaults of the section apply.
      const given = timing?.options;
      const loaded = config.isLoaded ? config.get(SchedulerConfig) : new SchedulerConfig();
      this._settings = {
        // The store `main` of `schedulers`; a memory one when none is attached.
        store: schedulers.get(),
        extensions: timing?.extensions ?? [],
        maxConcurrency: given?.maxConcurrency ?? loaded.maxConcurrency,
        shutdownWaitMs: given?.shutdownWaitMs ?? loaded.shutdownWaitMs,
        closeTimeoutMs: given?.closeTimeoutMs ?? loaded.closeTimeoutMs,
        openTimeoutMs: given?.openTimeoutMs ?? loaded.openTimeoutMs,
        heartbeatMs: given?.heartbeatMs ?? loaded.heartbeatMs,
        storeTimeoutMs: given?.storeTimeoutMs ?? loaded.storeTimeoutMs,
        openRetry: timing?.openRetry ?? DEFAULT_SCHEDULER_OPEN_RETRY,
      };
      this._slots = new Slots(this._settings.maxConcurrency);
    }
    return this._settings;
  }

  /**
   * Stops a provider, command channel, or extension within `timeoutMs`; a failure or a timeout is logged
   * with `message` and `fields` and never thrown. A stop that ends later is left to itself.
   */
  private async _closeWithin(
    close: () => void | Promise<void>,
    timeoutMs: number,
    message: string,
    fields: Readonly<Record<string, string>>,
  ): Promise<void> {
    let timer: NodeJS.Timeout | undefined;
    try {
      const result = await Promise.race([
        Promise.resolve()
          .then(close)
          .then(() => 'done' as const),
        new Promise<'timeout'>((resolve) => {
          timer = setTimeout(() => {
            resolve('timeout');
          }, timeoutMs);
          timer.unref();
        }),
      ]);
      if (result === 'timeout') {
        log.warn('a close step timed out', { ...fields, step: message, timeoutMs });
      }
    } catch (e) {
      log.warn(message, e, fields);
    } finally {
      clearTimeout(timer);
    }
  }

  /**
   * Says once, at start, that every command is refused: the scheduler takes commands (a transport
   * of `hook`, an extension with `takesCommands`) and there is no hub key to check them where one
   * is required (`hubSigning.isKeyRequired`: production, also while the environment is not stated,
   * outside local runs). `runCommand` refuses them (`hubSigning.openCommand`); the jobs run.
   */
  private _checkCommandKeys(): void {
    if (this._hasSaidUnsigned || !hubSigning.isKeyRequired) {
      return;
    }
    const takesCommands =
      this._hooks.$leyyo.transports.length > 0 ||
      this._getSettings().extensions.some((e) => e.takesCommands === true);
    if (!takesCommands || hubSigning.keysOf().current !== undefined) {
      return;
    }
    this._hasSaidUnsigned = true;
    log.error('scheduler commands are refused: there is no hub key to check them in production', {
      hint: 'Anyone who can publish on the command channels could stop, trigger or reschedule the jobs; in production (also while neither DEPLOY_ENV nor NODE_ENV states the environment) only commands signed by the central application run. The jobs run as timed.',
      fix: 'Set HUB_VERIFY_KEY to the public Ed25519 key of the central application, which signs with its private key (HUB_SIGNING_KEY); on a developer machine set DEPLOY_ENV=development or IS_LOCAL=true.',
    });
  }

  /**
   * Opens the store and the extensions once; concurrent callers share the opening. A failed
   * opening is forgotten (the extensions it opened are closed again), so the next call tries
   * again: a database that is down for a moment at start fails only the calls of that moment.
   */
  private _open(): Promise<void> {
    if (this._opened !== undefined) {
      return this._opened;
    }
    const opening = (async () => {
      const settings = this._getSettings();
      await this._openStore();
      try {
        for (const extension of settings.extensions) {
          if (this._hasDrainBegun()) {
            return;
          }
          await this._openExtension(extension, settings.openTimeoutMs);
        }
      } catch (e) {
        await this._closeExtensions(settings.closeTimeoutMs, true);
        throw e;
      }
      log.info('scheduler opened', {
        store: settings.store.name,
        extensions: settings.extensions.map((e) => e.name),
      });
    })();
    this._opened = opening;
    opening.catch(() => {
      if (this._opened === opening) {
        this._opened = undefined;
      }
    });
    return opening;
  }

  /**
   * Opens an extension, waiting up to `timeoutMs` (`0`: no limit). One that fails within it fails
   * the opening; one that takes longer is logged and left opening: it works once its opening ends,
   * and a drain closes it then. An extension is never opened twice at once: a later opening (after
   * a failed one) takes over an opening still going, and waits for a close still going (up to
   * `timeoutMs`; past it the extension is left out, logged), so a late close never closes a newer
   * opening.
   */
  private async _openExtension(extension: SchedulerExtension, timeoutMs: number): Promise<void> {
    const fields = { extension: extension.name };
    let entry = this._extensionOpenings.get(extension);
    if (entry === undefined) {
      const closing = this._extensionClosings.get(extension);
      if (closing !== undefined && (await this._within(closing, timeoutMs)) === 'timeout') {
        log.warn('extension not opened: its last close has not ended', { ...fields, timeoutMs });
        return;
      }
      const opened: ExtensionOpening = {
        promise: Promise.resolve().then(() => extension.open()),
        state: 'opening',
        isLate: false,
      };
      opened.promise.then(
        () => {
          opened.state = 'open';
          if (opened.isLate) {
            log.info('extension opened late', fields);
          }
        },
        (e: unknown) => {
          opened.state = 'failed';
          if (opened.isLate) {
            log.warn('extension not opened', e, fields);
          }
        },
      );
      entry = opened;
      this._extensionOpenings.set(extension, entry);
    }
    if ((await this._within(entry.promise, timeoutMs)) === 'timeout') {
      entry.isLate = true;
      log.warn('extension not opened: timed out; the scheduler goes on without waiting for it', {
        ...fields,
        timeoutMs,
      });
    }
  }

  /**
   * Closes every extension whose opening began (each once its opening ends; one whose opening
   * failed needs no close), each within `timeoutMs`; a failure or a timeout is logged. After a
   * failed opening (`isKeepingOpenings`) an opening still going is kept for the next opening to
   * take over, so the extension is not opened a second time.
   */
  private async _closeExtensions(timeoutMs: number, isKeepingOpenings = false): Promise<void> {
    const closings: Promise<void>[] = [];
    for (const [extension, entry] of [...this._extensionOpenings]) {
      if (isKeepingOpenings && entry.state === 'opening') {
        continue;
      }
      this._extensionOpenings.delete(extension);
      const closing = entry.promise.then(
        async () => {
          await extension.close?.();
        },
        () => undefined,
      );
      this._extensionClosings.set(extension, closing);
      const forget = (): void => {
        if (this._extensionClosings.get(extension) === closing) {
          this._extensionClosings.delete(extension);
        }
      };
      closing.then(forget, forget);
      closings.push(
        this._closeWithin(() => closing, timeoutMs, 'extension not closed', {
          extension: extension.name,
        }),
      );
    }
    await Promise.all(closings);
  }

  /**
   * Waits for `work` up to `timeoutMs` (`0`: no limit); its failure within the time is thrown.
   * Work that takes longer goes on: the caller handles its late end.
   */
  private async _within(work: Promise<unknown>, timeoutMs: number): Promise<'done' | 'timeout'> {
    if (timeoutMs === 0) {
      await work;
      return 'done';
    }
    let timer: NodeJS.Timeout | undefined;
    try {
      return await Promise.race([
        work.then(() => 'done' as const),
        new Promise<'timeout'>((resolve) => {
          timer = setTimeout(() => {
            resolve('timeout');
          }, timeoutMs);
          timer.unref();
        }),
      ]);
    } finally {
      clearTimeout(timer);
    }
  }

  /**
   * Opens the store only, once, tried again as `openRetry` says (`retryTool` of
   * `@leyyo/util-retry`; a drain ends the waits); a failed opening is forgotten so the next call
   * tries again.
   */
  private _openStore(): Promise<void> {
    if (this._storeOpened !== undefined) {
      return this._storeOpened;
    }
    const settings = this._getSettings();
    const signal = this._openAbort.signal;
    const opening = retryTool.run(
      () =>
        Promise.resolve().then(() => {
          // A memory store: a developer warning in development and test, refused elsewhere
          // without a reason (scheduler-315: every pod would run every job).
          schedulers.open();
          return settings.store.open();
        }),
      {
        ...settings.openRetry,
        // A mistake of the setup (a missing collection, a store not attached) never heals by waiting.
        isRetryable: (e) => !(e instanceof DeveloperError),
        // After a drain began: one try, without waits (an aborted signal would throw its reason).
        ...(signal.aborted ? { times: 0 } : { signal }),
        onRetry: ({ attempt, error, delayMs }) => {
          log.warn('the scheduler store did not open; trying again', error, {
            store: settings.store.name,
            attempt,
            delayMs,
          });
        },
      },
    );
    this._storeOpened = opening;
    opening.catch(() => {
      if (this._storeOpened === opening) {
        this._storeOpened = undefined;
      }
    });
    return opening;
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
    const now = new Date();
    return (
      pause !== undefined &&
      (pause.from === undefined || pause.from <= now) &&
      (pause.until === undefined || pause.until > now)
    );
  }

  private _switchOf(options: { readonly reason?: string; readonly by?: string }): JobSwitch {
    return {
      at: new Date(),
      ...(options.reason === undefined ? {} : { reason: options.reason }),
      ...byOf(options.by),
    };
  }

  /**
   * The control of a job, with its timed changes whose time has come done first. Each due change
   * is claimed in the store (`claimChange`): the pod that claims one writes the control back and
   * tells the hooks (`applied`), once; a pod that claims none takes the same result without
   * writing it.
   */
  private async _controlOf(job: string): Promise<JobControl> {
    const store = this._getSettings().store;
    const control = (await store.findControl(job)) ?? {};
    const now = new Date();
    const { done: read, due } = this._applyDue(control, now);
    if (due.length === 0) {
      return control;
    }
    const mine = await this._claimChanges(job, due);
    if (mine.length === 0) {
      return read;
    }
    // Applied again to what the store holds at the write: a change made between stays.
    const done = await this._writeControl(job, control, (c) => this._applyDue(c, now).done);
    for (const change of mine) {
      log.info('job change done', { job, ...change });
      this._controlChanged(job, 'applied', done, { changeId: change.id, ...byOf(change.by) });
    }
    return done;
  }

  /** The control with its timed changes due at `now` done, and those changes in their order. */
  private _applyDue(
    control: JobControl,
    now: Date,
  ): { readonly done: JobControl; readonly due: readonly JobChange[] } {
    const due = (control.changes ?? [])
      .filter((c) => c.at <= now)
      .sort((a, b) => a.at.getTime() - b.at.getTime());
    if (due.length === 0) {
      return { done: control, due };
    }
    let next: ControlDraft = {
      ...control,
      changes: (control.changes ?? []).filter((c) => c.at > now),
    };
    for (const change of due) {
      next =
        change.action === 'deactivate'
          ? {
              ...next,
              pause: { reason: change.reason ?? TIMED_REASON, at: change.at, ...byOf(change.by) },
            }
          : { ...next, pause: undefined };
    }
    return { done: tidy(next), due };
  }

  /**
   * Writes the control of a job: by compare-and-set when the store has `changeControl` (`change`
   * applied to the control it holds, again after a write between), else `change` of the control
   * read, replaced as it is (`setControl`; two pods that change one job at once may lose one).
   */
  private async _writeControl(
    job: string,
    read: JobControl,
    change: (control: JobControl) => JobControl,
  ): Promise<JobControl> {
    const store = this._getSettings().store;
    if (store.changeControl !== undefined) {
      return store.changeControl(job, change);
    }
    const next = change(read);
    await store.setControl(job, next);
    return next;
  }

  /**
   * The due changes this pod claims: all of them with a store without `claimChange`, else those
   * whose claim it won.
   */
  private async _claimChanges(job: string, due: readonly JobChange[]): Promise<JobChange[]> {
    const store = this._getSettings().store;
    if (store.claimChange === undefined) {
      return [...due];
    }
    const mine: JobChange[] = [];
    for (const change of due) {
      const isMine = await store.claimChange({
        claimId: runIds.change(job, change.id, change.at),
        job,
        changeId: change.id,
        at: change.at,
      });
      if (isMine) {
        mine.push(change);
      }
    }
    return mine;
  }

  /** Changes the control of a job in the store and tells the hooks. */
  private async _change(
    job: string,
    action: JobControlAction,
    change: (control: JobControl) => ControlDraft,
    extra: { readonly changeId?: string; readonly reason?: string; readonly by?: string },
  ): Promise<void> {
    await this._open();
    const read = await this._controlOf(job);
    const now = new Date();
    const control = await this._writeControl(job, read, (c) =>
      tidy(change(this._applyDue(c, now).done)),
    );
    this._controlChanged(job, action, control, extra);
  }

  private _controlChanged(
    job: string,
    action: JobControlAction,
    control: JobControl,
    extra: { readonly changeId?: string; readonly reason?: string; readonly by?: string },
  ): void {
    this._emit('controlChanged', () => ({
      service: systemInfo.serviceName ?? '',
      pod: systemInfo.instance,
      job,
      action,
      control,
      ...extra,
      at: new Date().toISOString(),
    }));
  }

  /** Tells the hooks what the process runs. */
  private _announce(): void {
    this._emit('announced', () => ({
      service: systemInfo.serviceName ?? '',
      version: systemInfo.version ?? '',
      pod: systemInfo.instance,
      jobs: [...this._jobs.values()].map((j): JobDeclaration => ({
        job: j.id,
        timezone: j.timezone,
        isEnabled: j.isEnabled,
        shouldRunOnStart: j.options.shouldRunOnStart === true,
        canOverlap: j.options.canOverlap === true,
        canDryRun: j.options.canDryRun === true,
        onError: j.options.onError ?? 'stop',
        misfirePolicy: j.options.misfirePolicy ?? 'skip',
        ...(j.options.description === undefined ? {} : { description: j.options.description }),
        ...(j.pattern === undefined ? {} : { pattern: j.pattern }),
        ...(j.options.timeoutMs === undefined ? {} : { timeoutMs: j.options.timeoutMs }),
      })),
      at: new Date().toISOString(),
    }));
  }

  /**
   * Consumes the command channels of a transport until the scheduler drains, all at once, each
   * waited for up to `openTimeoutMs`: a transport that does not answer holds the start once, not
   * once per channel.
   */
  private async _consume(transport: HookTransport): Promise<void> {
    if (this._consumed.has(transport)) {
      return;
    }
    this._consumed.add(transport);
    const settings = this._getSettings();
    await Promise.all(
      Object.values(SCHEDULER_COMMAND_CHANNELS).map((channel) =>
        this._consumeChannel(transport, channel, settings),
      ),
    );
  }

  /**
   * Consumes one command channel. A failure is logged and the scheduler goes on without it (the
   * other channels and the jobs work); so is a consume that takes longer than `openTimeoutMs`. One
   * that ends later takes commands from then on; when the scheduler drained meanwhile (or the
   * transport is no longer consumed), it is stopped at once, so no channel is left consumed.
   */
  private async _consumeChannel(
    transport: HookTransport,
    channel: string,
    settings: Settings,
  ): Promise<void> {
    let isLate = false;
    const consuming = Promise.resolve()
      .then(() =>
        transport.consume(channel, (data) => this.runCommand(channel, data), {
          mode: SHARED_COMMANDS.has(channel) ? 'shared' : 'broadcast',
        }),
      )
      .then(
        (stop) => {
          if (this._isDraining || !this._consumed.has(transport)) {
            void this._closeWithin(stop, settings.closeTimeoutMs, 'a command channel not stopped', {
              channel,
            });
            return;
          }
          this._stoppers.push({ channel, stop });
          if (isLate) {
            log.info('a command channel consumed late', { channel });
          }
        },
        (e: unknown) => {
          log.warn('a command channel not consumed', e, { channel });
        },
      );
    if ((await this._within(consuming, settings.openTimeoutMs)) === 'timeout') {
      isLate = true;
      log.warn('a command channel not consumed: timed out; the scheduler goes on without it', {
        channel,
        timeoutMs: settings.openTimeoutMs,
      });
    }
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
    options: RunOptions = {},
  ): Promise<RunRecord | undefined> {
    if (this._startWindowClosed(options.deadlineAt)) {
      return undefined;
    }
    await (options.isStoreOnly === true ? this._openStore() : this._open());
    // A drain or deadline may stop a run during any awaited startup step.
    if (this._startWindowClosed(options.deadlineAt)) {
      return undefined;
    }
    const settings = this._getSettings();
    let startedAt = new Date();
    let base: RunRecord = {
      job: job.id,
      runId,
      trigger,
      scheduledAt,
      startedAt,
      pod: systemInfo.instance,
      status: 'running',
      errorCount: 0,
      heartbeatAt: startedAt,
      correlationId: options.correlationId ?? runId,
      isDryRun: options.isDryRun === true,
      timezone: job.timezone,
      ...(options.payload === undefined ? {} : { payload: options.payload }),
      ...(job.pattern === undefined ? {} : { pattern: job.pattern }),
      ...(options.by === undefined ? {} : { triggeredBy: options.by }),
    };
    if (trigger !== 'manual') {
      let control: JobControl;
      try {
        control = await this._inTime('control', this._controlOf(job.id));
      } catch (e) {
        return this._storeDown(base, e);
      }
      if (this._startWindowClosed(options.deadlineAt)) {
        return undefined;
      }
      // A job the code disables is not timed; only a trigger from outside (`runDue`) gets here.
      const reason: SkipReason | undefined =
        !job.isEnabled || control.disabled !== undefined
          ? 'disabled'
          : control.stopped !== undefined
            ? 'stopped'
            : this._isPaused(control)
              ? 'paused'
              : undefined;
      if (reason !== undefined) {
        const skipped = this._skipped(base, reason);
        await this._write(skipped);
        this._finished(skipped);
        if (options.takeover?.status === 'running') {
          await this._abandonTakenOver(options.takeover, reason);
        }
        return skipped;
      }
    }
    if (this._slots?.isFull === true) {
      log.info('run waits for a free place', { job: job.id, runId });
    }
    await this._slots?.take();
    if (this._startWindowClosed(options.deadlineAt)) {
      this._slots?.give();
      return undefined;
    }
    // The run starts now: with the time before its wait it would be claimed as old as a dead one.
    startedAt = new Date(Date.now());
    base = { ...base, startedAt, heartbeatAt: startedAt };
    // A store without an overlap check of its own: the lock of `@leyyo/lock` keeps the overlap.
    const isLocked = job.options.canOverlap !== true && settings.store.hasOverlapCheck === false;
    let outcome: ClaimOutcome;
    try {
      outcome = await this._inTime(
        'claim',
        settings.store.claim(base, {
          canOverlap: job.options.canOverlap === true || isLocked,
          staleBefore: this._staleBefore(),
          staleMs: 3 * this._getSettings().heartbeatMs,
        }),
      );
    } catch (e) {
      this._slots?.give();
      return this._storeDown(base, e);
    }
    let lease: Lease | undefined;
    // Decided once: a run that skips its lock because the window closed never starts later, so a
    // locked job never runs without its lease.
    const isClosedBeforeLock = this._startWindowClosed(options.deadlineAt);
    if (outcome === 'claimed' && isLocked && !isClosedBeforeLock) {
      // After the claim of the run's id, so of the pods that claim one run, only its winner asks
      // for the lock; and before anything else: a run that does not get it is skipped.
      try {
        lease = await this._lockOf(job, options.takeover !== undefined);
      } catch (e) {
        this._slots?.give();
        const skipped = this._skipped(base, 'store-down');
        log.error('run skipped, the lock of the job cannot be taken', e, {
          job: job.id,
          runId,
        });
        await this._write(skipped);
        this._finished(skipped);
        return skipped;
      }
      if (lease === undefined) {
        outcome = 'overlap' as const;
        await this._write(this._skipped(base, 'overlap'));
      }
    }
    if (outcome === 'taken') {
      this._slots?.give();
      log.debug('run taken by another pod', { job: job.id, runId });
      if (options.takeover?.status === 'running') {
        await this._closeTakenOver(options.takeover, runId);
      }
      return undefined;
    }
    if (outcome === 'overlap') {
      this._slots?.give();
      const skipped = this._skipped(base, 'overlap');
      log.info('run skipped, the previous one is still going', { job: job.id, runId });
      this._finished(skipped);
      if (options.takeover?.status === 'running') {
        await this._abandonTakenOver(options.takeover, 'overlap');
      }
      return skipped;
    }
    const takeover = options.takeover;
    // The takeover id is claimed now: the dead run ends here before anything else, so a drain
    // that stops the new run never leaves it `running` with its takeover id taken.
    if (takeover?.status === 'interrupted') {
      // It ended already and its record says how; only its work is done again.
      log.warn('run cut short by a shutdown runs again', {
        job: job.id,
        runId,
        cutRunId: takeover.runId,
        pod: takeover.pod,
      });
    } else if (takeover !== undefined) {
      // This pod won the takeover (the claim of its id is atomic): the dead run ends here.
      const takenOver: RunRecord = {
        ...takeover,
        status: 'taken-over',
        finishedAt: startedAt,
        durationMs: startedAt.getTime() - takeover.startedAt.getTime(),
      };
      await this._write(takenOver);
      this._finished(takenOver);
      log.warn('run of a dead pod taken over', {
        job: job.id,
        runId,
        takenOver: takeover.runId,
        pod: takeover.pod,
      });
    }
    if (isClosedBeforeLock || this._startWindowClosed(options.deadlineAt)) {
      // Claimed but not started: the record says so, and the time is not run again.
      this._slots?.give();
      return this._notStarted(base, lease);
    }
    // A lazy job is imported here, on the pod that claimed the run, and only once; an isolated
    // one never here, its worker imports it.
    let loaded: LoadedJob | undefined;
    try {
      loaded = job.isolated === undefined ? await this._load(job) : undefined;
    } catch (e) {
      this._slots?.give();
      this._free(lease);
      return this._loadFailed(base, e);
    }
    if (this._startWindowClosed(options.deadlineAt)) {
      this._slots?.give();
      return this._notStarted(base, lease);
    }
    const previous =
      job.options.canResume === true
        ? takeover !== undefined
          ? this._previousOf(
              takeover.status === 'interrupted' ? takeover : { ...takeover, status: 'taken-over' },
            )
          : await this._findPrevious(job.id, runId)
        : undefined;
    if (this._startWindowClosed(options.deadlineAt)) {
      this._slots?.give();
      return this._notStarted(base, lease);
    }
    this._emit('started', () => base);
    return this._execute(
      job,
      loaded,
      base,
      previous,
      options.isStoreOnly === true,
      lease,
      options.carried,
    );
  }

  /**
   * Whether a drain has begun; read anew after every await of a run's start (a method, so the
   * compiler does not keep the value of an earlier check).
   */
  private _hasDrainBegun(): boolean {
    return this._isDraining;
  }

  /** Whether a run may no longer start: a drain began, or `deadlineAt` (monotonic) passed. */
  private _startWindowClosed(deadlineAt?: number): boolean {
    return this._hasDrainBegun() || (deadlineAt !== undefined && !(performance.now() < deadlineAt));
  }

  /**
   * Closes the dead run of a takeover that does not run it again (the job is paused, disabled or
   * stopped, or another run of it is going): `abandoned`, with why in `skipReason`. Its takeover
   * id holds a `skipped` record now, so no later beat could take it over; left `running`, it would
   * stay so for good.
   */
  private async _abandonTakenOver(dead: RunRecord, reason: SkipReason): Promise<void> {
    const now = new Date();
    const abandoned: RunRecord = {
      ...dead,
      status: 'abandoned',
      skipReason: reason,
      finishedAt: now,
      durationMs: now.getTime() - dead.startedAt.getTime(),
    };
    await this._write(abandoned);
    this._finished(abandoned);
    log.warn('run of a dead pod abandoned, its takeover was skipped', {
      job: dead.job,
      runId: dead.runId,
      pod: dead.pod,
      skipReason: reason,
    });
  }

  /**
   * Closes the dead run of a takeover whose id is taken: `taken-over`. The pod that claimed the id
   * does so itself right after its claim; one that got no answer to its claim, or died, left the
   * dead run `running`, and every beat would claim it again. So it is closed only once that claim
   * is older than a lease, and only while it is still the dead one read.
   */
  private async _closeTakenOver(dead: RunRecord, takeoverId: string): Promise<void> {
    const fields = { job: dead.job, runId: takeoverId, takenOver: dead.runId, pod: dead.pod };
    try {
      const store = this._getSettings().store;
      const takeover = await this._inTime('find-run', store.findRun(takeoverId));
      if (takeover === undefined || takeover.startedAt >= this._staleBefore()) {
        return;
      }
      const takenOver: RunRecord = {
        ...dead,
        status: 'taken-over',
        finishedAt: takeover.startedAt,
        durationMs: takeover.startedAt.getTime() - dead.startedAt.getTime(),
      };
      if (await this._closeDead(takenOver)) {
        this._finished(takenOver);
        log.warn('run of a dead pod taken over', fields);
      }
    } catch (e) {
      log.warn('the run of a dead pod could not be closed; the next look tries again', e, fields);
    }
  }

  /** Records a claimed run that was stopped before its handler could start. */
  private async _notStarted(base: RunRecord, lease?: Lease): Promise<RunRecord> {
    this._free(lease);
    const now = new Date();
    const record: RunRecord = {
      ...base,
      status: 'interrupted',
      finishedAt: now,
      durationMs: now.getTime() - base.startedAt.getTime(),
      ...this._againOf(base.job, 'interrupted'),
    };
    log.info('run did not start', {
      job: base.job,
      runId: base.runId,
      reason: this._hasDrainBegun() ? 'drain' : 'deadline',
    });
    await this._write(record);
    this._finished(record);
    return record;
  }

  /** How a run ends that a drain does not wait for any longer. */
  private _cutStatusOf(ctx: RunContext): RunStatus {
    if (!ctx.isDone) {
      return 'interrupted';
    }
    return ctx.errors.length === 0 ? 'success' : 'partial';
  }

  /** The mark of a cut run whose job is at least once: another pod does its work (`_takeOver`). */
  private _againOf(job: string, status: RunStatus): { shouldRunAgain?: true } {
    return status === 'interrupted' && this._jobs.get(job)?.options.delivery === 'at-least-once'
      ? { shouldRunAgain: true }
      : {};
  }

  /** The previous run as `ctx.previous` gives it. */
  private _previousOf(record: RunRecord): PreviousRun {
    return {
      runId: record.runId,
      status: record.status,
      startedAt: record.startedAt,
      ...(record.progress === undefined ? {} : { progress: record.progress }),
    };
  }

  /**
   * The newest earlier run of the job that ran (neither skipped nor running), when it did not
   * finish its work (`UNFINISHED`); `undefined` when it finished or there is none. A store that
   * cannot be read gives `undefined`: the run starts from the beginning.
   */
  private async _findPrevious(job: string, runId: string): Promise<PreviousRun | undefined> {
    const store = this._getSettings().store;
    try {
      for (let offset = 0; offset < 150; offset += 50) {
        const page = await this._inTime('list-runs', store.listRuns(job, { limit: 50, offset }));
        for (const record of page.items) {
          if (
            record.runId === runId ||
            record.status === 'skipped' ||
            record.status === 'running'
          ) {
            continue;
          }
          return UNFINISHED.has(record.status) ? this._previousOf(record) : undefined;
        }
        if (page.items.length < 50) {
          return undefined;
        }
      }
    } catch (e) {
      log.warn('the previous run could not be read; the run starts from the beginning', e, {
        job,
        runId,
      });
    }
    return undefined;
  }

  /**
   * A job with `delivery: 'at-least-once'` needs a store the pods share: a dead pod's run is seen
   * only there.
   * @throws {DeveloperError} `leyyo.scheduler.at-least-once-without-store`.
   */
  private _checkDelivery(): void {
    const store = this._getSettings().store;
    const jobs = [...this._jobs.values()].filter((j) => j.options.delivery === 'at-least-once');
    if (jobs.length > 0 && store.isShared === false) {
      throw setupError(
        'leyyo.scheduler.at-least-once-without-store',
        `${jobs.map((j) => j.id).join(', ')} ${jobs.length === 1 ? 'is' : 'are'} at least once, and the store is not shared`,
        {
          jobs: jobs.map((j) => j.id),
          store: store.name,
          hint: 'A run whose pod died is taken over by another pod, which sees it only in a store the pods share; the store in memory dies with its pod.',
          fix: "Attach a shared store in the setup: SchedulerRecords.create().configure({ store: 'main' }).attach() of @leyyo/scheduler-records; or leave delivery out for at most once.",
        },
      );
    }
  }

  /**
   * A job that cannot overlap on a store without an overlap check of its own
   * (`hasOverlapCheck: false`, `@leyyo/scheduler-records`) needs a lock store of `@leyyo/lock`:
   * the lock `scheduler:running:<job>` keeps its runs apart across pods.
   * @throws {DeveloperError} `leyyo.scheduler.overlap-without-lock-store`.
   */
  private _checkOverlap(): void {
    const store = this._getSettings().store;
    if (store.hasOverlapCheck !== false || locks.isConfigured) {
      return;
    }
    const jobs = [...this._jobs.values()].filter((j) => j.options.canOverlap !== true);
    if (jobs.length === 0) {
      return;
    }
    throw setupError(
      'leyyo.scheduler.overlap-without-lock-store',
      `${jobs.map((j) => j.id).join(', ')} cannot overlap, and no lock store is attached`,
      {
        jobs: jobs.map((j) => j.id),
        store: store.name,
        hint: `The store ${store.name} keeps no overlap itself: a run of a job that cannot overlap holds the lock scheduler:running:<job> of @leyyo/lock, in the lock store the application attaches.`,
        fix: "Attach one in the setup, before the scheduler starts: LockRecords.create().configure({ store: 'main' }).attach() of @leyyo/lock-records (a record store, the one of the scheduler's records does), or LockCache.create().configure({ cache: 'main' }).attach() of @leyyo/lock-cache (Redis). Or let the jobs overlap: @Scheduler({ canOverlap: true }).",
      },
    );
  }

  /**
   * A job with `misfirePolicy: 'run-once'` needs a shared store that knows the last planned time
   * (`lastScheduled`) and a timing provider that can tell the times of a pattern (`lastDue`).
   * @throws {DeveloperError} `leyyo.scheduler.run-once-without-store`,
   * `leyyo.scheduler.run-once-not-supported`.
   */
  private _checkMisfire(): void {
    const jobs = [...this._jobs.values()].filter(
      (j) => j.isEnabled && j.pattern !== undefined && j.options.misfirePolicy === 'run-once',
    );
    if (jobs.length === 0) {
      return;
    }
    const ids = jobs.map((j) => j.id);
    const store = this._getSettings().store;
    if (store.isShared === false || store.lastScheduled === undefined) {
      throw setupError(
        'leyyo.scheduler.run-once-without-store',
        `${ids.join(', ')} ${ids.length === 1 ? 'runs' : 'run'} a missed time once, and the store does not keep the last planned time`,
        {
          jobs: ids,
          store: store.name,
          hint: 'A missed time is one of the pattern after the newest planned run of the job; only a store the pods share, and that keeps it (lastScheduled), knows it after a restart.',
          fix: "Attach a shared store in the setup: SchedulerRecords.create().configure({ store: 'main' }).attach() of @leyyo/scheduler-records; or leave misfirePolicy out to skip missed times.",
        },
      );
    }
    const timing = this._provider;
    if (timing !== undefined && timing.lastDue === undefined) {
      throw setupError(
        'leyyo.scheduler.run-once-not-supported',
        `${ids.join(', ')} ${ids.length === 1 ? 'runs' : 'run'} a missed time once, and the timing provider ${timing.tech} cannot tell the times of a pattern`,
        {
          jobs: ids,
          provider: timing.tech,
          hint: 'The missed time is found from the pattern (lastDue of the provider); a provider that does no timing, such as a Kubernetes CronJob, leaves missed times to its platform (startingDeadlineSeconds).',
          fix: 'Leave misfirePolicy out for such a provider, or time the jobs with CronerProvider of @leyyo/scheduler-croner or NodeCronProvider of @leyyo/scheduler-node-cron.',
        },
      );
    }
  }

  /**
   * Runs once the latest time of the pattern missed while no pod ran the job
   * (`misfirePolicy: 'run-once'`): a time after the newest planned run in the store. Its id is the
   * id of a scheduled run of that time, so of the pods that start, one runs it, and a time that
   * did run is not run again. A job without planned runs (new, or its history removed) has missed
   * nothing.
   */
  private async _runMissed(job: MountedJob): Promise<void> {
    const store = this._getSettings().store;
    const timing = this._provider;
    if (
      job.pattern === undefined ||
      timing?.lastDue === undefined ||
      store.lastScheduled === undefined
    ) {
      return;
    }
    let last: Date | undefined;
    try {
      last = await store.lastScheduled(job.id);
    } catch (e) {
      log.warn('the last planned run could not be read; a missed time does not run', e, {
        job: job.id,
      });
      return;
    }
    if (last === undefined) {
      return;
    }
    const missed = timing.lastDue(job.pattern, job.timezone, last, new Date());
    if (missed === undefined) {
      return;
    }
    const at = toSecond(missed);
    log.info('a missed time runs once', {
      job: job.id,
      scheduledAt: at.toISOString(),
      lastScheduledAt: last.toISOString(),
    });
    await this._run(job, 'misfire', at, runIds.scheduled(job.id, at));
  }

  /**
   * Looks for the runs of dead pods: a `running` record whose heartbeat is older than 3 beats (its
   * lease ran out) and that is not a run of this process. For each job with `delivery:
   * 'at-least-once'`, on every beat, it is claimed under a takeover id (the same on every pod, so
   * one wins) and run again; so is an `interrupted` run marked `shouldRunAgain`, a lease after its
   * end, since a job that ignored its signal may work until its process exits. For the other jobs (`at-most-once`, the default), once per lease
   * (3 beats), it is closed `abandoned` (`_abandonDead`), so it never stays `running` for good.
   * Gives the runs it started (detached already): a tick waits for them.
   */
  private async _takeOver(deadlineAt?: number): Promise<Promise<RunRecord | undefined>[]> {
    const started: Promise<RunRecord | undefined>[] = [];
    if (this._startWindowClosed(deadlineAt)) {
      return started;
    }
    const settings = this._getSettings();
    const store = settings.store;
    const staleBefore = this._staleBefore();
    const now = Date.now();
    // The runs of jobs that are not taken over are read once per lease, not on every beat: a run
    // turns dead only 3 beats after its last heartbeat, and each look is a read per job.
    const isAbandonScan = now - this._lastAbandonScanAt >= 3 * settings.heartbeatMs;
    if (isAbandonScan) {
      this._lastAbandonScanAt = now;
    }
    const mine = new Set([...this._active].map((r) => r.record.runId));
    for (const job of this._jobs.values()) {
      if (this._startWindowClosed(deadlineAt)) {
        return started;
      }
      const isTakenOver = job.options.delivery === 'at-least-once';
      if (isTakenOver ? !job.isEnabled : !isAbandonScan) {
        continue;
      }
      let runs: readonly RunRecord[];
      try {
        const listing = store.listRuns(job.id, { limit: 20, offset: 0 });
        runs = (await this._inTime('list-runs', listing)).items;
      } catch (e) {
        log.warn('dead runs could not be looked for', e, { job: job.id });
        continue;
      }
      for (const old of runs) {
        const isDead = old.status === 'running' && (old.heartbeatAt ?? old.startedAt) < staleBefore;
        // Its record stays `interrupted`, so the run that did it again is looked for: it is newer,
        // and the newest runs are read here. The claim of its id decides when it is not found.
        const isCut =
          isTakenOver &&
          old.status === 'interrupted' &&
          old.shouldRunAgain === true &&
          (old.finishedAt ?? old.startedAt) < staleBefore &&
          !runs.some((r) => r.runId === runIds.takeover(old.runId));
        if ((!isDead && !isCut) || mine.has(old.runId) || this._takingOver.has(old.runId)) {
          continue;
        }
        if (this._startWindowClosed(deadlineAt)) {
          return started;
        }
        this._takingOver.add(old.runId);
        if (!isTakenOver) {
          try {
            await this._abandonDead(old);
          } finally {
            this._takingOver.delete(old.runId);
          }
          continue;
        }
        const running = this._run(job, 'takeover', old.scheduledAt, runIds.takeover(old.runId), {
          takeover: old,
          deadlineAt,
          isDryRun: old.isDryRun,
          ...(old.payload === undefined ? {} : { payload: old.payload }),
        }).finally(() => {
          this._takingOver.delete(old.runId);
        });
        this._detach(running, job);
        started.push(running);
      }
    }
    return started;
  }

  /**
   * Closes the run of a dead pod of a job that is not taken over (`at-most-once`): `abandoned`,
   * with a warning that names the job, the run, the pod that held it and when its lease ended. The
   * store writes it only while the record is still the dead one read (`abandon`), so of the pods
   * that read it one closes it, and a run whose pod wrote a heartbeat since stays as it is. A
   * failure is only logged: the next look tries again.
   */
  private async _abandonDead(dead: RunRecord): Promise<void> {
    const settings = this._getSettings();
    const lastBeat = dead.heartbeatAt ?? dead.startedAt;
    const leaseEndedAt = new Date(lastBeat.getTime() + 3 * settings.heartbeatMs);
    const now = new Date();
    const abandoned: RunRecord = {
      ...dead,
      status: 'abandoned',
      finishedAt: now,
      durationMs: now.getTime() - dead.startedAt.getTime(),
    };
    let isClosed: boolean;
    try {
      isClosed = await this._closeDead(abandoned);
    } catch (e) {
      log.warn('the run of a dead pod could not be closed; the next look tries again', e, {
        job: dead.job,
        runId: dead.runId,
        pod: dead.pod,
      });
      return;
    }
    if (!isClosed) {
      return;
    }
    this._finished(abandoned);
    log.warn('run of a dead pod abandoned, its lease ran out', {
      job: dead.job,
      runId: dead.runId,
      pod: dead.pod,
      leaseEndedAt: leaseEndedAt.toISOString(),
      scheduledAt: dead.scheduledAt.toISOString(),
    });
  }

  /**
   * Writes the end of a dead run while it is still the dead one read; whether this call wrote it.
   */
  private _closeDead(ended: RunRecord): Promise<boolean> {
    const store = this._getSettings().store;
    return this._inTime(
      'abandon',
      store.abandon === undefined
        ? this._abandonByUpdate(store, ended, ended.heartbeatAt ?? ended.startedAt)
        : store.abandon(ended),
    );
  }

  /**
   * `abandon` of a store without it: reads the run again and writes it while it is still the dead
   * one. Not atomic: two pods that read it at once may both close it and log it.
   */
  private async _abandonByUpdate(
    store: SchedulerStore,
    abandoned: RunRecord,
    lastBeat: Date,
  ): Promise<boolean> {
    const stored = await store.findRun(abandoned.runId);
    if (
      stored?.status !== 'running' ||
      (stored.heartbeatAt ?? stored.startedAt).getTime() !== lastBeat.getTime()
    ) {
      return false;
    }
    await store.update(abandoned);
    return true;
  }

  /**
   * A run started in the background (a timer, the start, a takeover): it rejects only when the
   * scheduler cannot open (its store, an extension), so that run fails and is logged, never the
   * process.
   */
  private _detach(running: Promise<unknown>, job: { readonly id: string }): void {
    running.catch((e: unknown) => {
      log.error('a run could not start', e, { job: job.id });
    });
  }

  /** The progress as text, to tell a change; `undefined` for one that is not JSON (a bigint). */
  private _shownProgress(progress: SchedulerProgress): string | undefined {
    try {
      return JSON.stringify(progress);
    } catch {
      return undefined;
    }
  }

  /**
   * The answer of a call to the store, waited for at most `storeTimeoutMs`: one that never comes
   * (a connection that died without a word) would end the look for dead runs for good, and hold the
   * place of a run. A claim that still gets through later leaves a run without a heartbeat, which is
   * closed or taken over as the run of a dead pod.
   * @throws {ServiceUnavailableError} When the store took longer.
   */
  private async _inTime<T>(op: string, work: Promise<T>): Promise<T> {
    const timeoutMs = this._getSettings().storeTimeoutMs;
    if (await timeLimits.outlasts(work, timeoutMs)) {
      throw new ServiceUnavailableError('The store of the scheduler did not answer in time', {
        store: this._getSettings().store.name,
        op,
        timeoutMs,
      });
    }
    return work;
  }

  private _storeDown(base: RunRecord, e: unknown): Promise<RunRecord> {
    const skipped = this._skipped(base, 'store-down');
    log.error('run skipped, the store cannot be reached', e, { job: base.job, runId: base.runId });
    this._finished(skipped);
    return Promise.resolve(skipped);
  }

  private _execute(
    job: MountedJob,
    loaded: LoadedJob | undefined,
    base: RunRecord,
    previous: PreviousRun | undefined,
    shouldCloseAtEnding: boolean,
    lease?: Lease,
    carried?: Readonly<Record<string, string>>,
  ): Promise<RunRecord> {
    const settings = this._getSettings();
    const controller = new AbortController();
    const ctx = new RunContext(
      base,
      controller.signal,
      job.options.onError ?? 'stop',
      previous,
      lease?.fence,
    );
    let resolveDone: (record: RunRecord) => void = () => undefined;
    const run: ActiveRun = {
      record: base,
      ctx,
      controller,
      isClosed: false,
      shouldCloseAtEnding,
      done: new Promise<RunRecord>((resolve) => {
        resolveDone = resolve;
      }),
      writes: Promise.resolve(),
      inFlight: 0,
      // The claim's; the job may have been locked and loaded since.
      lastBeatAt: base.startedAt.getTime(),
      ...(lease === undefined ? {} : { lease }),
    };
    this._active.add(run);
    if (lease !== undefined) {
      // Renewed every beat, by the lock's own timer for the same reason as the heartbeat's below.
      locks.keepAlive(lease, settings.heartbeatMs);
      lease.signal.addEventListener(
        'abort',
        () => {
          this._lockLost(run);
        },
        { once: true },
      );
    }
    // A timer of the run's own, not `backgroundWork.every`: it beats while the run goes on, also
    // inside the invocation of a platform cron on an edge isolate, where a loop of `every` would
    // wait for the next tick and other pods would take the run over as dead. Its writes are
    // counted as pending work (`_heartbeat`).
    run.heartbeat = setInterval(() => {
      this._heartbeat(run);
    }, settings.heartbeatMs);
    run.heartbeat.unref();
    if (Date.now() - run.lastBeatAt >= settings.heartbeatMs) {
      // A slow claim, lock or load took the time of a beat already.
      this._heartbeat(run);
    }
    let timeout: NodeJS.Timeout | undefined;
    const timeoutMs = job.options.timeoutMs;
    const deadline = timeoutMs === undefined ? undefined : Date.now() + timeoutMs;
    /** Ends the run `timeout`: at `timeoutMs`, or at the deadline of its isolated worker. */
    const onTimeout = (): void => {
      if (timeoutMs === undefined || run.ending !== undefined || run.isClosed) {
        return;
      }
      clearTimeout(timeout);
      const error = new RunTimeoutError({ job: job.id, runId: base.runId, timeoutMs });
      log.warn('run timed out; it keeps its place until its job returns', {
        job: job.id,
        runId: base.runId,
        timeoutMs,
      });
      // Counted as pending work: the stop waits for the record written at the timeout.
      backgroundWork.defer(
        this._end(run, { status: 'timeout', error: runErrorOf(error, undefined) }, error).then(
          () => {
            if (shouldCloseAtEnding) {
              // The process of one job exits now: its record is final, the job dies with it.
              resolveDone(run.record);
            }
          },
        ),
      );
    };
    if (timeoutMs !== undefined) {
      timeout = setTimeout(onTimeout, timeoutMs);
      timeout.unref();
    }
    const setup = (): void => {
      if (asl.isActive) {
        asl.setCorrelationId(base.correlationId);
        if (carried !== undefined) {
          // The triggering call is of this process: trusted (scheduler-317).
          propagation.fromInbound(carried, { trusted: true });
        }
        // The call fields of the run (`ctx.9`), all or none.
        cronCall.setAll({
          job: base.job,
          runId: base.runId,
          attempt: 1,
          scheduledAt: base.scheduledAt.toISOString(),
        });
        callHandler.set('source', base.job);
      }
    };
    const invoke = (): Promise<RunOutcome> =>
      loaded === undefined
        ? this._invokeIsolated(job, run, base, previous, deadline, setup, onTimeout)
        : loaded.plan.invoke(ctx, setup);
    // The run is known inside its job, so a drain the job begins never waits for the job itself.
    void this._ownRun
      .run(run, invoke)
      .then(async (result) => {
        clearTimeout(timeout);
        run.grace?.();
        if (run.isClosed) {
          log.info('run ended after its record was closed', {
            job: job.id,
            runId: base.runId,
            status: run.record.status,
            isOk: result.ok,
          });
          return;
        }
        if (run.ending !== undefined) {
          // Timed out or cancelled: the job returned at last, and frees its place now.
          await this._close(run, run.ending, ctx);
          return;
        }
        const first = ctx.errors[0];
        const isCut = controller.signal.aborted && this._isDraining && !ctx.isDone;
        if (result.ok) {
          // A job that breaks its loop on the signal returns like one that finished; what is left
          // of its work must show, so a job that watches its signal is taken as cut short.
          const status: RunStatus =
            isCut && ctx.hasReadSignal
              ? 'interrupted'
              : first === undefined
                ? 'success'
                : 'partial';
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
            status: isCut ? 'interrupted' : 'failed',
            error,
          },
          ctx,
          // The error that ended the run counts too, unless it was added with `ctx.addError`.
          ctx.errors.includes(result.error) ? undefined : result.error,
        );
      })
      // Its steps handle their own failures; one that slips through is logged, never an
      // unhandled rejection, and the run still ends.
      .catch((e: unknown) => {
        log.error('a run could not be closed', e, { job: job.id, runId: base.runId });
      })
      .finally(() => {
        resolveDone(run.record);
      });
    return run.done;
  }

  /**
   * Runs a run of an isolated job in a worker of its own (`isolated.entry(fqn, url)`), from a
   * `cron` context with the run's correlation id and fields, which the worker takes over: the
   * run's signal aborts the worker, the deadline of `timeoutMs` goes with it, its progress and the
   * errors it adds come back as notices. The class is never imported here. A failure before the
   * job's `run` began (the worker did not start, its module does not export the class) or of the
   * worker itself is logged here; one of the job was logged in the worker.
   */
  private async _invokeIsolated(
    job: MountedJob,
    run: ActiveRun,
    base: RunRecord,
    previous: PreviousRun | undefined,
    deadline: number | undefined,
    setup: () => void,
    onTimeout: () => void,
  ): Promise<RunOutcome> {
    const target = job.isolated;
    if (target === undefined) {
      return { ok: false, error: new JobNotFoundError({ job: job.id }) };
    }
    const ctx = run.ctx;
    const data: IsolatedRunData = {
      job: base.job,
      runId: base.runId,
      trigger: base.trigger,
      scheduledAt: base.scheduledAt,
      startedAt: base.startedAt,
      payload: base.payload,
      isDryRun: base.isDryRun,
      previous,
      fence: ctx.fence,
      onError: job.options.onError ?? 'stop',
      correlationId: base.correlationId,
      hash: lazyRecords.find(job.id)?.hash,
    };
    // An object: the notice handler sets it, which narrowing of a `let` would not see.
    const state = { isStarted: false };
    const onNotice = (value: unknown): void => {
      // The worker sends what `isolatedJobRunner` writes.
      const notice = value as IsolatedRunNotice;
      if (notice.type === 'started') {
        state.isStarted = true;
      } else if (notice.type === 'progress') {
        ctx.setProgress(notice.progress);
      } else if (notice.type === 'done') {
        ctx.markDone();
      } else {
        ctx.errors.push(isolatedJobRunner.errorOf(notice));
        ctx.refs.push(notice.ref);
      }
    };
    try {
      const answer = await asl.run(
        'cron',
        () => {
          setup();
          return isolated.entry<BaseScheduler>(target.fqn, target.url).run('runIsolated', [data], {
            signal: run.controller.signal,
            ...(deadline === undefined ? {} : { deadline }),
            // The grace of a job that ignores its signal: then its worker is terminated.
            abortGraceMs: this._getSettings().heartbeatMs,
            onNotice,
          });
        },
        { correlationId: base.correlationId },
      );
      if (answer.ok) {
        return { ok: true, body: answer.body };
      }
      // The notice of the added error came before the answer, on the same port.
      const added: BaseError | undefined = ctx.errors[answer.added];
      return {
        ok: false,
        error:
          added ??
          new DeveloperError(
            'leyyo.scheduler.isolated-error-lost',
            'The error that ended an isolated run did not reach the main thread',
            { job: job.id, runId: base.runId, index: answer.added },
          ),
      };
    } catch (e) {
      const error = BaseError.cast(e);
      if (e instanceof IsolatedAbortedError && ctx.isDone) {
        // The call ends at the abort, before the worker answers; its work was done by then.
        return { ok: true, body: undefined };
      }
      if (e instanceof IsolatedTimeoutError) {
        // The worker's deadline came before the run's own timer: the run ends `timeout` alike.
        onTimeout();
      } else if (!state.isStarted || e instanceof IsolatedWorkerError) {
        log.error('isolated run failed in its worker', error, {
          job: job.id,
          runId: base.runId,
          isStarted: state.isStarted,
        });
      }
      return { ok: false, error };
    }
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
    run.grace?.();
    run.alive = run.record;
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
      ...this._againOf(run.record.job, end.status),
    };
    const closing = this._finishRecording(run).finally(() => {
      this._closing.delete(closing);
    });
    this._closing.add(closing);
    await closing;
    this._warnNoKey(run.record, ctx);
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
      // Only the shape of the result: its values may be personal or secret (log.3.5).
      ...(run.record.result === undefined ? {} : { result: this._shapeOf(run.record.result) }),
    });
    this._finished(run.record);
  }

  /**
   * Persists the outcome and runs the bounded cleanup steps for this run. The lock of the run is
   * freed first, next to the final write and not after it (scheduler-327): the job has returned,
   * so the lock keeps nothing apart any more, and a final write that is tried again for half a
   * minute must not keep it held until the shutdown closes its store (then it stays held for its
   * lease, and every pod skips the job's times as `overlap`). The overlap of the next run is the
   * lock's alone on such a store (`hasOverlapCheck: false`), so a record still `running` for the
   * milliseconds of its write lets nothing run twice.
   */
  private async _finishRecording(run: ActiveRun): Promise<void> {
    const releasing = run.lease === undefined ? undefined : this._release(run.lease);
    await this._writeFinal(run);
    clearInterval(run.heartbeat);
    delete run.heartbeat;
    await Promise.all([releasing, this._purge()]);
  }

  /** The type and size of a result, for the log: never its values. */
  private _shapeOf(result: SchedulerResult): { type: string; keys: number; bytes: number } {
    let bytes: number;
    try {
      bytes = Buffer.byteLength(JSON.stringify(result));
    } catch {
      bytes = -1;
    }
    return {
      type: Array.isArray(result) ? 'array' : typeof result,
      keys: Object.keys(result).length,
      bytes,
    };
  }

  /**
   * A job with `canResume` whose run ended without a `key` in its progress has nowhere to go on
   * from: logged once per job.
   */
  private _warnNoKey(record: RunRecord, ctx: RunContext | undefined): void {
    const job = this._jobs.get(record.job);
    if (
      job?.options.canResume !== true ||
      ctx === undefined ||
      ctx.progress?.key !== undefined ||
      this._warnedNoKey.has(record.job)
    ) {
      return;
    }
    this._warnedNoKey.add(record.job);
    log.warn('a resumable job wrote no key; its next run has nowhere to go on from', {
      job: record.job,
      runId: record.runId,
      fix: "ctx.setProgress({ current, total, key: 'the item being worked on' })",
    });
  }

  /**
   * Writes the heartbeat of a run: its `running` record with a fresh `heartbeatAt` and its
   * progress, or, while its final record is retried, the last `running` record (a store keeps an
   * ended record as it is, so a late beat never undoes the end). A beat still on its way skips
   * this one; every write of the run waits for the one before (`_inTurn`).
   */
  private _heartbeat(run: ActiveRun): void {
    // Checked before the skip below: a heartbeat that hangs counts as one that failed.
    this._fenceLease(run);
    if (run.beat !== undefined) {
      return;
    }
    const now = new Date();
    let record: RunRecord;
    if (run.isClosed) {
      record = { ...(run.alive ?? run.record), status: 'running', heartbeatAt: now };
    } else {
      const progress = run.ctx.progress;
      run.record = {
        ...run.record,
        heartbeatAt: now,
        ...(progress === undefined ? {} : { progress }),
      };
      record = run.record;
      const shown = progress === undefined ? undefined : this._shownProgress(progress);
      if (shown !== undefined && shown !== run.lastProgress) {
        run.lastProgress = shown;
        this._emit('progressed', () => record);
      }
    }
    const store = this._getSettings().store;
    // The time the record carries: what the store and the other pods judge the run by.
    const beatAt = now.getTime();
    run.beat = this._inTurn(run, async () => {
      if (run.heartbeat !== undefined) {
        await store.update(record);
      }
    })
      .then(() => {
        run.lastBeatAt = Math.max(run.lastBeatAt, beatAt);
      })
      .catch((e: unknown) => {
        log.warn('heartbeat not written', e, { job: record.job, runId: record.runId });
      })
      .finally(() => {
        run.beat = undefined;
      });
    // The stop waits for a heartbeat on its way before the shutdown hooks close the store.
    backgroundWork.defer(run.beat);
  }

  /**
   * The lock `scheduler:running:<job>` of a run of a job that cannot overlap, or `undefined` when
   * another run of the job holds it. Its lease lasts three beats, as a heartbeat counts a run as
   * stuck after three; a takeover waits one beat for the lock of the dead run to run out.
   * @throws {DeveloperError} `leyyo.lock.memory-refused` of `@leyyo/lock` when no lock store is
   * attached outside `development` and `test` (a memory `main` is refused there without a reason).
   */
  private async _lockOf(job: MountedJob, isTakeover: boolean): Promise<Lease | undefined> {
    const heartbeatMs = this._getSettings().heartbeatMs;
    const key = `${OVERLAP_LOCK_PREFIX}${job.id}`;
    const leaseMs = 3 * heartbeatMs;
    if (!isTakeover) {
      return locks.tryAcquire(key, { leaseMs });
    }
    try {
      return await locks.acquire(key, { leaseMs, waitMs: heartbeatMs });
    } catch (e) {
      if (e instanceof LockHeldError) {
        return undefined;
      }
      throw e;
    }
  }

  /**
   * The lock of a running run was lost (a renewal found another holder, or the lease ran out
   * before a renewal got through): its signal is aborted with `RunLeaseLostError`, as when its
   * heartbeats stop, since another run of the job may start now. A lock freed at the end does
   * nothing here: the run is closed first.
   */
  private _lockLost(run: ActiveRun): void {
    if (run.isClosed || run.ending !== undefined) {
      return;
    }
    const { job, runId } = run.record;
    const lock = run.lease?.key;
    const error = new RunLeaseLostError({ job, runId, lock });
    log.warn('run aborted: the lock of its job was lost and another run of it may start', {
      job,
      runId,
      lock,
      hint: 'The lock store did not take the renewals of the lock in time, or another holder took the key.',
    });
    this._end(run, { status: 'failed', error: runErrorOf(error, undefined) }, error).catch(
      (e: unknown) => {
        log.error('a run that lost its lock could not be ended', e, { job, runId });
      },
    );
  }

  /**
   * Frees the lock of a run. The wait for the lock store has no limit until a drain begins; from
   * then on it is bounded by `closeTimeoutMs` (a lock left behind runs out by its lease).
   */
  private async _release(lease: Lease): Promise<void> {
    const releasing = this._releaseWithin(lease).finally(() => {
      this._releasing.delete(releasing);
    });
    this._releasing.add(releasing);
    await releasing;
  }

  /**
   * The release of `_release`. The call to the lock store is counted as pending work of core
   * (`backgroundWork.defer`) also when the bound of the drain gave up on it, so the stop waits
   * for it (within its share of the stop) before the shutdown hooks close the store.
   */
  private async _releaseWithin(lease: Lease): Promise<void> {
    const releasing = Promise.resolve()
      .then(() => locks.release(lease))
      .catch((e: unknown) => {
        log.warn('the lock of a run could not be freed; its lease runs out by itself', e, {
          lock: lease.key,
        });
      });
    backgroundWork.defer(releasing);
    const { closeTimeoutMs } = this._getSettings();
    if (await this._outlastsDrain(releasing, closeTimeoutMs)) {
      log.warn('a close step timed out', {
        lock: lease.key,
        step: 'the lock of a run could not be freed; its lease runs out by itself',
        timeoutMs: closeTimeoutMs,
      });
    }
  }

  /**
   * Waits for `work`, with no limit until a drain begins (a plain run waits for its store as long
   * as it takes); once a drain has begun, at most `budgetMs` from its start (or from now, when it
   * began already). Whether the budget ran out first; a failure of `work` counts as its end.
   */
  private async _outlastsDrain(work: Promise<unknown>, budgetMs: number): Promise<boolean> {
    const drain = this._openAbort.signal;
    let timer: NodeJS.Timeout | undefined;
    let onDrain: (() => void) | undefined;
    const bound = new Promise<'timeout'>((resolve) => {
      onDrain = () => {
        timer = setTimeout(() => {
          resolve('timeout');
        }, budgetMs);
        timer.unref();
      };
      if (drain.aborted) {
        onDrain();
      } else {
        drain.addEventListener('abort', onDrain, { once: true });
      }
    });
    try {
      const result = await Promise.race([
        work.then(
          () => 'done' as const,
          () => 'done' as const,
        ),
        bound,
      ]);
      return result === 'timeout';
    } finally {
      clearTimeout(timer);
      if (onDrain !== undefined) {
        drain.removeEventListener('abort', onDrain);
      }
    }
  }

  /** Frees the lock of a run that does not start, in the background; nothing without one. */
  private _free(lease: Lease | undefined): void {
    if (lease !== undefined) {
      backgroundWork.defer(this._release(lease));
    }
  }

  /**
   * Self-fencing: another pod takes a job over once its run's heartbeat is older than three beats
   * (`staleMs` of the claim). When the store has taken no heartbeat of a running run for two beats
   * (one beat less, the safety margin), the run may lose its lease before it can tell: its signal
   * is aborted with `RunLeaseLostError`, so the job stops before another pod runs it too. The run
   * ends as `failed`; its record is written when the store takes writes again (the retries of the
   * final write). A job that ignores its signal is closed after the grace of `_end`.
   */
  private _fenceLease(run: ActiveRun): void {
    if (run.isClosed || run.ending !== undefined) {
      return;
    }
    const sinceMs = Date.now() - run.lastBeatAt;
    const fenceMs = 2 * this._getSettings().heartbeatMs;
    if (sinceMs < fenceMs) {
      return;
    }
    const { job, runId } = run.record;
    const error = new RunLeaseLostError({ job, runId, sinceMs });
    log.warn('run aborted: no heartbeat was written and another pod may take its job over', {
      job,
      runId,
      sinceMs,
      fenceMs,
      hint: 'The store did not take the heartbeats of the run; another pod takes a run over after three beats without one.',
    });
    this._end(run, { status: 'failed', error: runErrorOf(error, undefined) }, error).catch(
      (e: unknown) => {
        log.error('a run that lost its lease could not be ended', e, { job, runId });
      },
    );
  }

  /**
   * Runs a write of a run's record after the writes before it, failed or not; at once when none is
   * on its way.
   */
  private _inTurn(run: ActiveRun, write: () => Promise<void>): Promise<void> {
    const result = run.inFlight === 0 ? (async () => write())() : run.writes.then(write);
    run.inFlight++;
    run.writes = result
      .catch(() => undefined)
      .finally(() => {
        run.inFlight--;
      });
    return result;
  }

  /**
   * Writes the final record of a run, after a heartbeat on its way; a failure is tried again, 5
   * times over about 30 seconds (`FINAL_WRITE_RETRY`), while the heartbeat keeps the record
   * fresh. Outside a drain it waits for the store with no limit, so a slow store never leaves the
   * record `running` behind a run that ended; once a drain begins, its budget (the retries and
   * `closeTimeoutMs`, counted from the drain's start) bounds waiting for a stuck heartbeat or
   * final write.
   */
  private async _writeFinal(run: ActiveRun): Promise<void> {
    const { store, closeTimeoutMs } = this._getSettings();
    const timeoutMs = this._finalWriteBudgetMs(closeTimeoutMs);
    const controller = new AbortController();
    const { job, runId } = run.record;
    try {
      const writing = retryTool.run(
        async (attempt) => {
          await this._inTurn(run, () => {
            controller.signal.throwIfAborted();
            return store.update(run.record);
          });
          if (attempt > 1) {
            log.info('run record written after a retry', { job, runId, attempt });
          }
        },
        {
          ...FINAL_WRITE_RETRY,
          signal: controller.signal,
          onRetry: ({ attempt, error, delayMs }) => {
            log.warn('run record not written; trying again', error, {
              job,
              runId,
              attempt,
              delayMs,
            });
          },
        },
      );
      if (await this._outlastsDrain(writing, timeoutMs)) {
        // A leyyo error as the reason: a write still queued throws it, never a DOMException.
        controller.abort(
          new ServiceUnavailableError('The final write of a run exceeded the drain budget', {
            job,
            runId,
            timeoutMs,
          }),
        );
        writing.catch(() => undefined);
        log.error('the final write of a run exceeded the drain budget', {
          job,
          runId,
          timeoutMs,
          status: run.record.status,
        });
        return;
      }
      await writing;
    } catch (e) {
      log.error('run record not written', e, {
        job,
        runId,
        attempts: FINAL_WRITE_RETRY.times + 1,
        status: run.record.status,
        hint: 'The record stays running; with at-least-once delivery another pod takes the run over and runs the job again.',
      });
    }
  }

  private async _write(record: RunRecord): Promise<void> {
    try {
      await this._getSettings().store.update(record);
    } catch (e) {
      log.error('run record not written', e, { job: record.job, runId: record.runId });
    }
  }

  /** A run ended or was skipped: counted and sent to the hooks. */
  private _finished(record: RunRecord): void {
    schedulerMetrics.finished(record.job, record.status);
    this._emit('finished', () => record);
  }

  /**
   * Sends an event to the hooks, after the work and without waiting (`HookSet`); `build` runs only
   * when a hook is attached, and a failure is only logged.
   */
  private _emit(event: keyof SchedulerHook, build: () => object): void {
    if (!this._hooks.isEmpty) {
      this._hooks.$leyyo.emit(event, build);
    }
  }

  /**
   * Removes runs older than 30 days, at most once a day, unless a hook keeps the history. The
   * memory store's cap per job (`maxRunsPerJob`) is the store's own and applies either way.
   */
  private async _purge(): Promise<void> {
    const settings = this._getSettings();
    const now = Date.now();
    if (this._isKeepingHistory || this._purging !== undefined || now - this._lastPurgeAt < DAY_MS) {
      return;
    }
    this._lastPurgeAt = now;
    const pending = Promise.resolve().then(() =>
      settings.store.purge(new Date(now - KEEP_DAYS * DAY_MS)),
    );
    this._purging = pending;
    const settled = pending
      .then((removed) => {
        if (removed > 0) {
          log.info('old runs removed', { removed });
        }
      })
      .catch((e: unknown) => {
        log.warn('old runs not removed', e);
      })
      .finally(() => {
        if (this._purging === pending) {
          this._purging = undefined;
        }
      });
    // The run's result never waits for the cleanup of other runs; a drain waits for it, at most
    // `closeTimeoutMs` (`_waitPurge`).
    if (this._isDraining) {
      await this._waitPurge(settled, settings.closeTimeoutMs);
    }
  }

  /** Waits for a purge on its way during a drain, at most `timeoutMs`; a longer one is logged. */
  private async _waitPurge(purging: Promise<unknown>, timeoutMs: number): Promise<void> {
    if (await this._outlastsDrain(purging, timeoutMs)) {
      log.warn('old run cleanup did not confirm in time', { timeoutMs });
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
        hint: 'A manual run gets a new id, so the store always claims it; this is an internal assertion an application cannot trigger.',
        fix: 'This is a bug of leyyo; report it with the stack.',
      },
    );
  }
}

/** The jobs of the process: `scheduler.trigger(InvoiceScheduler)`, `scheduler.pause(...)`. */
export const scheduler: SchedulerEngine = new SchedulerEngineImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.scheduler.scheduler', () => {
  scheduler.$testReset();
});
