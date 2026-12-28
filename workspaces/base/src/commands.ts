import { asl, BadRequestError, hubSigning, logger, systemInfo, type HubRefusal } from '@leyyo/core';
import { InvalidChangeError } from './invalid-change.error.ts';
import { InvalidTimeError } from './invalid-time.error.ts';
import { JobNotFoundError } from './job-not-found.error.ts';
import { RunNotActiveError } from './run-not-active.error.ts';
import { RunNotFoundError } from './run-not-found.error.ts';
import type { RunRecord } from './run.ts';
import { ScheduledActionItems, type ScheduledAction } from './scheduled-action.ts';
import type { JobState, SchedulerEngine } from './scheduler.ts';
import { FQN } from './leyyo/namespace.ts';

/** A change of a job planned for a time, as a command gives it. */
export interface ScheduledChange {
  /** Given by the caller; `unschedule` removes it by this id. A change with the same id is replaced. */
  readonly id: string;
  /** `deactivate` pauses the job at `at`; `activate` ends its pause. */
  readonly action: ScheduledAction;
  /**
   * ISO 8601.
   * @see ISO 8601
   */
  readonly at: string;
  /** The reason of the pause a `deactivate` sets. */
  readonly reason?: string;
  /** Who planned it. */
  readonly by?: string;
}

/**
 * The commands of the scheduler (leyyo/common-mono's `docs/hooks.md`, section 5): one path for the
 * command channels of a transport, the broker plug and the HTTP routes under `/leyyo/scheduler/`.
 * Jobs are named by their identity (their class's FQN), times are ISO 8601 strings.
 * `scheduler.commands` is the scheduler's own.
 * @see ISO 8601
 */
export interface SchedulerCommands {
  /**
   * Runs a job now; answers with the run's id without waiting for the run.
   * @throws {JobNotFoundError}
   * @throws {DryRunRefusedError}
   */
  trigger(
    job: string,
    options?: { readonly payload?: unknown; readonly isDryRun?: boolean; readonly by?: string },
  ): Promise<{ readonly runId: string }>;
  /**
   * Pauses (deactivates) a job from `from` (at once without it) until `until` (until resumed).
   * @throws {JobNotFoundError}
   * @throws {InvalidTimeError}
   */
  pause(
    job: string,
    options: {
      readonly reason: string;
      readonly from?: string;
      readonly until?: string;
      readonly by?: string;
    },
  ): Promise<void>;
  /**
   * Ends a pause (activates the job).
   * @throws {JobNotFoundError}
   */
  resume(job: string, options?: { readonly by?: string }): Promise<void>;
  /**
   * Ends the remote `disable`; a job the code disables stays disabled.
   * @throws {JobNotFoundError}
   */
  enable(job: string, options?: { readonly reason?: string; readonly by?: string }): Promise<void>;
  /**
   * Disables a job from outside: a switch over the code's `isEnabled`; its runs are skipped.
   * @throws {JobNotFoundError}
   */
  disable(job: string, options?: { readonly reason?: string; readonly by?: string }): Promise<void>;
  /**
   * Plans an activation or a deactivation for a time; kept in the store and done before the
   * first run after it.
   * @throws {JobNotFoundError}
   * @throws {InvalidTimeError}
   * @throws {InvalidChangeError}
   */
  schedule(job: string, change: ScheduledChange): Promise<void>;
  /**
   * Removes a timed change that is not done yet.
   * @throws {JobNotFoundError}
   */
  unschedule(job: string, changeId: string): Promise<void>;
  /**
   * Aborts a run's `ctx.signal`; the run ends `cancelled`.
   * @throws {RunNotFoundError}
   * @throws {RunNotActiveError} for a run that is not running in this process.
   */
  cancel(
    runId: string,
    options?: { readonly reason?: string; readonly by?: string },
  ): Promise<void>;
  /**
   * A stuck run becomes `abandoned`.
   * @throws {RunNotFoundError}
   * @throws {RunNotStuckError}
   */
  clear(runId: string): Promise<RunRecord>;
  /** Stops every job of the service: their runs are skipped (`stopped`) until `startAll`. */
  stopAll(options?: { readonly reason?: string; readonly by?: string }): Promise<void>;
  /** Ends `stopAll`. */
  startAll(options?: { readonly reason?: string; readonly by?: string }): Promise<void>;
  /**
   * What a job is now.
   * @throws {JobNotFoundError}
   */
  state(job: string): Promise<JobState>;
  /** Every job of the process with its state. */
  jobs(): Promise<readonly JobState[]>;
}

/**
 * The command channels (`{area}.{command}`): a transport attached with `scheduler.hook(...)` is
 * consumed on them, and the broker plug takes them as topics.
 */
export const SCHEDULER_COMMAND_CHANNELS = {
  triggerJob: 'scheduler.trigger-job',
  pauseJob: 'scheduler.pause-job',
  resumeJob: 'scheduler.resume-job',
  enableJob: 'scheduler.enable-job',
  disableJob: 'scheduler.disable-job',
  scheduleChange: 'scheduler.schedule-change',
  unscheduleChange: 'scheduler.unschedule-change',
  cancelRun: 'scheduler.cancel-run',
  clearRun: 'scheduler.clear-run',
  stopAll: 'scheduler.stop-all',
  startAll: 'scheduler.start-all',
} as const;

/**
 * The target of a command from a transport or a broker: every command's data may name the service
 * that runs it. A scheduler runs a command only when `service` is missing or equals its own service
 * name (`systemInfo.serviceName`); any other is skipped. `stop-all`, `start-all` and `trigger-job`
 * must name it (`SCHEDULER_TARGETED_CHANNELS`): without it they are dropped, on every path, so a
 * `stop-all {}` never stops the jobs of every service. A job command names its job by FQN, which
 * is usually enough; the run commands (`cancel-run`, `clear-run`) should name it too, or every
 * service that consumes the channel looks for the run.
 */
export interface SchedulerCommandTarget {
  /** The service that runs the command; every service that consumes the channel when missing. */
  readonly service?: string;
}

/** `scheduler.trigger-job`: runs a job once. */
export interface TriggerJobCommand extends SchedulerCommandTarget {
  readonly job: string;
  readonly payload?: unknown;
  readonly isDryRun?: boolean;
  readonly by?: string;
}

/** `scheduler.pause-job`: pauses a job; `from` and `until` are ISO times. */
export interface PauseJobCommand extends SchedulerCommandTarget {
  readonly job: string;
  readonly reason: string;
  readonly from?: string;
  readonly until?: string;
  readonly by?: string;
}

/** `scheduler.resume-job`: ends a pause. */
export interface ResumeJobCommand extends SchedulerCommandTarget {
  readonly job: string;
  readonly by?: string;
}

/** `scheduler.enable-job` and `scheduler.disable-job`: the remote switch of a job. */
export interface SwitchJobCommand extends SchedulerCommandTarget {
  readonly job: string;
  readonly reason?: string;
  readonly by?: string;
}

/** `scheduler.schedule-change`: plans a change of a job for a time. */
export interface ScheduleChangeCommand extends SchedulerCommandTarget {
  readonly job: string;
  readonly change: ScheduledChange;
}

/** `scheduler.unschedule-change`: removes a timed change. */
export interface UnscheduleChangeCommand extends SchedulerCommandTarget {
  readonly job: string;
  readonly changeId: string;
}

/** `scheduler.cancel-run`: aborts a run. */
export interface CancelRunCommand extends SchedulerCommandTarget {
  readonly runId: string;
  readonly reason?: string;
  readonly by?: string;
}

/** `scheduler.clear-run`: a stuck run becomes `abandoned`. */
export interface ClearRunCommand extends SchedulerCommandTarget {
  readonly runId: string;
}

/** `scheduler.stop-all` and `scheduler.start-all`. */
export interface AllJobsCommand extends SchedulerCommandTarget {
  readonly reason?: string;
  readonly by?: string;
}

/**
 * The commands that must name their service (`service`): without it every service that consumes
 * the channel would stop, start or run its jobs (a `stop-all` with `{}` stops the jobs of every
 * service until a `start-all`). They are dropped with a warning on every path.
 */
export const SCHEDULER_TARGETED_CHANNELS: ReadonlySet<string> = new Set([
  SCHEDULER_COMMAND_CHANNELS.stopAll,
  SCHEDULER_COMMAND_CHANNELS.startAll,
  SCHEDULER_COMMAND_CHANNELS.triggerJob,
]);

/** How often a refused command is warned about per channel and reason, at most. */
const REFUSED_WARN_MS = 60_000;

const log = logger.named(FQN.of('SchedulerCommandRouter'));

const isText = (value: unknown): value is string => typeof value === 'string' && value !== '';

/** A value of a command as an error shows it. */
const shown = (value: unknown): string =>
  typeof value === 'string' ? value : value === undefined ? 'undefined' : JSON.stringify(value);

/** `{ key: value }` when the value is text, else nothing: for optional fields of a command. */
const textOf = <K extends string>(key: K, value: unknown): Partial<Record<K, string>> =>
  (isText(value) ? { [key]: value } : {}) as Partial<Record<K, string>>;

/** The scheduler's commands over its engine: strings and ISO times in, the engine's types out. */
export class SchedulerCommandsImpl implements SchedulerCommands {
  private readonly _engine: SchedulerEngine;

  constructor(engine: SchedulerEngine) {
    this._engine = engine;
  }

  trigger(
    job: string,
    options: { readonly payload?: unknown; readonly isDryRun?: boolean; readonly by?: string } = {},
  ): Promise<{ readonly runId: string }> {
    // The caller's correlation id goes on with the run: the call and the job's last log line
    // share it.
    const correlationId = asl.correlationId;
    return Promise.resolve().then(() => {
      const run = this._engine.trigger(job, {
        ...(options.payload === undefined ? {} : { payload: options.payload }),
        ...(options.isDryRun === true ? { isDryRun: true } : {}),
        ...(options.by === undefined ? {} : { by: options.by }),
        ...(correlationId === undefined ? {} : { correlationId }),
      });
      // The answer does not wait for the run; its end is in the history and the hooks.
      run.finished.catch(() => undefined);
      return { runId: run.runId };
    });
  }

  async pause(
    job: string,
    options: {
      readonly reason: string;
      readonly from?: string;
      readonly until?: string;
      readonly by?: string;
    },
  ): Promise<void> {
    const from = this._time('from', options.from);
    const until = this._time('until', options.until);
    await this._engine.pause(job, {
      reason: options.reason,
      ...(from === undefined ? {} : { from }),
      ...(until === undefined ? {} : { until }),
      ...(options.by === undefined ? {} : { by: options.by }),
    });
  }

  resume(job: string, options: { readonly by?: string } = {}): Promise<void> {
    return this._engine.resume(job, options);
  }

  enable(
    job: string,
    options: { readonly reason?: string; readonly by?: string } = {},
  ): Promise<void> {
    return this._engine.enable(job, options);
  }

  disable(
    job: string,
    options: { readonly reason?: string; readonly by?: string } = {},
  ): Promise<void> {
    return this._engine.disable(job, options);
  }

  async schedule(job: string, change: ScheduledChange): Promise<void> {
    // A change from a transport is not checked by the compiler.
    const raw = change as { readonly [K in keyof ScheduledChange]?: unknown };
    if (!isText(raw.id)) {
      throw new InvalidChangeError({ field: 'id', value: shown(raw.id) });
    }
    if (!(ScheduledActionItems as readonly unknown[]).includes(raw.action)) {
      throw new InvalidChangeError({ field: 'action', value: shown(raw.action) });
    }
    const at = this._time('at', raw.at);
    if (at === undefined) {
      throw new InvalidTimeError({ field: 'at', value: shown(raw.at) });
    }
    await this._engine.schedule(job, {
      id: change.id,
      action: change.action,
      at,
      ...(change.reason === undefined ? {} : { reason: change.reason }),
      ...(change.by === undefined ? {} : { by: change.by }),
    });
  }

  unschedule(job: string, changeId: string): Promise<void> {
    return this._engine.unschedule(job, changeId);
  }

  cancel(
    runId: string,
    options: { readonly reason?: string; readonly by?: string } = {},
  ): Promise<void> {
    return this._engine.cancel(runId, options);
  }

  clear(runId: string): Promise<RunRecord> {
    return this._engine.clear(runId);
  }

  stopAll(options: { readonly reason?: string; readonly by?: string } = {}): Promise<void> {
    return this._engine.stopAll(options);
  }

  startAll(options: { readonly reason?: string; readonly by?: string } = {}): Promise<void> {
    return this._engine.startAll(options);
  }

  state(job: string): Promise<JobState> {
    return this._engine.state(job);
  }

  jobs(): Promise<readonly JobState[]> {
    return Promise.all(this._engine.jobs.map((job) => this._engine.state(job)));
  }

  /** A time of a command, or `undefined` without one. */
  private _time(field: string, value: unknown): Date | undefined {
    if (value === undefined) {
      return undefined;
    }
    const time = typeof value === 'string' ? new Date(value) : undefined;
    if (time === undefined || Number.isNaN(time.getTime())) {
      throw new InvalidTimeError({ field, value: shown(value) });
    }
    return time;
  }
}
/**
 * Runs the data of a command channel through `SchedulerCommands`: what a transport consumes and
 * what the broker plug takes. The signature is checked first, as the hub checks its downstream
 * messages (leyyo/common-mono `docs/hooks.md`, section 6.12): with `HUB_VERIFY_KEY` (or
 * `HUB_SIGNING_KEY`) set, a command not signed by the central application is dropped; without one,
 * in production every command is dropped. A command
 * for another service (`service`) is skipped; `stop-all`, `start-all` and `trigger-job` without
 * one are dropped; malformed data is dropped with a warning; a job or a run this process does not
 * have is skipped.
 */
export interface SchedulerCommandRouter {
  /**
   * Runs one command; rejects with what the command throws, except `JobNotFoundError`,
   * `RunNotFoundError` and `RunNotActiveError` (skipped) and a client error of its data
   * (`BadRequestError`: `InvalidTimeError`, `InvalidChangeError`, `DryRunRefusedError`), which is
   * dropped with a warning: it would fail the same way on every delivery. A command without a
   * valid signature while a key is set (`hubSigning.openCommand` with `hubSigning.keysOf()`) is
   * dropped, warned at most once a minute per channel and reason; without a key every command is
   * taken, its signature removed, except where a key is required (`hubSigning.isKeyRequired`:
   * production, also while the environment is not stated, outside local runs), where it is dropped
   * as `unsigned`. A command whose `service` is not this process's service name is skipped;
   * one of `SCHEDULER_TARGETED_CHANNELS` without a `service` is dropped with a warning.
   * @throws {DeveloperError} `leyyo.core.hub.signing-key-short`,
   * `leyyo.core.hub.signing-key-invalid` for a malformed key.
   */
  run(commands: SchedulerCommands, channel: string, data: unknown): Promise<void>;
  /** Forgets the refusals warned about. Only for tests. */
  $testReset(): void;
}

class SchedulerCommandRouterImpl implements SchedulerCommandRouter {
  /** When a refusal was last warned about, and how many were dropped since, by channel and reason. */
  private readonly _refused = new Map<string, { at: number; count: number }>();

  async run(commands: SchedulerCommands, channel: string, data: unknown): Promise<void> {
    const opened = await hubSigning.openCommand(channel, data, hubSigning.keysOf());
    if (!opened.ok) {
      this._warnRefused(channel, opened.reason);
      return;
    }
    const command = (
      typeof opened.data === 'object' && opened.data !== null ? opened.data : {}
    ) as Record<string, unknown>;
    const service = command['service'];
    if (
      SCHEDULER_TARGETED_CHANNELS.has(channel) &&
      (typeof service !== 'string' || service === '')
    ) {
      // Dropped, never redelivered: it would be refused the same way every time.
      log.warn('scheduler command without its service dropped', {
        channel,
        fix: "Name the service that runs it: { service: 'billing-service', ... }.",
      });
      return;
    }
    if (service !== undefined && service !== systemInfo.serviceName) {
      log.debug('command for another service skipped', { channel });
      return;
    }
    try {
      const isRun = await this._dispatch(commands, channel, command);
      if (!isRun) {
        log.warn('malformed scheduler command dropped', { channel });
      }
    } catch (e) {
      if (
        e instanceof JobNotFoundError ||
        e instanceof RunNotFoundError ||
        e instanceof RunNotActiveError
      ) {
        log.debug('command for another service or pod skipped', { channel });
        return;
      }
      if (e instanceof BadRequestError) {
        // Malformed data fails on every delivery and every pod: dropped, never redelivered.
        log.warn('malformed scheduler command dropped', e, { channel });
        return;
      }
      throw e;
    }
  }

  $testReset(): void {
    this._refused.clear();
  }

  private _warnRefused(channel: string, reason: HubRefusal): void {
    const key = `${channel}\u0000${reason}`;
    const now = Date.now();
    const last = this._refused.get(key);
    if (last !== undefined && now - last.at < REFUSED_WARN_MS) {
      last.count += 1;
      return;
    }
    this._refused.set(key, { at: now, count: 0 });
    log.warn('a scheduler command without a valid signature is dropped', {
      channel,
      reason,
      ...(last === undefined || last.count === 0 ? {} : { droppedSince: last.count }),
      hint: 'With HUB_VERIFY_KEY (or HUB_SIGNING_KEY) set, only commands signed by the central application are run; in production none runs without it.',
    });
  }

  /** Runs the command; `false` when its data does not fit the channel. */
  private async _dispatch(
    commands: SchedulerCommands,
    channel: string,
    c: Record<string, unknown>,
  ): Promise<boolean> {
    const ch = SCHEDULER_COMMAND_CHANNELS;
    const job = c['job'];
    const runId = c['runId'];
    const by = textOf('by', c['by']);
    const reason = textOf('reason', c['reason']);
    switch (channel) {
      case ch.triggerJob:
        if (!isText(job)) {
          return false;
        }
        await commands.trigger(job, {
          ...(c['payload'] === undefined ? {} : { payload: c['payload'] }),
          ...(c['isDryRun'] === true ? { isDryRun: true } : {}),
          ...by,
        });
        return true;
      case ch.pauseJob:
        if (!isText(job) || !isText(c['reason'])) {
          return false;
        }
        await commands.pause(job, {
          reason: c['reason'],
          ...textOf('from', c['from']),
          ...textOf('until', c['until']),
          ...by,
        });
        return true;
      case ch.resumeJob:
        if (!isText(job)) {
          return false;
        }
        await commands.resume(job, by);
        return true;
      case ch.enableJob:
      case ch.disableJob:
        if (!isText(job)) {
          return false;
        }
        if (channel === ch.enableJob) {
          await commands.enable(job, { ...reason, ...by });
        } else {
          await commands.disable(job, { ...reason, ...by });
        }
        return true;
      case ch.scheduleChange: {
        const change = c['change'];
        if (!isText(job) || typeof change !== 'object' || change === null) {
          return false;
        }
        await commands.schedule(job, change as ScheduledChange);
        return true;
      }
      case ch.unscheduleChange:
        if (!isText(job) || !isText(c['changeId'])) {
          return false;
        }
        await commands.unschedule(job, c['changeId']);
        return true;
      case ch.cancelRun:
        if (!isText(runId)) {
          return false;
        }
        await commands.cancel(runId, { ...reason, ...by });
        return true;
      case ch.clearRun:
        if (!isText(runId)) {
          return false;
        }
        await commands.clear(runId);
        return true;
      case ch.stopAll:
        await commands.stopAll({ ...reason, ...by });
        return true;
      case ch.startAll:
        await commands.startAll({ ...reason, ...by });
        return true;
      default:
        return false;
    }
  }
}

/**
 * Runs the data of a command channel: `schedulerCommandRouter.run(commands, channel, data)`;
 * checks its signature and its target first.
 */
export const schedulerCommandRouter: SchedulerCommandRouter = new SchedulerCommandRouterImpl();
