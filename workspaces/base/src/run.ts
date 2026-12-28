import type { RunStatus } from './run-status.ts';
import type { RunTrigger } from './run-trigger.ts';
import type { ScheduledAction } from './scheduled-action.ts';
import type { SkipReason } from './skip-reason.ts';

/** What a run did: records added, deleted, mails sent... Logged, stored and sent with the events. */
export type SchedulerResult = Record<string, unknown>;

/** Where a run is: `ctx.setProgress({ current: 123, total: 1000, key: 'INV-123' })`. */
export interface SchedulerProgress {
  /** Items done or in progress. */
  readonly current: number;
  /** All items, when known. */
  readonly total?: number;
  /** The item being worked on: an id, a date, a file name. */
  readonly key?: string;
}

/** The error a run record keeps: the first one, short; the others are in the logs. */
export interface RunError {
  /** The error's class name (errors carry no code). */
  readonly name: string;
  /** The message, cut to 200 characters. */
  readonly message: string;
  /** The item it is about, as given to `ctx.addError(e, { ref })`. */
  readonly ref?: string;
}

/** One run of a job, as the store keeps it and the hooks get it. */
export interface RunRecord {
  /** The job's identity: its class's FQN. */
  readonly job: string;
  readonly runId: string;
  readonly trigger: RunTrigger;
  /** The time of the pattern, or the time of a start or manual trigger. */
  readonly scheduledAt: Date;
  readonly startedAt: Date;
  readonly finishedAt?: Date;
  readonly durationMs?: number;
  /** The process that ran it (its host name). */
  readonly pod: string;
  readonly status: RunStatus;
  /**
   * Set when `status` is `skipped`, and on a run of a dead pod that its takeover did not run again
   * (`abandoned`): why the takeover was skipped.
   */
  readonly skipReason?: SkipReason;
  /** A `SchedulerResult`, written out: `leyyo extract` records no alias of `Record`. */
  readonly result?: Record<string, unknown>;
  readonly progress?: SchedulerProgress;
  readonly errorCount: number;
  readonly error?: RunError;
  /** Written while it runs; a `running` record whose heartbeat stopped is stuck. */
  readonly heartbeatAt?: Date;
  /** Finds the run's log lines. */
  readonly correlationId: string;
  readonly isDryRun: boolean;
  readonly payload?: unknown;
  readonly pattern?: string;
  readonly timezone: string;
  /** Who triggered a manual run (`trigger(job, { by })`). */
  readonly triggeredBy?: string;
  /** Who cancelled the run (`cancel(runId, { by })`); its status is then `cancelled`. */
  readonly cancelledBy?: string;
  /**
   * Set on an `interrupted` run of a job with `delivery: 'at-least-once'`: a pod runs its work
   * again, as a run with the trigger `takeover` (scheduler-t398). The record itself stays as it
   * ended.
   */
  readonly shouldRunAgain?: boolean;
}

/**
 * A pause of a job, set from outside; it holds from `from` (at once without it) until `until`
 * (until resumed without it).
 */
export interface JobPause {
  readonly from?: Date;
  readonly until?: Date;
  readonly reason: string;
  /** Who paused it. */
  readonly by?: string;
  readonly at: Date;
}

/** A switch set from outside: the remote `disable`, or `stopAll`. */
export interface JobSwitch {
  readonly reason?: string;
  /** Who set it. */
  readonly by?: string;
  readonly at: Date;
}

/** A change of a job planned for a time, kept in the store until it is done or removed. */
export interface JobChange {
  /** Given by the caller; `unschedule` removes it by this id. */
  readonly id: string;
  /** `deactivate` pauses the job at `at`; `activate` ends its pause. */
  readonly action: ScheduledAction;
  readonly at: Date;
  /** The reason of the pause a `deactivate` sets. */
  readonly reason?: string;
  /** Who planned it. */
  readonly by?: string;
}

/**
 * The remote state of a job, apart from its declaration in code. The store keeps it, so it holds
 * on every pod that shares the store and while a central server is down.
 */
export interface JobControl {
  readonly pause?: JobPause;
  /** The remote `disable`; the code's `isEnabled: false` wins over an `enable`. */
  readonly disabled?: JobSwitch;
  /** Set by `stopAll`, removed by `startAll`. */
  readonly stopped?: JobSwitch;
  /** Timed changes not done yet; checked before each run. */
  readonly changes?: readonly JobChange[];
}
