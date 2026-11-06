import type { RunStatus } from './run-status.ts';
import type { RunTrigger } from './run-trigger.ts';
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

/** One run of a job, as the store keeps it and the notifiers send it. */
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
  /** Set when `status` is `skipped`. */
  readonly skipReason?: SkipReason;
  readonly result?: SchedulerResult;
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
}

/** A pause of a job, set from outside; without `until` it lasts until resumed. */
export interface JobPause {
  readonly until?: Date;
  readonly reason: string;
  /** Who paused it. */
  readonly by?: string;
  readonly at: Date;
}

/** The remote state of a job, apart from its declaration in code. */
export interface JobControl {
  readonly pause?: JobPause;
}
