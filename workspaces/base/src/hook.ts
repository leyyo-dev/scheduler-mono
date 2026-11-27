import type { TransportHookOptions } from '@leyyo/core';
import type { ErrorMode } from './error-mode.ts';
import type { JobControlAction } from './job-control-action.ts';
import type { MisfirePolicy } from './misfire-policy.ts';
import type { JobControl, RunRecord } from './run.ts';

/** A job as the code declares it, for the registry of a central server. */
export interface JobDeclaration {
  /** The job's identity: its class's FQN. */
  readonly job: string;
  readonly description?: string;
  readonly pattern?: string;
  readonly timezone: string;
  /** The code's switch. */
  readonly isEnabled: boolean;
  readonly shouldRunOnStart: boolean;
  readonly canOverlap: boolean;
  readonly canDryRun: boolean;
  readonly timeoutMs?: number;
  readonly onError: ErrorMode;
  readonly misfirePolicy: MisfirePolicy;
}

/** The scheduler of a process started: what it runs. */
export interface SchedulerAnnounced {
  /** The application's name; empty when the process does not know it. */
  readonly service: string;
  /** Its version; empty when unknown. A server ignores an older announcement. */
  readonly version: string;
  /** The process (its host name). */
  readonly pod: string;
  readonly jobs: readonly JobDeclaration[];
  /**
   * ISO 8601, UTC.
   * @see ISO 8601
   */
  readonly at: string;
}

/** The process is alive: sent on every heartbeat. */
export interface SchedulerBeat {
  readonly service: string;
  readonly pod: string;
  /** The runs going on in this process. */
  readonly runIds: readonly string[];
  /**
   * ISO 8601, UTC.
   * @see ISO 8601
   */
  readonly at: string;
}

/** A job's control changed. */
export interface JobControlChanged {
  readonly service: string;
  readonly pod: string;
  readonly job: string;
  readonly action: JobControlAction;
  /** The control after the change. */
  readonly control: JobControl;
  /** The timed change, for `scheduled`, `unscheduled` and `applied`. */
  readonly changeId?: string;
  /**
   * Why, when the command said, for `started` and `enabled`: the switch they clear is gone from
   * `control`, so its reason travels here. The other actions keep theirs in `control`
   * (`stopped`, `disabled`, `pause`).
   */
  readonly reason?: string;
  /** Who changed it, when the command said. */
  readonly by?: string;
  /**
   * ISO 8601, UTC.
   * @see ISO 8601
   */
  readonly at: string;
}

/** The scheduler of a process drained (the process stops). */
export interface SchedulerDrained {
  readonly service: string;
  readonly pod: string;
  /** The runs that were still going and were recorded `interrupted`. */
  readonly interruptedRunIds: readonly string[];
  /**
   * ISO 8601, UTC.
   * @see ISO 8601
   */
  readonly at: string;
}

/**
 * The hook of the scheduler (leyyo/common-mono's `docs/hooks.md`, section 5): attached with
 * `scheduler.hook(hookOrTransport)`. Its calls run after the work they report and never change
 * it; a failure is logged and dropped. Over a transport each event goes to
 * `scheduler.{event}` in kebab-case (`scheduler.control-changed`).
 */
export interface SchedulerHook {
  /** The scheduler of a process started: what it runs, so a server keeps a registry of jobs. */
  announced?(event: SchedulerAnnounced): void | Promise<void>;
  /** A run started (`running`). */
  started?(run: RunRecord): void | Promise<void>;
  /** A run reported progress; on the heartbeat tick, only when it changed. */
  progressed?(run: RunRecord): void | Promise<void>;
  /** A run ended: also skipped, cancelled and abandoned runs. */
  finished?(run: RunRecord): void | Promise<void>;
  /** The process is alive: every heartbeat, with its running runs. */
  beat?(event: SchedulerBeat): void | Promise<void>;
  /** A job's control changed: paused, resumed, enabled, disabled, a timed change set or done. */
  controlChanged?(event: JobControlChanged): void | Promise<void>;
  /** The scheduler drains (the process stops). */
  drained?(event: SchedulerDrained): void | Promise<void>;
}

/** Options of `scheduler.hook(...)`. */
export interface SchedulerHookOptions extends TransportHookOptions {
  /**
   * The receiver keeps the history and removes old runs itself; the store then keeps its runs past
   * the age of 30 days. The memory store still keeps at most `maxRunsPerJob` runs per job
   * (`SCHEDULER_MAX_RUNS_PER_JOB`): the cap protects the pod's memory, and the receiver has every
   * run already. `false` by default.
   */
  readonly keepsHistory?: boolean;
}
