import { Config, Field } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';

/** The longest delay of a Node.js timer; a longer one fires at once. */
const MAX_TIMER_MS = 2_147_483_647;

/** Whether a value is left out or a positive integer of at most `max`. */
const isPositiveInteger = (value: unknown, max: number): boolean =>
  value === undefined ||
  (typeof value === 'number' && Number.isInteger(value) && value > 0 && value <= max);

/** Whether a value is left out or an integer from 0 to `max` (0 turns a time limit off). */
const isNonNegativeInteger = (value: unknown, max: number): boolean =>
  value === undefined ||
  (typeof value === 'number' && Number.isInteger(value) && value >= 0 && value <= max);

/**
 * The settings of the scheduler, read from `SCHEDULER_*`: the deployment sets them without a change
 * of code. The options given in code (`.scheduler({ ... })` of a timing provider) win over them;
 * the defaults are the ones the scheduler always had. Read when the scheduler starts; a change
 * needs a restart. Every value is a positive integer (`openTimeoutMs` may be 0: no limit); a time
 * is in whole milliseconds, at most 2 147 483 647 (a Node.js timer).
 */
@Config(FQN, {
  prefix: 'SCHEDULER',
  validate: (values) =>
    ['maxConcurrency', 'maxRunsPerJob'].every((field) =>
      isPositiveInteger(values[field], Number.MAX_SAFE_INTEGER),
    ) &&
    ['shutdownWaitMs', 'closeTimeoutMs', 'heartbeatMs', 'storeTimeoutMs'].every((field) =>
      isPositiveInteger(values[field], MAX_TIMER_MS),
    ) &&
    isNonNegativeInteger(values['openTimeoutMs'], MAX_TIMER_MS),
})
export class SchedulerConfig {
  /**
   * `SCHEDULER_MAX_CONCURRENCY`: the most runs of the process at once; a due run waits for a
   * place. No limit when unset.
   */
  @Field('leyyo.core.Integer | undefined')
  maxConcurrency: number | undefined;
  /** `SCHEDULER_SHUTDOWN_WAIT_MS`: how long a drain waits for the running runs; 30 000. */
  @Field('leyyo.core.Integer')
  shutdownWaitMs = 30_000;
  /**
   * `SCHEDULER_CLOSE_TIMEOUT_MS`: how long a drain waits for each command channel and extension
   * to stop; 10 000.
   */
  @Field('leyyo.core.Integer')
  closeTimeoutMs = 10_000;
  /**
   * `SCHEDULER_OPEN_TIMEOUT_MS`: how long the start waits for each command channel of a transport
   * to be consumed and each extension to open; 30 000. One that takes longer is logged and the
   * start goes on without waiting for it; `0` waits without a limit.
   */
  @Field('leyyo.core.Integer')
  openTimeoutMs = 30_000;
  /** `SCHEDULER_HEARTBEAT_MS`: how often a running run writes its heartbeat and progress; 10 000. */
  @Field('leyyo.core.Integer')
  heartbeatMs = 10_000;
  /**
   * `SCHEDULER_STORE_TIMEOUT_MS`: how long the reads and the claim before a run, and the looks for
   * dead runs, wait for the store; 15 000. A claim without an answer skips the run (`store-down`).
   */
  @Field('leyyo.core.Integer')
  storeTimeoutMs = 15_000;
  /**
   * `SCHEDULER_MAX_RUNS_PER_JOB`: the most runs the default memory store keeps per job, besides
   * the age (30 days); 100. The oldest ended runs go first, never a running one. Also applies while
   * a hook keeps the history. A store attached to `schedulers` takes its own.
   */
  @Field('leyyo.core.Integer')
  maxRunsPerJob = 100;
}
