import { Config, Field } from '@leyyo/core';

/** The longest delay of a Node.js timer; a longer one fires at once. */
const MAX_TIMER_MS = 2_147_483_647;

/** Whether a value is left out or a positive integer of at most `max`. */
const isPositiveInteger = (value: unknown, max: number): boolean =>
  value === undefined ||
  (typeof value === 'number' && Number.isInteger(value) && value > 0 && value <= max);

/**
 * The settings of the scheduler, read from `SCHEDULER_*`: the deployment sets them without a change
 * of code. The options given in code (`.scheduler({ ... })` of a timing provider) win over them;
 * the defaults are the ones the scheduler always had. Read when the scheduler starts; a change
 * needs a restart. Every value is a positive integer; a time is in whole milliseconds, at most
 * 2 147 483 647 (a Node.js timer).
 */
@Config('leyyo.scheduler.SchedulerConfig', {
  prefix: 'SCHEDULER',
  validate: (values) =>
    isPositiveInteger(values['maxConcurrency'], Number.MAX_SAFE_INTEGER) &&
    ['shutdownWaitMs', 'closeTimeoutMs', 'heartbeatMs'].every((field) =>
      isPositiveInteger(values[field], MAX_TIMER_MS),
    ),
})
export class SchedulerConfig {
  /**
   * `SCHEDULER_MAX_CONCURRENCY`: the most runs of the process at once; a due run waits for a
   * place. No limit when unset.
   */
  @Field('integer | undefined') maxConcurrency: number | undefined;
  /** `SCHEDULER_SHUTDOWN_WAIT_MS`: how long a drain waits for the running runs; 30 000. */
  @Field('integer') shutdownWaitMs = 30_000;
  /**
   * `SCHEDULER_CLOSE_TIMEOUT_MS`: how long a drain waits for each command channel and extension
   * to stop; 10 000.
   */
  @Field('integer') closeTimeoutMs = 10_000;
  /** `SCHEDULER_HEARTBEAT_MS`: how often a running run writes its heartbeat and progress; 10 000. */
  @Field('integer') heartbeatMs = 10_000;
}
