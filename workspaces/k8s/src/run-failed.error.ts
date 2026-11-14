import { BaseError, ErrorDef } from '@leyyo/core';

/**
 * The run of the one job mode did not finish its work (`failed`, `timeout`, `interrupted`,
 * `cancelled`) or was skipped because the store could not be reached: the task fails, so the pod exits with an error and Kubernetes marks the Job
 * failed.
 */
@ErrorDef({
  message: 'Run {{runId}} of {{job}} ended {{status}}',
  fqn: 'leyyo.scheduler.k8s.RunFailedError',
})
export class RunFailedError extends BaseError {}
