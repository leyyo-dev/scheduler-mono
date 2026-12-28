import { BaseError, ErrorDef } from '@leyyo/core';
import { FQN } from './leyyo/namespace.ts';

/**
 * The run of the one job mode did not finish its work (`failed`, `timeout`, `interrupted`,
 * `cancelled`) or was skipped because the store could not be reached: the task fails, so the pod exits with an error and Kubernetes marks the Job
 * failed.
 */
@ErrorDef(FQN, {
  message: 'Run {{runId}} of {{job}} ended {{status}}',
})
export class RunFailedError extends BaseError {}
