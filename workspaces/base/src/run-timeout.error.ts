import { BaseError, ErrorDef } from '@leyyo/core';

/** A run went on longer than its job's `timeoutMs`. */
@ErrorDef({
  message: 'Run {{runId}} of {{job}} went on longer than {{timeoutMs}} ms',
  fqn: 'leyyo.scheduler.RunTimeoutError',
})
export class RunTimeoutError extends BaseError {}
