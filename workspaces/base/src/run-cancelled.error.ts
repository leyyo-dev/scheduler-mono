import { BaseError, ErrorDef } from '@leyyo/core';

/** A run was cancelled (`cancel`); the reason its `ctx.signal` gets. */
@ErrorDef({
  message: 'Run {{runId}} of {{job}} was cancelled',
  fqn: 'leyyo.scheduler.RunCancelledError',
})
export class RunCancelledError extends BaseError {}
