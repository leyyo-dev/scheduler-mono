import { ConflictError, ErrorDef } from '@leyyo/core';

/** A run that is not stuck (finished, or running with a fresh heartbeat) cannot be cleared. */
@ErrorDef({
  message: 'Run {{runId}} is not stuck; only a running run without a heartbeat can be cleared',
  fqn: 'leyyo.scheduler.RunNotStuckError',
})
export class RunNotStuckError extends ConflictError {}
