import { ConflictError, ErrorDef } from '@leyyo/core';

/** A cancel names a run that is not running in this process (finished, or on another pod). */
@ErrorDef({
  message: 'Run {{runId}} is not running in this process',
  fqn: 'leyyo.scheduler.RunNotActiveError',
})
export class RunNotActiveError extends ConflictError {}
