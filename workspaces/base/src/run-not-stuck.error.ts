import { ConflictError, ErrorDef } from '@leyyo/core';
import { FQN } from './leyyo/namespace.ts';

/** A run that is not stuck (finished, or running with a fresh heartbeat) cannot be cleared. */
@ErrorDef(FQN, {
  message: 'Run {{runId}} is not stuck; only a running run without a heartbeat can be cleared',
})
export class RunNotStuckError extends ConflictError {}
