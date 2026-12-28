import { ConflictError, ErrorDef } from '@leyyo/core';
import { FQN } from './leyyo/namespace.ts';

/** A cancel names a run that is not running in this process (finished, or on another pod). */
@ErrorDef(FQN, {
  message: 'Run {{runId}} is not running in this process',
})
export class RunNotActiveError extends ConflictError {}
