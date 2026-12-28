import { ErrorDef, NotFoundError } from '@leyyo/core';
import { FQN } from './leyyo/namespace.ts';

/** No run has the id. */
@ErrorDef(FQN, { message: 'Run {{runId}} was not found' })
export class RunNotFoundError extends NotFoundError {}
