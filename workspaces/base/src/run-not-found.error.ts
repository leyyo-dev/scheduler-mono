import { ErrorDef, NotFoundError } from '@leyyo/core';

/** No run has the id. */
@ErrorDef({ message: 'Run {{runId}} was not found', fqn: 'leyyo.scheduler.RunNotFoundError' })
export class RunNotFoundError extends NotFoundError {}
