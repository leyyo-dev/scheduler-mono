import { ErrorDef, NotFoundError } from '@leyyo/core';

/** No `@Scheduler` job has the identity (its class's FQN). */
@ErrorDef({ message: 'Job {{job}} was not found', fqn: 'leyyo.scheduler.JobNotFoundError' })
export class JobNotFoundError extends NotFoundError {}
