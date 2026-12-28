import { ErrorDef, NotFoundError } from '@leyyo/core';
import { FQN } from './leyyo/namespace.ts';

/** No `@Scheduler` job has the identity (its class's FQN). */
@ErrorDef(FQN, { message: 'Job {{job}} was not found' })
export class JobNotFoundError extends NotFoundError {}
