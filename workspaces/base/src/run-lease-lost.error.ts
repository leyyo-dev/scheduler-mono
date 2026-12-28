import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';
import { FQN } from './leyyo/namespace.ts';

/**
 * A run may have lost its lease, so another pod may run its job too: it wrote no heartbeat for
 * `sinceMs` (the store could not be reached or did not answer), or the lock of a job that cannot
 * overlap (`lock`, `scheduler:running:<job>` of `@leyyo/lock`) was lost. The reason its
 * `ctx.signal` gets; the run ends as `failed`.
 */
@ErrorDef(FQN, {
  message: 'Run {{runId}} of {{job}} may have lost its lease',
})
export class RunLeaseLostError extends ServiceUnavailableError {}
