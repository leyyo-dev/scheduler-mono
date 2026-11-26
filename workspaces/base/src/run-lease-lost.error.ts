import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';
import { FQN } from './namespace.ts';

/**
 * A run wrote no heartbeat for so long that another pod may take its job over: the store could not
 * be reached or did not answer. The reason its `ctx.signal` gets; the run ends as `failed`.
 */
@ErrorDef(FQN, {
  message:
    'Run {{runId}} of {{job}} wrote no heartbeat for {{sinceMs}} ms and may have lost its lease',
})
export class RunLeaseLostError extends ServiceUnavailableError {}
