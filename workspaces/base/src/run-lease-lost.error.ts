import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';

/**
 * A run wrote no heartbeat for so long that another pod may take its job over: the store could not
 * be reached or did not answer. The reason its `ctx.signal` gets; the run ends as `failed`.
 */
@ErrorDef({
  message:
    'Run {{runId}} of {{job}} wrote no heartbeat for {{sinceMs}} ms and may have lost its lease',
  fqn: 'leyyo.scheduler.RunLeaseLostError',
})
export class RunLeaseLostError extends ServiceUnavailableError {}
