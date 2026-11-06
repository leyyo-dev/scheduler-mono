import { BadRequestError, BaseError, ConflictError, ErrorDef, NotFoundError } from '@leyyo/core';

/** No `@Scheduler` job has the identity (its class's FQN). */
@ErrorDef({ message: 'Job {{job}} was not found', fqn: 'leyyo.scheduler.JobNotFoundError' })
export class JobNotFoundError extends NotFoundError {}

/** A dry run was asked of a job without `canDryRun`. */
@ErrorDef({
  message: 'Job {{job}} does not support a dry run',
  fqn: 'leyyo.scheduler.DryRunRefusedError',
})
export class DryRunRefusedError extends BadRequestError {}

/** No run has the id. */
@ErrorDef({ message: 'Run {{runId}} was not found', fqn: 'leyyo.scheduler.RunNotFoundError' })
export class RunNotFoundError extends NotFoundError {}

/** A run that is not stuck (finished, or running with a fresh heartbeat) cannot be cleared. */
@ErrorDef({
  message: 'Run {{runId}} is not stuck; only a running run without a heartbeat can be cleared',
  fqn: 'leyyo.scheduler.RunNotStuckError',
})
export class RunNotStuckError extends ConflictError {}

/** A run went on longer than its job's `timeoutMs`. */
@ErrorDef({
  message: 'Run {{runId}} of {{job}} went on longer than {{timeoutMs}} ms',
  fqn: 'leyyo.scheduler.RunTimeoutError',
})
export class RunTimeoutError extends BaseError {}
