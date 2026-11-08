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

/** A cancel names a run that is not running in this process (finished, or on another pod). */
@ErrorDef({
  message: 'Run {{runId}} is not running in this process',
  fqn: 'leyyo.scheduler.RunNotActiveError',
})
export class RunNotActiveError extends ConflictError {}

/** A run was cancelled (`cancel`); the reason its `ctx.signal` gets. */
@ErrorDef({
  message: 'Run {{runId}} of {{job}} was cancelled',
  fqn: 'leyyo.scheduler.RunCancelledError',
})
export class RunCancelledError extends BaseError {}

/** A command gave a time that is not an ISO 8601 time. */
@ErrorDef({
  message: '{{field}} is not an ISO 8601 time: {{value}}',
  fqn: 'leyyo.scheduler.InvalidTimeError',
})
export class InvalidTimeError extends BadRequestError {}

/** A timed change has no id, or an action other than `activate` and `deactivate`. */
@ErrorDef({
  message: 'The timed change has an invalid {{field}}: {{value}}',
  fqn: 'leyyo.scheduler.InvalidChangeError',
})
export class InvalidChangeError extends BadRequestError {}
