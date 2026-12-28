import { BaseError, ErrorDef } from '@leyyo/core';
import { FQN } from './leyyo/namespace.ts';

/** A run was cancelled (`cancel`); the reason its `ctx.signal` gets. */
@ErrorDef(FQN, {
  message: 'Run {{runId}} of {{job}} was cancelled',
})
export class JobRunCancelledError extends BaseError {}
