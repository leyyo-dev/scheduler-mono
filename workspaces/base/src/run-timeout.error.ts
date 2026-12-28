import { BaseError, ErrorDef } from '@leyyo/core';
import { FQN } from './leyyo/namespace.ts';

/** A run went on longer than its job's `timeoutMs`. */
@ErrorDef(FQN, {
  message: 'Run {{runId}} of {{job}} went on longer than {{timeoutMs}} ms',
})
export class RunTimeoutError extends BaseError {}
