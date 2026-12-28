import { ConflictError, ErrorDef } from '@leyyo/core';
import { FQN } from './leyyo/namespace.ts';

/**
 * The control of a job kept changing between a store's read and its compare-and-set write
 * (`SchedulerStore.changeControl`): other writers won every try, so this change was not written.
 */
@ErrorDef(FQN, {
  message:
    'The control of job {{job}} kept changing; the change was not written after {{tries}} tries',
})
export class JobControlConflictError extends ConflictError {}
